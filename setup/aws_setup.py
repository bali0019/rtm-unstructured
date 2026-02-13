#!/usr/bin/env python3
"""
AWS Kinesis Setup Script for RTM Benchmark

Creates AWS Kinesis streams with Enhanced Fan-Out (EFO) consumers, IAM users/roles,
S3 buckets, and Lambda functions for the RTM unstructured PDF processing pipeline.

All operations are idempotent. Configuration is read from .env file with CLI overrides.
"""

import argparse
import json
import logging
import os
import sys
import time
import zipfile
from io import BytesIO
from typing import Dict, Optional, Tuple

import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

MANAGED_BY_TAG = "rtm-benchmark-setup"


def str_to_bool(value: str) -> bool:
    """Convert string to boolean."""
    if not value:
        return False
    return value.lower() in ("true", "1", "yes", "y")


def get_env(key: str, default: str = "") -> str:
    """Get environment variable with optional default."""
    return os.getenv(key, default).strip()


class KinesisSetup:
    """Manages AWS Kinesis stream creation with ephemeral IAM resources."""

    def __init__(
        self,
        region: str = "us-east-1",
        stream_name: str = "rtm-benchmark-stream",
        shard_count: int = 1,
        retention_hours: int = 24,
    ):
        self.region = region
        self.stream_name = stream_name
        self.shard_count = shard_count
        self.retention_hours = retention_hours

        try:
            self.kinesis_client = boto3.client("kinesis", region_name=region)
            self.iam_client = boto3.client("iam", region_name=region)
            self.sts_client = boto3.client("sts", region_name=region)
            self.s3_client = boto3.client("s3", region_name=region)
            self.lambda_client = boto3.client("lambda", region_name=region)
        except NoCredentialsError:
            logger.error("AWS credentials not found. Please configure your credentials.")
            sys.exit(1)

        self.account_id = self.sts_client.get_caller_identity()["Account"]
        logger.info(f"Connected to AWS account: {self.account_id}")

    def check_stream_exists(self) -> bool:
        """Check if the Kinesis stream already exists."""
        try:
            response = self.kinesis_client.describe_stream(StreamName=self.stream_name)
            status = response["StreamDescription"]["StreamStatus"]
            logger.info(f"Stream '{self.stream_name}' exists with status: {status}")
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                logger.info(f"Stream '{self.stream_name}' does not exist")
                return False
            raise

    def create_kinesis_stream(self) -> bool:
        """Create a Kinesis stream if it doesn't exist."""
        if self.check_stream_exists():
            logger.info("Stream already exists, skipping creation")
            return True

        try:
            logger.info(
                f"Creating Kinesis stream '{self.stream_name}' with {self.shard_count} shard(s)"
            )
            self.kinesis_client.create_stream(
                StreamName=self.stream_name,
                ShardCount=self.shard_count,
            )

            logger.info("Waiting for stream to become active...")
            waiter = self.kinesis_client.get_waiter("stream_exists")
            waiter.wait(StreamName=self.stream_name)

            if self.retention_hours != 24:
                logger.info(f"Setting retention period to {self.retention_hours} hours")
                self.kinesis_client.increase_stream_retention_period(
                    StreamName=self.stream_name,
                    RetentionPeriodHours=self.retention_hours,
                )

            logger.info("Enabling server-side encryption")
            self.kinesis_client.start_stream_encryption(
                StreamName=self.stream_name,
                EncryptionType="KMS",
                KeyId="alias/aws/kinesis",
            )

            logger.info(f"Stream '{self.stream_name}' created successfully")
            return True

        except ClientError as e:
            logger.error(f"Failed to create stream: {e}")
            return False

    def check_efo_consumer_exists(self, consumer_name: str) -> Tuple[bool, Optional[str]]:
        """Check if an Enhanced Fan-Out (EFO) consumer exists for the stream."""
        try:
            response = self.kinesis_client.describe_stream_consumer(
                StreamARN=f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}",
                ConsumerName=consumer_name,
            )
            consumer_arn = response["ConsumerDescription"]["ConsumerARN"]
            consumer_status = response["ConsumerDescription"]["ConsumerStatus"]
            logger.info(f"EFO consumer '{consumer_name}' exists with status: {consumer_status}")
            return True, consumer_arn
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                logger.info(f"EFO consumer '{consumer_name}' does not exist")
                return False, None
            raise

    def register_efo_consumer(self, consumer_name: str) -> Optional[str]:
        """
        Register an Enhanced Fan-Out (EFO) consumer for the stream.

        EFO consumers are required for Databricks Real-Time Mode (RTM).
        Each consumer gets dedicated read throughput of 2 MB/sec per shard.
        """
        exists, consumer_arn = self.check_efo_consumer_exists(consumer_name)
        if exists:
            logger.info(f"Using existing EFO consumer: {consumer_arn}")
            return consumer_arn

        try:
            logger.info(
                f"Registering EFO consumer '{consumer_name}' for stream '{self.stream_name}'"
            )
            response = self.kinesis_client.register_stream_consumer(
                StreamARN=f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}",
                ConsumerName=consumer_name,
            )
            consumer_arn = response["Consumer"]["ConsumerARN"]
            consumer_status = response["Consumer"]["ConsumerStatus"]

            logger.info(f"EFO consumer registered with ARN: {consumer_arn}")
            logger.info(f"Initial status: {consumer_status}")

            if consumer_status == "CREATING":
                logger.info("Waiting for EFO consumer to become ACTIVE...")
                max_wait = 60
                waited = 0
                while waited < max_wait:
                    time.sleep(5)
                    waited += 5
                    exists, current_arn = self.check_efo_consumer_exists(consumer_name)
                    if exists:
                        response = self.kinesis_client.describe_stream_consumer(
                            ConsumerARN=current_arn
                        )
                        current_status = response["ConsumerDescription"]["ConsumerStatus"]
                        if current_status == "ACTIVE":
                            logger.info("EFO consumer is now ACTIVE")
                            break
                        logger.info(f"Current status: {current_status}, waiting...")

            return consumer_arn

        except ClientError as e:
            logger.error(f"Failed to register EFO consumer: {e}")
            return None

    def list_efo_consumers(self) -> list:
        """List all Enhanced Fan-Out consumers for the stream."""
        try:
            stream_arn = (
                f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}"
            )
            response = self.kinesis_client.list_stream_consumers(StreamARN=stream_arn)
            consumers = response.get("Consumers", [])

            if consumers:
                logger.info(
                    f"Found {len(consumers)} EFO consumer(s) for stream '{self.stream_name}':"
                )
                for consumer in consumers:
                    logger.info(f"  - {consumer['ConsumerName']} ({consumer['ConsumerStatus']})")
            else:
                logger.info(f"No EFO consumers found for stream '{self.stream_name}'")

            return consumers

        except ClientError as e:
            logger.error(f"Failed to list EFO consumers: {e}")
            return []

    def check_s3_bucket_exists(self, bucket_name: str) -> bool:
        """Check if S3 bucket exists."""
        try:
            self.s3_client.head_bucket(Bucket=bucket_name)
            logger.info(f"S3 bucket '{bucket_name}' exists")
            return True
        except ClientError as e:
            error_code = e.response["Error"]["Code"]
            if error_code == "404":
                logger.info(f"S3 bucket '{bucket_name}' does not exist")
                return False
            if error_code in ("403", "Forbidden"):
                logger.error(
                    f"S3 bucket '{bucket_name}' exists but is owned by another account. "
                    "Choose a different bucket name."
                )
                raise
            raise

    def create_s3_bucket(self, bucket_name: str) -> bool:
        """Create S3 bucket with standard security settings."""
        if self.check_s3_bucket_exists(bucket_name):
            logger.info("S3 bucket already exists, skipping creation")
            return True

        try:
            logger.info(f"Creating S3 bucket '{bucket_name}' in region '{self.region}'")

            if self.region == "us-east-1":
                self.s3_client.create_bucket(Bucket=bucket_name)
            else:
                self.s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={"LocationConstraint": self.region},
                )

            logger.info("Enabling versioning on S3 bucket")
            self.s3_client.put_bucket_versioning(
                Bucket=bucket_name,
                VersioningConfiguration={"Status": "Enabled"},
            )

            logger.info("Enabling server-side encryption on S3 bucket")
            self.s3_client.put_bucket_encryption(
                Bucket=bucket_name,
                ServerSideEncryptionConfiguration={
                    "Rules": [
                        {
                            "ApplyServerSideEncryptionByDefault": {
                                "SSEAlgorithm": "AES256"
                            },
                            "BucketKeyEnabled": True,
                        }
                    ]
                },
            )

            logger.info("Blocking public access to S3 bucket")
            self.s3_client.put_public_access_block(
                Bucket=bucket_name,
                PublicAccessBlockConfiguration={
                    "BlockPublicAcls": True,
                    "IgnorePublicAcls": True,
                    "BlockPublicPolicy": True,
                    "RestrictPublicBuckets": True,
                },
            )

            self.s3_client.put_bucket_tagging(
                Bucket=bucket_name,
                Tagging={
                    "TagSet": [
                        {"Key": "Purpose", "Value": "KinesisDataSource"},
                        {"Key": "ManagedBy", "Value": MANAGED_BY_TAG},
                    ]
                },
            )

            logger.info(f"S3 bucket '{bucket_name}' created successfully")
            return True

        except ClientError as e:
            logger.error(f"Failed to create S3 bucket: {e}")
            return False

    def get_kinesis_policy(self) -> Dict:
        """Generate IAM policy for Kinesis access with Enhanced Fan-Out (EFO) support."""
        stream_arn = (
            f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}"
        )
        consumer_arn = (
            f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}/consumer/*"
        )

        return {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "kinesis:PutRecord",
                        "kinesis:PutRecords",
                        "kinesis:GetRecords",
                        "kinesis:GetShardIterator",
                        "kinesis:DescribeStream",
                        "kinesis:DescribeStreamSummary",
                        "kinesis:ListShards",
                        "kinesis:RegisterStreamConsumer",
                        "kinesis:DeregisterStreamConsumer",
                        "kinesis:DescribeStreamConsumer",
                        "kinesis:ListStreamConsumers",
                        "kinesis:DeleteStream",
                        "kinesis:CreateStream",
                        "kinesis:StartStreamEncryption",
                        "kinesis:StopStreamEncryption",
                        "kinesis:IncreaseStreamRetentionPeriod",
                        "kinesis:DecreaseStreamRetentionPeriod",
                        "kinesis:AddTagsToStream",
                    ],
                    "Resource": stream_arn,
                },
                {
                    "Effect": "Allow",
                    "Action": [
                        "kinesis:SubscribeToShard",
                        "kinesis:DescribeStreamConsumer",
                    ],
                    "Resource": consumer_arn,
                },
                {
                    "Effect": "Allow",
                    "Action": ["kinesis:ListStreams"],
                    "Resource": "*",
                },
            ],
        }

    def get_lambda_policy(self, bucket_name: str) -> Dict:
        """Generate IAM policy for Lambda function to read from S3 and write to Kinesis."""
        stream_arn = (
            f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}"
        )
        bucket_arn = f"arn:aws:s3:::{bucket_name}"

        return {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:GetObject",
                        "s3:GetObjectVersion",
                        "s3:ListBucket",
                    ],
                    "Resource": [bucket_arn, f"{bucket_arn}/*"],
                },
                {
                    "Effect": "Allow",
                    "Action": [
                        "kinesis:PutRecord",
                        "kinesis:PutRecords",
                        "kinesis:DescribeStream",
                    ],
                    "Resource": stream_arn,
                },
                {
                    "Effect": "Allow",
                    "Action": [
                        "logs:CreateLogGroup",
                        "logs:CreateLogStream",
                        "logs:PutLogEvents",
                    ],
                    "Resource": "arn:aws:logs:*:*:*",
                },
            ],
        }

    def create_lambda_role(
        self, role_name: str, bucket_name: str
    ) -> Tuple[bool, Optional[str]]:
        """Create IAM role for Lambda function with S3 and Kinesis permissions."""
        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": "lambda.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }
            ],
        }

        try:
            response = self.iam_client.get_role(RoleName=role_name)
            role_arn = response["Role"]["Arn"]
            logger.info(f"Lambda IAM role '{role_name}' already exists")

            policy_name = f"lambda-policy-{self.stream_name}"
            policy_document = self.get_lambda_policy(bucket_name)
            self.iam_client.put_role_policy(
                RoleName=role_name,
                PolicyName=policy_name,
                PolicyDocument=json.dumps(policy_document),
            )
            logger.info("Updated Lambda role policy")

            return True, role_arn

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchEntity":
                try:
                    logger.info(f"Creating Lambda IAM role '{role_name}'")
                    response = self.iam_client.create_role(
                        RoleName=role_name,
                        AssumeRolePolicyDocument=json.dumps(trust_policy),
                        Description="Lambda role for S3 to Kinesis integration",
                        Tags=[
                            {"Key": "Purpose", "Value": "LambdaS3ToKinesis"},
                            {"Key": "ManagedBy", "Value": MANAGED_BY_TAG},
                        ],
                    )
                    role_arn = response["Role"]["Arn"]
                    logger.info(f"Lambda IAM role created: {role_arn}")

                    policy_name = f"lambda-policy-{self.stream_name}"
                    policy_document = self.get_lambda_policy(bucket_name)
                    self.iam_client.put_role_policy(
                        RoleName=role_name,
                        PolicyName=policy_name,
                        PolicyDocument=json.dumps(policy_document),
                    )
                    logger.info("Attached Lambda role policy")

                    logger.info("Waiting for IAM role to propagate...")
                    time.sleep(10)

                    return True, role_arn

                except ClientError as create_error:
                    logger.error(f"Failed to create Lambda IAM role: {create_error}")
                    return False, None
            else:
                logger.error(f"Error checking Lambda IAM role: {e}")
                return False, None

    def get_lambda_function_code(self) -> str:
        """Generate Lambda function code that reads S3 events and publishes to Kinesis."""
        return '''import json
import boto3
import os
from datetime import datetime
from urllib.parse import unquote_plus

kinesis = boto3.client('kinesis')

def lambda_handler(event, context):
    """
    Lambda handler that processes S3 events and publishes to Kinesis.

    For each S3 object created, this function:
    1. Extracts file metadata from the S3 event
    2. Creates a JSON record with file information
    3. Publishes the record to Kinesis stream
    """

    stream_name = os.environ['KINESIS_STREAM_NAME']

    for record in event.get('Records', []):
        event_name = record.get('eventName', '')
        event_time = record.get('eventTime', '')

        s3_info = record.get('s3', {})
        bucket_name = s3_info.get('bucket', {}).get('name', '')
        object_info = s3_info.get('object', {})
        object_key = unquote_plus(object_info.get('key', ''))
        object_size = object_info.get('size', 0)
        object_etag = object_info.get('eTag', '')

        payload = {
            'eventType': 'S3ObjectCreated',
            'eventName': event_name,
            'eventTime': event_time,
            'bucketName': bucket_name,
            'objectKey': object_key,
            'objectSize': object_size,
            'objectETag': object_etag,
            's3Uri': f's3://{bucket_name}/{object_key}',
            'timestamp': datetime.utcnow().isoformat()
        }

        try:
            response = kinesis.put_record(
                StreamName=stream_name,
                Data=json.dumps(payload).encode('utf-8'),
                PartitionKey=object_key
            )

            print(f"Published to Kinesis: {object_key}")
            print(f"Shard ID: {response['ShardId']}")
            print(f"Sequence Number: {response['SequenceNumber']}")

        except Exception as e:
            print(f"Error publishing to Kinesis: {str(e)}")
            raise

    return {
        'statusCode': 200,
        'body': json.dumps(f'Processed {len(event.get("Records", []))} records')
    }
'''

    def create_lambda_deployment_package(self) -> bytes:
        """Create a Lambda deployment package (ZIP file) with the function code."""
        zip_buffer = BytesIO()

        with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zip_file:
            zip_file.writestr("lambda_function.py", self.get_lambda_function_code())

        zip_buffer.seek(0)
        return zip_buffer.read()

    def check_lambda_function_exists(self, function_name: str) -> bool:
        """Check if Lambda function exists."""
        try:
            self.lambda_client.get_function(FunctionName=function_name)
            logger.info(f"Lambda function '{function_name}' exists")
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                logger.info(f"Lambda function '{function_name}' does not exist")
                return False
            raise

    def wait_for_lambda_ready(self, function_name: str, max_wait: int = 60) -> bool:
        """Wait for Lambda function to be in a ready state (not updating)."""
        logger.info("Checking if Lambda function is ready...")
        waited = 0
        while waited < max_wait:
            try:
                response = self.lambda_client.get_function(FunctionName=function_name)
                state = response["Configuration"].get("State", "Active")
                last_update_status = response["Configuration"].get(
                    "LastUpdateStatus", "Successful"
                )

                if state == "Active" and last_update_status in ["Successful", "Failed"]:
                    logger.info("Lambda function is ready")
                    return True

                logger.info(
                    f"Lambda state: {state}, update status: {last_update_status}, waiting..."
                )
                time.sleep(5)
                waited += 5
            except ClientError as e:
                logger.warning(f"Error checking Lambda state: {e}")
                return False

        logger.warning(f"Lambda function not ready after {max_wait} seconds")
        return False

    def create_lambda_function(
        self,
        function_name: str,
        role_arn: str,
        bucket_name: str,
    ) -> Optional[str]:
        """Create Lambda function to process S3 events and publish to Kinesis."""
        if self.check_lambda_function_exists(function_name):
            try:
                logger.info(f"Updating existing Lambda function '{function_name}'")

                if not self.wait_for_lambda_ready(function_name):
                    logger.error("Lambda function not ready for updates, skipping update")
                    response = self.lambda_client.get_function(FunctionName=function_name)
                    return response["Configuration"]["FunctionArn"]

                zip_content = self.create_lambda_deployment_package()
                self.lambda_client.update_function_code(
                    FunctionName=function_name, ZipFile=zip_content
                )

                logger.info("Waiting for code update to complete...")
                time.sleep(3)
                if not self.wait_for_lambda_ready(function_name, max_wait=30):
                    logger.warning("Code update not completed, skipping configuration update")
                    response = self.lambda_client.get_function(FunctionName=function_name)
                    return response["Configuration"]["FunctionArn"]

                self.lambda_client.update_function_configuration(
                    FunctionName=function_name,
                    Environment={"Variables": {"KINESIS_STREAM_NAME": self.stream_name}},
                )

                response = self.lambda_client.get_function(FunctionName=function_name)
                function_arn = response["Configuration"]["FunctionArn"]
                logger.info(f"Lambda function updated: {function_arn}")
                return function_arn

            except ClientError as e:
                logger.error(f"Failed to update Lambda function: {e}")
                try:
                    response = self.lambda_client.get_function(FunctionName=function_name)
                    logger.info("Returning existing Lambda ARN despite update failure")
                    return response["Configuration"]["FunctionArn"]
                except Exception:
                    return None

        try:
            logger.info(f"Creating Lambda function '{function_name}'")

            zip_content = self.create_lambda_deployment_package()

            response = self.lambda_client.create_function(
                FunctionName=function_name,
                Runtime="python3.12",
                Role=role_arn,
                Handler="lambda_function.lambda_handler",
                Code={"ZipFile": zip_content},
                Description="S3 to Kinesis event publisher",
                Timeout=60,
                MemorySize=256,
                Environment={"Variables": {"KINESIS_STREAM_NAME": self.stream_name}},
                Tags={
                    "Purpose": "S3ToKinesisIntegration",
                    "ManagedBy": MANAGED_BY_TAG,
                },
            )

            function_arn = response["FunctionArn"]
            logger.info(f"Lambda function created: {function_arn}")

            return function_arn

        except ClientError as e:
            logger.error(f"Failed to create Lambda function: {e}")
            return None

    def configure_s3_event_notification(
        self,
        bucket_name: str,
        function_arn: str,
        function_name: str,
    ) -> bool:
        """Configure S3 bucket to trigger Lambda function on object creation."""
        try:
            statement_id = f"s3-invoke-{bucket_name}"

            try:
                self.lambda_client.remove_permission(
                    FunctionName=function_name, StatementId=statement_id
                )
                logger.info("Removed existing Lambda permission")
            except ClientError as e:
                if e.response["Error"]["Code"] != "ResourceNotFoundException":
                    logger.warning(f"Could not remove existing permission: {e}")

            logger.info("Adding Lambda permission for S3 invocation")
            self.lambda_client.add_permission(
                FunctionName=function_name,
                StatementId=statement_id,
                Action="lambda:InvokeFunction",
                Principal="s3.amazonaws.com",
                SourceArn=f"arn:aws:s3:::{bucket_name}",
                SourceAccount=self.account_id,
            )

            logger.info(f"Configuring S3 event notification for bucket '{bucket_name}'")

            try:
                existing_config = self.s3_client.get_bucket_notification_configuration(
                    Bucket=bucket_name
                )
                existing_lambda_configs = existing_config.get(
                    "LambdaFunctionConfigurations", []
                )
            except ClientError:
                existing_lambda_configs = []

            notification_config = {
                "Id": f"kinesis-integration-{self.stream_name}",
                "LambdaFunctionArn": function_arn,
                "Events": ["s3:ObjectCreated:*"],
            }

            filtered_configs = [
                config
                for config in existing_lambda_configs
                if config.get("LambdaFunctionArn") != function_arn
            ]

            filtered_configs.append(notification_config)

            self.s3_client.put_bucket_notification_configuration(
                Bucket=bucket_name,
                NotificationConfiguration={
                    "LambdaFunctionConfigurations": filtered_configs
                },
            )

            logger.info("S3 event notification configured successfully")
            logger.info(f"S3 bucket '{bucket_name}' will trigger Lambda on object creation")

            return True

        except ClientError as e:
            logger.error(f"Failed to configure S3 event notification: {e}")
            return False

    def create_or_get_iam_user(self, user_name: str) -> Tuple[bool, Optional[str]]:
        """Create an IAM user if it doesn't exist (ephemeral approach)."""
        try:
            response = self.iam_client.get_user(UserName=user_name)
            user_arn = response["User"]["Arn"]
            logger.info(f"IAM user '{user_name}' already exists")
            return True, user_arn

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchEntity":
                try:
                    logger.info(f"Creating IAM user '{user_name}'")
                    response = self.iam_client.create_user(
                        UserName=user_name,
                        Tags=[
                            {"Key": "Purpose", "Value": "KinesisAccess"},
                            {"Key": "ManagedBy", "Value": MANAGED_BY_TAG},
                        ],
                    )
                    user_arn = response["User"]["Arn"]
                    logger.info(f"IAM user '{user_name}' created successfully")
                    return True, user_arn

                except ClientError as create_error:
                    logger.error(f"Failed to create IAM user: {create_error}")
                    return False, None
            else:
                logger.error(f"Error checking IAM user: {e}")
                return False, None

    def create_or_update_user_policy(self, user_name: str, policy_name: str) -> bool:
        """Create or update inline policy for IAM user."""
        try:
            policy_document = self.get_kinesis_policy()
            logger.info(f"Attaching policy '{policy_name}' to user '{user_name}'")

            self.iam_client.put_user_policy(
                UserName=user_name,
                PolicyName=policy_name,
                PolicyDocument=json.dumps(policy_document),
            )

            logger.info("Policy attached successfully")
            return True

        except ClientError as e:
            logger.error(f"Failed to attach policy: {e}")
            return False

    def create_or_update_s3_user_policy(self, user_name: str, bucket_name: str) -> bool:
        """Create or update S3 inline policy for IAM user.

        Grants PutObject, GetObject, DeleteObject, and ListBucket on the
        specified bucket so the benchmark script can upload/download test PDFs.
        """
        policy_name = f"s3-policy-{bucket_name}"
        bucket_arn = f"arn:aws:s3:::{bucket_name}"
        policy_document = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:PutObject",
                        "s3:GetObject",
                        "s3:DeleteObject",
                        "s3:ListBucket",
                    ],
                    "Resource": [bucket_arn, f"{bucket_arn}/*"],
                }
            ],
        }
        try:
            logger.info(f"Attaching S3 policy '{policy_name}' to user '{user_name}'")
            self.iam_client.put_user_policy(
                UserName=user_name,
                PolicyName=policy_name,
                PolicyDocument=json.dumps(policy_document),
            )
            logger.info("S3 policy attached successfully")
            return True
        except ClientError as e:
            logger.error(f"Failed to attach S3 policy: {e}")
            return False

    def create_access_key(self, user_name: str) -> Optional[Dict]:
        """Create access key for IAM user."""
        try:
            response = self.iam_client.list_access_keys(UserName=user_name)
            existing_keys = response["AccessKeyMetadata"]

            if len(existing_keys) >= 2:
                logger.warning(
                    f"User '{user_name}' already has {len(existing_keys)} access keys (maximum). "
                    "Please delete an old key if you need a new one."
                )
                return None

            logger.info(f"Creating access key for user '{user_name}'")
            response = self.iam_client.create_access_key(UserName=user_name)
            access_key = response["AccessKey"]

            return {
                "AccessKeyId": access_key["AccessKeyId"],
                "SecretAccessKey": access_key["SecretAccessKey"],
            }

        except ClientError as e:
            logger.error(f"Failed to create access key: {e}")
            return None

    def create_or_get_iam_role(
        self, role_name: str, trust_policy: Dict
    ) -> Tuple[bool, Optional[str]]:
        """Create an IAM role if it doesn't exist (ephemeral approach)."""
        try:
            response = self.iam_client.get_role(RoleName=role_name)
            role_arn = response["Role"]["Arn"]
            logger.info(f"IAM role '{role_name}' already exists")
            return True, role_arn

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchEntity":
                try:
                    logger.info(f"Creating IAM role '{role_name}'")
                    response = self.iam_client.create_role(
                        RoleName=role_name,
                        AssumeRolePolicyDocument=json.dumps(trust_policy),
                        Description="Role for accessing Kinesis stream",
                        Tags=[
                            {"Key": "Purpose", "Value": "KinesisAccess"},
                            {"Key": "ManagedBy", "Value": MANAGED_BY_TAG},
                        ],
                    )
                    role_arn = response["Role"]["Arn"]
                    logger.info(f"IAM role '{role_name}' created successfully")
                    return True, role_arn

                except ClientError as create_error:
                    logger.error(f"Failed to create IAM role: {create_error}")
                    return False, None
            else:
                logger.error(f"Error checking IAM role: {e}")
                return False, None

    def create_or_update_role_policy(self, role_name: str, policy_name: str) -> bool:
        """Create or update inline policy for IAM role."""
        try:
            policy_document = self.get_kinesis_policy()
            logger.info(f"Attaching policy '{policy_name}' to role '{role_name}'")

            self.iam_client.put_role_policy(
                RoleName=role_name,
                PolicyName=policy_name,
                PolicyDocument=json.dumps(policy_document),
            )

            logger.info("Policy attached successfully")
            return True

        except ClientError as e:
            logger.error(f"Failed to attach policy: {e}")
            return False

    def setup(
        self,
        create_user: bool = True,
        create_role: bool = False,
        user_name: Optional[str] = None,
        role_name: Optional[str] = None,
        efo_consumer_name: Optional[str] = None,
        s3_bucket_name: Optional[str] = None,
        create_lambda: bool = False,
        lambda_function_name: Optional[str] = None,
        lambda_role_name: Optional[str] = None,
    ) -> Dict:
        """
        Complete setup of Kinesis stream with IAM resources, optional EFO consumer,
        and S3-to-Kinesis Lambda integration.
        """
        results = {
            "stream_name": self.stream_name,
            "stream_created": False,
            "user_created": False,
            "role_created": False,
            "access_key": None,
            "efo_consumer_created": False,
            "efo_consumer_arn": None,
            "s3_bucket_created": False,
            "s3_bucket_name": s3_bucket_name,
            "lambda_created": False,
            "lambda_arn": None,
        }

        logger.info("=" * 60)
        logger.info("STEP 1: Creating Kinesis Stream")
        logger.info("=" * 60)
        results["stream_created"] = self.create_kinesis_stream()

        if not results["stream_created"]:
            logger.error("Failed to create Kinesis stream. Aborting.")
            return results

        if efo_consumer_name:
            logger.info("=" * 60)
            logger.info("STEP 2: Registering Enhanced Fan-Out (EFO) Consumer")
            logger.info("=" * 60)
            logger.info("NOTE: EFO is required for Databricks Real-Time Mode (RTM)")

            consumer_arn = self.register_efo_consumer(efo_consumer_name)
            if consumer_arn:
                results["efo_consumer_created"] = True
                results["efo_consumer_arn"] = consumer_arn
                results["efo_consumer_name"] = efo_consumer_name
            else:
                logger.warning("Failed to register EFO consumer, but continuing with setup...")

        if create_user:
            step_num = 3 if efo_consumer_name else 2
            logger.info("=" * 60)
            logger.info(f"STEP {step_num}: Creating IAM User")
            logger.info("=" * 60)

            user_name = user_name or f"kinesis-user-{self.stream_name}"
            policy_name = f"kinesis-policy-{self.stream_name}"

            success, user_arn = self.create_or_get_iam_user(user_name)
            if success:
                results["user_created"] = True
                results["user_arn"] = user_arn

                if self.create_or_update_user_policy(user_name, policy_name):
                    # Also grant S3 access if a bucket was created
                    if s3_bucket_name:
                        self.create_or_update_s3_user_policy(user_name, s3_bucket_name)

                    access_key = self.create_access_key(user_name)
                    if access_key:
                        results["access_key"] = access_key

        if create_role:
            step_num = 3 if not create_user else (4 if efo_consumer_name else 3)
            logger.info("=" * 60)
            logger.info(f"STEP {step_num}: Creating IAM Role")
            logger.info("=" * 60)

            role_name = role_name or f"kinesis-role-{self.stream_name}"
            policy_name = f"kinesis-policy-{self.stream_name}"

            trust_policy = {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Principal": {"Service": "ec2.amazonaws.com"},
                        "Action": "sts:AssumeRole",
                    }
                ],
            }

            success, role_arn = self.create_or_get_iam_role(role_name, trust_policy)
            if success:
                results["role_created"] = True
                results["role_arn"] = role_arn

                self.create_or_update_role_policy(role_name, policy_name)

        if create_lambda and s3_bucket_name:
            base_steps = 2
            if create_user:
                base_steps += 1
            if create_role:
                base_steps += 1
            step_num = base_steps

            logger.info("=" * 60)
            logger.info(f"STEP {step_num}: Creating S3 Bucket and Lambda Integration")
            logger.info("=" * 60)
            logger.info("NOTE: S3 events will trigger Lambda to publish to Kinesis")

            if self.create_s3_bucket(s3_bucket_name):
                results["s3_bucket_created"] = True

                lambda_role_name = lambda_role_name or f"lambda-s3-kinesis-{self.stream_name}"
                lambda_success, lambda_role_arn = self.create_lambda_role(
                    lambda_role_name, s3_bucket_name
                )

                if lambda_success:
                    lambda_function_name = (
                        lambda_function_name or f"s3-to-kinesis-{self.stream_name}"
                    )
                    function_arn = self.create_lambda_function(
                        lambda_function_name, lambda_role_arn, s3_bucket_name
                    )

                    if function_arn:
                        results["lambda_created"] = True
                        results["lambda_arn"] = function_arn
                        results["lambda_function_name"] = lambda_function_name
                        results["lambda_role_name"] = lambda_role_name

                        logger.info("Waiting for Lambda function to be fully ready...")
                        time.sleep(5)

                        if self.configure_s3_event_notification(
                            s3_bucket_name, function_arn, lambda_function_name
                        ):
                            logger.info("S3-to-Kinesis integration configured successfully!")
                        else:
                            logger.warning("Failed to configure S3 event notification")
                    else:
                        logger.warning("Failed to create Lambda function")
                else:
                    logger.warning("Failed to create Lambda IAM role")
            else:
                logger.warning("Failed to create S3 bucket")

        return results

    def cleanup(
        self,
        user_name: Optional[str] = None,
        role_name: Optional[str] = None,
        delete_stream: bool = False,
        efo_consumer_name: Optional[str] = None,
        s3_bucket_name: Optional[str] = None,
        lambda_function_name: Optional[str] = None,
        lambda_role_name: Optional[str] = None,
        delete_s3_bucket: bool = False,
    ):
        """Clean up resources. Only deletes resources tagged with ManagedBy tag."""
        logger.info("=" * 60)
        logger.info("CLEANUP: Removing Resources")
        logger.info("=" * 60)

        if efo_consumer_name:
            try:
                stream_arn = f"arn:aws:kinesis:{self.region}:{self.account_id}:stream/{self.stream_name}"
                logger.info(f"Deregistering EFO consumer: {efo_consumer_name}")
                self.kinesis_client.deregister_stream_consumer(
                    StreamARN=stream_arn,
                    ConsumerName=efo_consumer_name,
                )
                logger.info(
                    f"EFO consumer '{efo_consumer_name}' deregistered successfully"
                )
            except ClientError as e:
                if e.response["Error"]["Code"] == "ResourceNotFoundException":
                    logger.info(
                        f"EFO consumer '{efo_consumer_name}' not found (may already be deleted)"
                    )
                else:
                    logger.error(f"Error deregistering EFO consumer: {e}")

        if user_name:
            try:
                logger.info(f"Verifying ownership of IAM user: {user_name}")
                try:
                    user_response = self.iam_client.get_user(UserName=user_name)
                    tags = {
                        tag["Key"]: tag["Value"]
                        for tag in user_response.get("User", {}).get("Tags", [])
                    }

                    if tags.get("ManagedBy") != MANAGED_BY_TAG:
                        logger.error(
                            f"SAFETY CHECK FAILED: IAM user '{user_name}' was NOT created by this script!"
                        )
                        logger.error(f"User tags: {tags}")
                        logger.error(
                            "Refusing to delete user for safety. Only users with tag "
                            f"'ManagedBy={MANAGED_BY_TAG}' can be deleted."
                        )
                        raise Exception("Safety check failed: User not managed by this script")
                except ClientError as get_error:
                    if get_error.response["Error"]["Code"] == "NoSuchEntity":
                        logger.info(
                            f"IAM user '{user_name}' not found (may already be deleted)"
                        )
                        raise
                    raise

                logger.info("[OK] Safety check passed: User was created by this script")

                response = self.iam_client.list_access_keys(UserName=user_name)
                for key in response["AccessKeyMetadata"]:
                    self.iam_client.delete_access_key(
                        UserName=user_name, AccessKeyId=key["AccessKeyId"]
                    )
                    logger.info(f"Deleted access key: {key['AccessKeyId']}")

                response = self.iam_client.list_user_policies(UserName=user_name)
                for pol_name in response["PolicyNames"]:
                    self.iam_client.delete_user_policy(
                        UserName=user_name, PolicyName=pol_name
                    )
                    logger.info(f"Deleted user policy: {pol_name}")

                self.iam_client.delete_user(UserName=user_name)
                logger.info(f"Deleted IAM user: {user_name}")

            except Exception as e:
                if isinstance(e, ClientError):
                    logger.error(f"Error deleting user: {e}")
                else:
                    logger.error(f"Skipping user deletion: {e}")

        if role_name:
            try:
                logger.info(f"Verifying ownership of IAM role: {role_name}")
                try:
                    role_response = self.iam_client.get_role(RoleName=role_name)
                    tags = {
                        tag["Key"]: tag["Value"]
                        for tag in role_response.get("Role", {}).get("Tags", [])
                    }

                    if tags.get("ManagedBy") != MANAGED_BY_TAG:
                        logger.error(
                            f"SAFETY CHECK FAILED: IAM role '{role_name}' was NOT created by this script!"
                        )
                        logger.error(f"Role tags: {tags}")
                        logger.error(
                            "Refusing to delete role for safety. Only roles with tag "
                            f"'ManagedBy={MANAGED_BY_TAG}' can be deleted."
                        )
                        raise Exception("Safety check failed: Role not managed by this script")
                except ClientError as get_error:
                    if get_error.response["Error"]["Code"] == "NoSuchEntity":
                        logger.info(
                            f"IAM role '{role_name}' not found (may already be deleted)"
                        )
                        raise
                    raise

                logger.info("[OK] Safety check passed: Role was created by this script")

                response = self.iam_client.list_role_policies(RoleName=role_name)
                for pol_name in response["PolicyNames"]:
                    self.iam_client.delete_role_policy(
                        RoleName=role_name, PolicyName=pol_name
                    )
                    logger.info(f"Deleted role policy: {pol_name}")

                self.iam_client.delete_role(RoleName=role_name)
                logger.info(f"Deleted IAM role: {role_name}")

            except Exception as e:
                if isinstance(e, ClientError):
                    logger.error(f"Error deleting role: {e}")
                else:
                    logger.error(f"Skipping role deletion: {e}")

        if lambda_function_name:
            try:
                logger.info(
                    f"Verifying ownership of Lambda function: {lambda_function_name}"
                )
                try:
                    lambda_response = self.lambda_client.get_function(
                        FunctionName=lambda_function_name
                    )
                    tags = lambda_response.get("Tags", {})

                    if tags.get("ManagedBy") != MANAGED_BY_TAG:
                        logger.error(
                            f"SAFETY CHECK FAILED: Lambda function '{lambda_function_name}' "
                            "was NOT created by this script!"
                        )
                        logger.error(f"Lambda tags: {tags}")
                        logger.error(
                            "Refusing to delete Lambda for safety. Only functions with tag "
                            f"'ManagedBy={MANAGED_BY_TAG}' can be deleted."
                        )
                        raise Exception(
                            "Safety check failed: Lambda not managed by this script"
                        )
                except ClientError as get_error:
                    if get_error.response["Error"]["Code"] == "ResourceNotFoundException":
                        logger.info(
                            f"Lambda function '{lambda_function_name}' not found "
                            "(may already be deleted)"
                        )
                        raise
                    raise

                logger.info(
                    "[OK] Safety check passed: Lambda was created by this script"
                )

                if s3_bucket_name:
                    try:
                        logger.info(
                            f"Removing S3 event notification from bucket '{s3_bucket_name}'"
                        )
                        existing_config = (
                            self.s3_client.get_bucket_notification_configuration(
                                Bucket=s3_bucket_name
                            )
                        )
                        existing_lambda_configs = existing_config.get(
                            "LambdaFunctionConfigurations", []
                        )

                        response = self.lambda_client.get_function(
                            FunctionName=lambda_function_name
                        )
                        function_arn = response["Configuration"]["FunctionArn"]

                        filtered_configs = [
                            config
                            for config in existing_lambda_configs
                            if config.get("LambdaFunctionArn") != function_arn
                        ]

                        self.s3_client.put_bucket_notification_configuration(
                            Bucket=s3_bucket_name,
                            NotificationConfiguration={
                                "LambdaFunctionConfigurations": filtered_configs
                            },
                        )
                        logger.info("Removed S3 event notification")
                    except ClientError as e:
                        logger.warning(f"Could not remove S3 event notification: {e}")

                logger.info(f"Deleting Lambda function: {lambda_function_name}")
                self.lambda_client.delete_function(FunctionName=lambda_function_name)
                logger.info(f"Deleted Lambda function: {lambda_function_name}")

            except Exception as e:
                if isinstance(e, ClientError):
                    if e.response["Error"]["Code"] == "ResourceNotFoundException":
                        logger.info(
                            f"Lambda function '{lambda_function_name}' not found "
                            "(may already be deleted)"
                        )
                    else:
                        logger.error(f"Error deleting Lambda function: {e}")
                else:
                    logger.error(f"Skipping Lambda deletion: {e}")

        if lambda_role_name:
            try:
                logger.info(
                    f"Verifying ownership of Lambda IAM role: {lambda_role_name}"
                )
                try:
                    role_response = self.iam_client.get_role(RoleName=lambda_role_name)
                    tags = {
                        tag["Key"]: tag["Value"]
                        for tag in role_response.get("Role", {}).get("Tags", [])
                    }

                    if tags.get("ManagedBy") != MANAGED_BY_TAG:
                        logger.error(
                            f"SAFETY CHECK FAILED: Lambda IAM role '{lambda_role_name}' "
                            "was NOT created by this script!"
                        )
                        logger.error(f"Role tags: {tags}")
                        logger.error(
                            "Refusing to delete Lambda role for safety. Only roles with tag "
                            f"'ManagedBy={MANAGED_BY_TAG}' can be deleted."
                        )
                        raise Exception(
                            "Safety check failed: Lambda role not managed by this script"
                        )
                except ClientError as get_error:
                    if get_error.response["Error"]["Code"] == "NoSuchEntity":
                        logger.info(
                            f"Lambda role '{lambda_role_name}' not found "
                            "(may already be deleted)"
                        )
                        raise
                    raise

                logger.info(
                    "[OK] Safety check passed: Lambda role was created by this script"
                )

                response = self.iam_client.list_role_policies(RoleName=lambda_role_name)
                for pol_name in response["PolicyNames"]:
                    self.iam_client.delete_role_policy(
                        RoleName=lambda_role_name, PolicyName=pol_name
                    )
                    logger.info(f"Deleted Lambda role policy: {pol_name}")

                self.iam_client.delete_role(RoleName=lambda_role_name)
                logger.info(f"Deleted Lambda IAM role: {lambda_role_name}")

            except Exception as e:
                if isinstance(e, ClientError):
                    if e.response["Error"]["Code"] == "NoSuchEntity":
                        logger.info(
                            f"Lambda role '{lambda_role_name}' not found (may already be deleted)"
                        )
                    else:
                        logger.error(f"Error deleting Lambda role: {e}")
                else:
                    logger.error(f"Skipping Lambda role deletion: {e}")

        if delete_s3_bucket and s3_bucket_name:
            try:
                logger.info(f"Verifying ownership of S3 bucket: {s3_bucket_name}")
                try:
                    tags_response = self.s3_client.get_bucket_tagging(
                        Bucket=s3_bucket_name
                    )
                    tags = {
                        tag["Key"]: tag["Value"]
                        for tag in tags_response.get("TagSet", [])
                    }

                    if tags.get("ManagedBy") != MANAGED_BY_TAG:
                        logger.error(
                            f"SAFETY CHECK FAILED: Bucket '{s3_bucket_name}' "
                            "was NOT created by this script!"
                        )
                        logger.error(f"Bucket tags: {tags}")
                        logger.error(
                            "Refusing to delete bucket for safety. Only buckets with tag "
                            f"'ManagedBy={MANAGED_BY_TAG}' can be deleted."
                        )
                        raise Exception(
                            "Safety check failed: Bucket not managed by this script"
                        )
                except ClientError as tag_error:
                    if tag_error.response["Error"]["Code"] == "NoSuchTagSet":
                        logger.error(
                            f"SAFETY CHECK FAILED: Bucket '{s3_bucket_name}' has no tags!"
                        )
                        logger.error(
                            "Refusing to delete bucket for safety. "
                            "Only buckets created by this script can be deleted."
                        )
                        raise Exception(
                            "Safety check failed: Bucket has no management tags"
                        )
                    raise

                logger.info(
                    "[OK] Safety check passed: Bucket was created by this script"
                )
                logger.info(f"Deleting S3 bucket: {s3_bucket_name}")
                logger.warning("NOTE: Deleting all objects in bucket first...")

                paginator = self.s3_client.get_paginator("list_object_versions")
                delete_markers = []
                versions = []

                for page in paginator.paginate(Bucket=s3_bucket_name):
                    delete_markers.extend(page.get("DeleteMarkers", []))
                    versions.extend(page.get("Versions", []))

                objects_to_delete = []
                for dm in delete_markers:
                    objects_to_delete.append(
                        {"Key": dm["Key"], "VersionId": dm["VersionId"]}
                    )
                for v in versions:
                    objects_to_delete.append(
                        {"Key": v["Key"], "VersionId": v["VersionId"]}
                    )

                if objects_to_delete:
                    for i in range(0, len(objects_to_delete), 1000):
                        batch = objects_to_delete[i : i + 1000]
                        self.s3_client.delete_objects(
                            Bucket=s3_bucket_name, Delete={"Objects": batch}
                        )
                    logger.info(
                        f"Deleted {len(objects_to_delete)} object(s) from bucket"
                    )

                self.s3_client.delete_bucket(Bucket=s3_bucket_name)
                logger.info(f"Deleted S3 bucket: {s3_bucket_name}")

            except Exception as e:
                if isinstance(e, ClientError):
                    if e.response["Error"]["Code"] == "NoSuchBucket":
                        logger.info(
                            f"S3 bucket '{s3_bucket_name}' not found (may already be deleted)"
                        )
                    else:
                        logger.error(f"Error deleting S3 bucket: {e}")
                else:
                    logger.error(f"Skipping S3 bucket deletion: {e}")

        if delete_stream:
            try:
                self.kinesis_client.delete_stream(
                    StreamName=self.stream_name, EnforceConsumerDeletion=True
                )
                logger.info(f"Deleted Kinesis stream: {self.stream_name}")
            except ClientError as e:
                logger.error(f"Error deleting stream: {e}")


def main():
    """Main entry point for the script."""
    load_dotenv()

    env_stream_name = get_env("KINESIS_STREAM_NAME", "rtm-benchmark-stream")
    env_shard_count = int(get_env("KINESIS_SHARD_COUNT", "1"))
    env_retention_hours = int(get_env("KINESIS_RETENTION_HOURS", "24"))
    env_region = get_env("AWS_DEFAULT_REGION", "us-east-1")
    env_efo_consumer = get_env("EFO_CONSUMER_NAME", "databricks-consumer")
    env_create_user = str_to_bool(get_env("CREATE_IAM_USER", "true"))
    env_create_role = str_to_bool(get_env("CREATE_IAM_ROLE", "false"))
    env_user_name = get_env("IAM_USER_NAME", "")
    env_role_name = get_env("IAM_ROLE_NAME", "")
    env_s3_bucket = get_env("S3_BUCKET_NAME", "rtm-benchmark-pdfs")
    env_create_lambda = str_to_bool(get_env("CREATE_LAMBDA", "false"))
    env_lambda_function_name = get_env("LAMBDA_FUNCTION_NAME", "")
    env_lambda_role_name = get_env("LAMBDA_ROLE_NAME", "")

    parser = argparse.ArgumentParser(
        description="Set up AWS Kinesis stream with ephemeral IAM resources for RTM benchmark. "
        "Configuration can be provided via .env file or command-line arguments. "
        "Command-line arguments override .env settings.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Use settings from .env file
  python setup/aws_setup.py

  # Override stream name from command line
  python setup/aws_setup.py --stream-name my-stream

  # Run cleanup
  python setup/aws_setup.py --cleanup --delete-stream
        """,
    )

    parser.add_argument(
        "--stream-name",
        default=env_stream_name,
        help=f"Name of the Kinesis stream (default from .env: {env_stream_name})",
    )
    parser.add_argument(
        "--shard-count",
        type=int,
        default=env_shard_count,
        help=f"Number of shards (default from .env: {env_shard_count})",
    )
    parser.add_argument(
        "--retention-hours",
        type=int,
        default=env_retention_hours,
        help=f"Data retention period in hours, 24-8760 (default from .env: {env_retention_hours})",
    )
    parser.add_argument(
        "--region",
        default=env_region,
        help=f"AWS region (default from .env: {env_region})",
    )

    parser.add_argument(
        "--efo-consumer",
        dest="efo_consumer_name",
        default=env_efo_consumer if env_efo_consumer else None,
        help=f"Register Enhanced Fan-Out consumer with this name (required for Databricks RTM) "
        f"(default from .env: {env_efo_consumer if env_efo_consumer else 'none'})",
    )

    parser.add_argument(
        "--create-user",
        action="store_true",
        default=env_create_user,
        help=f"Create IAM user with access credentials (includes EFO permissions) "
        f"(default from .env: {env_create_user})",
    )
    parser.add_argument(
        "--no-create-user",
        dest="create_user",
        action="store_false",
        help="Do not create IAM user (overrides .env)",
    )
    parser.add_argument(
        "--create-role",
        action="store_true",
        default=env_create_role,
        help=f"Create IAM role for EC2 instances (includes EFO permissions) "
        f"(default from .env: {env_create_role})",
    )
    parser.add_argument(
        "--no-create-role",
        dest="create_role",
        action="store_false",
        help="Do not create IAM role (overrides .env)",
    )
    parser.add_argument(
        "--user-name",
        default=env_user_name if env_user_name else None,
        help="Custom IAM user name (default: kinesis-user-{stream-name})",
    )
    parser.add_argument(
        "--role-name",
        default=env_role_name if env_role_name else None,
        help="Custom IAM role name (default: kinesis-role-{stream-name})",
    )

    parser.add_argument(
        "--s3-bucket",
        dest="s3_bucket_name",
        default=env_s3_bucket if env_s3_bucket else None,
        help=f"S3 bucket name for Lambda trigger (creates bucket if it doesn't exist) "
        f"(default from .env: {env_s3_bucket if env_s3_bucket else 'none'})",
    )
    parser.add_argument(
        "--create-lambda",
        action="store_true",
        default=env_create_lambda,
        help=f"Create Lambda function for S3-to-Kinesis integration "
        f"(default from .env: {env_create_lambda})",
    )
    parser.add_argument(
        "--no-create-lambda",
        dest="create_lambda",
        action="store_false",
        help="Do not create Lambda function (overrides .env)",
    )
    parser.add_argument(
        "--lambda-function-name",
        default=env_lambda_function_name if env_lambda_function_name else None,
        help="Custom Lambda function name (default: s3-to-kinesis-{stream-name})",
    )
    parser.add_argument(
        "--lambda-role-name",
        default=env_lambda_role_name if env_lambda_role_name else None,
        help="Custom Lambda IAM role name (default: lambda-s3-kinesis-{stream-name})",
    )

    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Clean up resources instead of creating them",
    )
    parser.add_argument(
        "--delete-stream",
        action="store_true",
        help="Delete the Kinesis stream during cleanup",
    )
    parser.add_argument(
        "--delete-s3-bucket",
        action="store_true",
        help="Delete the S3 bucket during cleanup (WARNING: deletes all objects in bucket)",
    )

    args = parser.parse_args()

    if args.retention_hours < 24 or args.retention_hours > 8760:
        logger.error("Retention period must be between 24 and 8760 hours")
        sys.exit(1)

    setup = KinesisSetup(
        region=args.region,
        stream_name=args.stream_name,
        shard_count=args.shard_count,
        retention_hours=args.retention_hours,
    )

    if args.cleanup:
        setup.cleanup(
            user_name=args.user_name or f"kinesis-user-{args.stream_name}",
            role_name=args.role_name or f"kinesis-role-{args.stream_name}",
            delete_stream=args.delete_stream,
            efo_consumer_name=args.efo_consumer_name,
            s3_bucket_name=args.s3_bucket_name,
            lambda_function_name=args.lambda_function_name
            or (f"s3-to-kinesis-{args.stream_name}" if args.s3_bucket_name else None),
            lambda_role_name=args.lambda_role_name
            or (f"lambda-s3-kinesis-{args.stream_name}" if args.s3_bucket_name else None),
            delete_s3_bucket=args.delete_s3_bucket,
        )
    else:
        results = setup.setup(
            create_user=args.create_user,
            create_role=args.create_role,
            user_name=args.user_name,
            role_name=args.role_name,
            efo_consumer_name=args.efo_consumer_name,
            s3_bucket_name=args.s3_bucket_name,
            create_lambda=args.create_lambda,
            lambda_function_name=args.lambda_function_name,
            lambda_role_name=args.lambda_role_name,
        )

        logger.info("=" * 60)
        logger.info("SETUP COMPLETE")
        logger.info("=" * 60)
        logger.info(f"Stream Name: {results['stream_name']}")
        logger.info(f"Stream Created/Verified: {results['stream_created']}")

        if results.get("efo_consumer_created"):
            logger.info("")
            logger.info("=" * 60)
            logger.info("ENHANCED FAN-OUT (EFO) CONSUMER - For Databricks RTM")
            logger.info("=" * 60)
            logger.info(f"Consumer Name: {results.get('efo_consumer_name')}")
            logger.info(f"Consumer ARN: {results.get('efo_consumer_arn')}")
            logger.info("")
            logger.info("Use this consumer name in your Databricks notebook:")
            logger.info('  .option("consumerMode", "efo")')
            logger.info(
                f'  .option("consumerName", "{results.get("efo_consumer_name")}")'
            )

        if results.get("user_created"):
            logger.info(f"\nIAM User Created: {results.get('user_arn')}")

        if results.get("access_key"):
            logger.info("")
            logger.info("=" * 60)
            logger.info("AWS CREDENTIALS (Save these securely!)")
            logger.info("=" * 60)
            logger.info(f"AWS_ACCESS_KEY_ID={results['access_key']['AccessKeyId']}")
            logger.info(
                f"AWS_SECRET_ACCESS_KEY={results['access_key']['SecretAccessKey']}"
            )
            logger.info(f"AWS_REGION={args.region}")
            logger.info("")
            logger.info("Use these in your Databricks notebook:")
            logger.info(
                f'  .option("awsAccessKey", "{results["access_key"]["AccessKeyId"]}")'
            )
            logger.info(
                f'  .option("awsSecretKey", "{results["access_key"]["SecretAccessKey"]}")'
            )
            logger.info(f'  .option("region", "{args.region}")')
            logger.info("=" * 60)
            logger.warning(
                "IMPORTANT: Store these credentials securely. They will not be shown again!"
            )

        if results.get("role_created"):
            logger.info(f"\nIAM Role Created: {results.get('role_arn')}")

        if results.get("s3_bucket_created") or results.get("lambda_created"):
            logger.info("")
            logger.info("=" * 60)
            logger.info("S3-TO-KINESIS LAMBDA INTEGRATION")
            logger.info("=" * 60)

            if results.get("s3_bucket_created"):
                logger.info(f"S3 Bucket: {results.get('s3_bucket_name')}")
                logger.info("  - Versioning: Enabled")
                logger.info("  - Encryption: AES256")
                logger.info("  - Public Access: Blocked")

            if results.get("lambda_created"):
                logger.info(
                    f"\nLambda Function: {results.get('lambda_function_name')}"
                )
                logger.info(f"Lambda ARN: {results.get('lambda_arn')}")
                logger.info(f"Lambda Role: {results.get('lambda_role_name')}")
                logger.info("")
                logger.info("Integration configured:")
                logger.info(
                    f"  S3 Bucket '{results.get('s3_bucket_name')}' -> Lambda -> "
                    f"Kinesis '{args.stream_name}'"
                )
                logger.info("")
                logger.info(
                    "To test: Upload a file to the S3 bucket and it will be published to Kinesis"
                )
                logger.info(
                    f"  aws s3 cp myfile.txt s3://{results.get('s3_bucket_name')}/"
                )


if __name__ == "__main__":
    main()
