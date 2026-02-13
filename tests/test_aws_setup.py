"""Tests for setup/aws_setup.py -- all AWS calls are mocked."""

import json
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from setup.aws_setup import MANAGED_BY_TAG, KinesisSetup


def _client_error(code: str, message: str = "test error") -> ClientError:
    """Helper to build a botocore ClientError."""
    return ClientError(
        {"Error": {"Code": code, "Message": message}},
        "TestOperation",
    )


@pytest.fixture()
def setup():
    """Return a KinesisSetup instance with all boto3 clients mocked."""
    with patch("setup.aws_setup.boto3") as mock_boto3:
        mock_sts = MagicMock()
        mock_sts.get_caller_identity.return_value = {"Account": "123456789012"}

        def _client(service, region_name=None):
            return {
                "kinesis": MagicMock(),
                "iam": MagicMock(),
                "sts": mock_sts,
                "s3": MagicMock(),
                "lambda": MagicMock(),
            }[service]

        mock_boto3.client.side_effect = _client

        ks = KinesisSetup(
            region="us-east-1",
            stream_name="rtm-benchmark-stream",
            shard_count=1,
            retention_hours=24,
        )
        yield ks


# ---------------------------------------------------------------------------
# Initialization
# ---------------------------------------------------------------------------

class TestInitialization:
    def test_defaults(self, setup):
        assert setup.region == "us-east-1"
        assert setup.stream_name == "rtm-benchmark-stream"
        assert setup.shard_count == 1
        assert setup.retention_hours == 24
        assert setup.account_id == "123456789012"

    def test_clients_created(self, setup):
        assert setup.kinesis_client is not None
        assert setup.iam_client is not None
        assert setup.sts_client is not None
        assert setup.s3_client is not None
        assert setup.lambda_client is not None


# ---------------------------------------------------------------------------
# Kinesis policy
# ---------------------------------------------------------------------------

class TestGetKinesisPolicy:
    def test_structure(self, setup):
        policy = setup.get_kinesis_policy()
        assert policy["Version"] == "2012-10-17"
        assert len(policy["Statement"]) == 3

    def test_stream_arn(self, setup):
        policy = setup.get_kinesis_policy()
        expected_arn = (
            "arn:aws:kinesis:us-east-1:123456789012:stream/rtm-benchmark-stream"
        )
        assert policy["Statement"][0]["Resource"] == expected_arn

    def test_consumer_arn(self, setup):
        policy = setup.get_kinesis_policy()
        expected_arn = (
            "arn:aws:kinesis:us-east-1:123456789012:stream/rtm-benchmark-stream/consumer/*"
        )
        assert policy["Statement"][1]["Resource"] == expected_arn

    def test_efo_actions_present(self, setup):
        policy = setup.get_kinesis_policy()
        stream_actions = policy["Statement"][0]["Action"]
        assert "kinesis:RegisterStreamConsumer" in stream_actions
        assert "kinesis:SubscribeToShard" in policy["Statement"][1]["Action"]

    def test_list_streams_wildcard(self, setup):
        policy = setup.get_kinesis_policy()
        assert policy["Statement"][2]["Resource"] == "*"
        assert policy["Statement"][2]["Action"] == ["kinesis:ListStreams"]


# ---------------------------------------------------------------------------
# Lambda policy
# ---------------------------------------------------------------------------

class TestGetLambdaPolicy:
    def test_structure(self, setup):
        policy = setup.get_lambda_policy("my-bucket")
        assert policy["Version"] == "2012-10-17"
        assert len(policy["Statement"]) == 3

    def test_s3_resources(self, setup):
        policy = setup.get_lambda_policy("my-bucket")
        s3_statement = policy["Statement"][0]
        assert "arn:aws:s3:::my-bucket" in s3_statement["Resource"]
        assert "arn:aws:s3:::my-bucket/*" in s3_statement["Resource"]

    def test_kinesis_resource(self, setup):
        policy = setup.get_lambda_policy("my-bucket")
        kinesis_statement = policy["Statement"][1]
        expected_arn = (
            "arn:aws:kinesis:us-east-1:123456789012:stream/rtm-benchmark-stream"
        )
        assert kinesis_statement["Resource"] == expected_arn

    def test_logs_actions(self, setup):
        policy = setup.get_lambda_policy("my-bucket")
        logs_statement = policy["Statement"][2]
        assert "logs:CreateLogGroup" in logs_statement["Action"]
        assert logs_statement["Resource"] == "arn:aws:logs:*:*:*"


# ---------------------------------------------------------------------------
# check_stream_exists
# ---------------------------------------------------------------------------

class TestCheckStreamExists:
    def test_stream_exists(self, setup):
        setup.kinesis_client.describe_stream.return_value = {
            "StreamDescription": {"StreamStatus": "ACTIVE"}
        }
        assert setup.check_stream_exists() is True

    def test_stream_not_found(self, setup):
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        assert setup.check_stream_exists() is False

    def test_unexpected_error_propagates(self, setup):
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "InternalFailure"
        )
        with pytest.raises(ClientError):
            setup.check_stream_exists()


# ---------------------------------------------------------------------------
# create_kinesis_stream
# ---------------------------------------------------------------------------

class TestCreateKinesisStream:
    def test_stream_already_exists(self, setup):
        setup.kinesis_client.describe_stream.return_value = {
            "StreamDescription": {"StreamStatus": "ACTIVE"}
        }
        assert setup.create_kinesis_stream() is True
        setup.kinesis_client.create_stream.assert_not_called()

    def test_creates_stream_when_missing(self, setup):
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        waiter = MagicMock()
        setup.kinesis_client.get_waiter.return_value = waiter

        assert setup.create_kinesis_stream() is True
        setup.kinesis_client.create_stream.assert_called_once_with(
            StreamName="rtm-benchmark-stream", ShardCount=1
        )
        waiter.wait.assert_called_once()
        setup.kinesis_client.start_stream_encryption.assert_called_once()

    def test_sets_retention_when_non_default(self, setup):
        setup.retention_hours = 48
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        waiter = MagicMock()
        setup.kinesis_client.get_waiter.return_value = waiter

        setup.create_kinesis_stream()
        setup.kinesis_client.increase_stream_retention_period.assert_called_once_with(
            StreamName="rtm-benchmark-stream", RetentionPeriodHours=48
        )

    def test_skips_retention_when_default(self, setup):
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        waiter = MagicMock()
        setup.kinesis_client.get_waiter.return_value = waiter

        setup.create_kinesis_stream()
        setup.kinesis_client.increase_stream_retention_period.assert_not_called()

    def test_returns_false_on_create_error(self, setup):
        setup.kinesis_client.describe_stream.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        setup.kinesis_client.create_stream.side_effect = _client_error(
            "LimitExceededException"
        )
        assert setup.create_kinesis_stream() is False


# ---------------------------------------------------------------------------
# register_efo_consumer
# ---------------------------------------------------------------------------

class TestRegisterEfoConsumer:
    def test_existing_consumer_returns_arn(self, setup):
        expected_arn = "arn:aws:kinesis:us-east-1:123456789012:stream/rtm-benchmark-stream/consumer/databricks-consumer:1234"
        setup.kinesis_client.describe_stream_consumer.return_value = {
            "ConsumerDescription": {
                "ConsumerARN": expected_arn,
                "ConsumerStatus": "ACTIVE",
            }
        }
        result = setup.register_efo_consumer("databricks-consumer")
        assert result == expected_arn
        setup.kinesis_client.register_stream_consumer.assert_not_called()

    def test_creates_new_consumer(self, setup):
        expected_arn = "arn:aws:kinesis:us-east-1:123456789012:stream/rtm-benchmark-stream/consumer/databricks-consumer:1234"

        setup.kinesis_client.describe_stream_consumer.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        setup.kinesis_client.register_stream_consumer.return_value = {
            "Consumer": {
                "ConsumerARN": expected_arn,
                "ConsumerStatus": "ACTIVE",
            }
        }

        result = setup.register_efo_consumer("databricks-consumer")
        assert result == expected_arn
        setup.kinesis_client.register_stream_consumer.assert_called_once()

    def test_returns_none_on_error(self, setup):
        setup.kinesis_client.describe_stream_consumer.side_effect = _client_error(
            "ResourceNotFoundException"
        )
        setup.kinesis_client.register_stream_consumer.side_effect = _client_error(
            "LimitExceededException"
        )
        result = setup.register_efo_consumer("databricks-consumer")
        assert result is None


# ---------------------------------------------------------------------------
# create_s3_bucket
# ---------------------------------------------------------------------------

class TestCreateS3Bucket:
    def test_bucket_already_exists(self, setup):
        setup.s3_client.head_bucket.return_value = {}
        assert setup.create_s3_bucket("rtm-benchmark-pdfs") is True
        setup.s3_client.create_bucket.assert_not_called()

    def test_creates_bucket_us_east_1(self, setup):
        setup.s3_client.head_bucket.side_effect = _client_error("404")
        assert setup.create_s3_bucket("rtm-benchmark-pdfs") is True
        setup.s3_client.create_bucket.assert_called_once_with(
            Bucket="rtm-benchmark-pdfs"
        )
        setup.s3_client.put_bucket_versioning.assert_called_once()
        setup.s3_client.put_bucket_encryption.assert_called_once()
        setup.s3_client.put_public_access_block.assert_called_once()
        setup.s3_client.put_bucket_tagging.assert_called_once()

    def test_creates_bucket_non_us_east_1(self, setup):
        setup.region = "eu-west-1"
        setup.s3_client.head_bucket.side_effect = _client_error("404")
        setup.create_s3_bucket("rtm-benchmark-pdfs")
        setup.s3_client.create_bucket.assert_called_once_with(
            Bucket="rtm-benchmark-pdfs",
            CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
        )

    def test_tags_include_managed_by(self, setup):
        setup.s3_client.head_bucket.side_effect = _client_error("404")
        setup.create_s3_bucket("rtm-benchmark-pdfs")
        call_kwargs = setup.s3_client.put_bucket_tagging.call_args[1]
        tags = {t["Key"]: t["Value"] for t in call_kwargs["Tagging"]["TagSet"]}
        assert tags["ManagedBy"] == MANAGED_BY_TAG

    def test_returns_false_on_error(self, setup):
        setup.s3_client.head_bucket.side_effect = _client_error("404")
        setup.s3_client.create_bucket.side_effect = _client_error(
            "BucketAlreadyOwnedByYou"
        )
        assert setup.create_s3_bucket("rtm-benchmark-pdfs") is False


# ---------------------------------------------------------------------------
# cleanup safety checks
# ---------------------------------------------------------------------------

class TestCleanupSafetyChecks:
    def test_refuses_to_delete_untagged_user(self, setup):
        setup.iam_client.get_user.return_value = {
            "User": {
                "Arn": "arn:aws:iam::123456789012:user/some-user",
                "Tags": [{"Key": "ManagedBy", "Value": "someone-else"}],
            }
        }
        setup.cleanup(user_name="some-user")
        setup.iam_client.delete_user.assert_not_called()

    def test_refuses_to_delete_user_with_no_tags(self, setup):
        setup.iam_client.get_user.return_value = {
            "User": {
                "Arn": "arn:aws:iam::123456789012:user/some-user",
                "Tags": [],
            }
        }
        setup.cleanup(user_name="some-user")
        setup.iam_client.delete_user.assert_not_called()

    def test_deletes_user_with_correct_tag(self, setup):
        setup.iam_client.get_user.return_value = {
            "User": {
                "Arn": "arn:aws:iam::123456789012:user/test-user",
                "Tags": [{"Key": "ManagedBy", "Value": MANAGED_BY_TAG}],
            }
        }
        setup.iam_client.list_access_keys.return_value = {"AccessKeyMetadata": []}
        setup.iam_client.list_user_policies.return_value = {"PolicyNames": []}

        setup.cleanup(user_name="test-user")
        setup.iam_client.delete_user.assert_called_once_with(UserName="test-user")

    def test_refuses_to_delete_untagged_role(self, setup):
        setup.iam_client.get_role.return_value = {
            "Role": {
                "Arn": "arn:aws:iam::123456789012:role/some-role",
                "Tags": [{"Key": "ManagedBy", "Value": "other-script"}],
            }
        }
        setup.cleanup(role_name="some-role")
        setup.iam_client.delete_role.assert_not_called()

    def test_refuses_to_delete_untagged_lambda(self, setup):
        setup.lambda_client.get_function.return_value = {
            "Configuration": {
                "FunctionArn": "arn:aws:lambda:us-east-1:123456789012:function:test"
            },
            "Tags": {"ManagedBy": "manual"},
        }
        setup.cleanup(lambda_function_name="test")
        setup.lambda_client.delete_function.assert_not_called()

    def test_refuses_to_delete_untagged_bucket(self, setup):
        setup.s3_client.get_bucket_tagging.return_value = {
            "TagSet": [{"Key": "ManagedBy", "Value": "other"}]
        }
        setup.cleanup(s3_bucket_name="my-bucket", delete_s3_bucket=True)
        setup.s3_client.delete_bucket.assert_not_called()

    def test_refuses_to_delete_bucket_with_no_tags(self, setup):
        setup.s3_client.get_bucket_tagging.side_effect = _client_error("NoSuchTagSet")
        setup.cleanup(s3_bucket_name="my-bucket", delete_s3_bucket=True)
        setup.s3_client.delete_bucket.assert_not_called()

    def test_deletes_bucket_with_correct_tag(self, setup):
        setup.s3_client.get_bucket_tagging.return_value = {
            "TagSet": [{"Key": "ManagedBy", "Value": MANAGED_BY_TAG}]
        }
        paginator = MagicMock()
        paginator.paginate.return_value = [
            {"DeleteMarkers": [], "Versions": []}
        ]
        setup.s3_client.get_paginator.return_value = paginator

        setup.cleanup(s3_bucket_name="my-bucket", delete_s3_bucket=True)
        setup.s3_client.delete_bucket.assert_called_once_with(Bucket="my-bucket")

    def test_handles_already_deleted_user(self, setup):
        setup.iam_client.get_user.side_effect = _client_error("NoSuchEntity")
        # Should not raise
        setup.cleanup(user_name="gone-user")
        setup.iam_client.delete_user.assert_not_called()
