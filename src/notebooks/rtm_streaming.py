# Databricks notebook source
# MAGIC %md
# MAGIC # RTM Streaming Pipeline: Kinesis EFO -> ai_parse_document -> Zerobus -> Delta
# MAGIC
# MAGIC Real-Time Mode pipeline for PDF processing. Reads S3 upload events from Kinesis
# MAGIC (Enhanced Fan-Out), parses PDFs with ai_parse_document, and writes to Delta via Zerobus.
# MAGIC
# MAGIC Each file is processed independently -- no head-of-line blocking from large files.

# COMMAND ----------

# MAGIC %pip install protobuf==6.31.1 databricks-zerobus-ingest-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

spark.conf.set("spark.databricks.streaming.realTimeMode.allowlistCheck", "false")
spark.conf.set("spark.databricks.optimizer.adaptive.enabled", "false")

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "", "Schema")
dbutils.widgets.text("stream_name", "", "Kinesis Stream Name")
dbutils.widgets.text("consumer_name", "", "EFO Consumer Name")
dbutils.widgets.text("aws_region", "us-east-1", "AWS Region")
dbutils.widgets.text("source_volume_path", "", "Source Volume Path")
dbutils.widgets.text("checkpoint_base_path", "", "Checkpoint Base Path")
dbutils.widgets.text("rtm_table_name", "parsed_pdfs_rtm_v2", "RTM Table Name")
dbutils.widgets.text("secrets_scope", "", "Secrets Scope")
dbutils.widgets.text("zerobus_server_endpoint", "", "Zerobus Server Endpoint")
dbutils.widgets.text("workspace_url", "", "Workspace URL")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
stream_name = dbutils.widgets.get("stream_name")
consumer_name = dbutils.widgets.get("consumer_name")
aws_region = dbutils.widgets.get("aws_region")
source_volume_path = dbutils.widgets.get("source_volume_path")
checkpoint_base_path = dbutils.widgets.get("checkpoint_base_path")
rtm_table_name = dbutils.widgets.get("rtm_table_name")
secrets_scope = dbutils.widgets.get("secrets_scope")
zerobus_server_endpoint = dbutils.widgets.get("zerobus_server_endpoint")
workspace_url = dbutils.widgets.get("workspace_url")

table_name = f"{catalog}.{schema}.{rtm_table_name}"
checkpoint_location = f"{checkpoint_base_path}/rtm_checkpoint"

print(f"Table: {table_name}")
print(f"Checkpoint: {checkpoint_location}")
print(f"Kinesis stream: {stream_name} (consumer: {consumer_name})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Credentials

# COMMAND ----------

aws_access_key = dbutils.secrets.get(secrets_scope, "aws_access_key")
aws_secret_key = dbutils.secrets.get(secrets_scope, "aws_secret_key")
zerobus_client_id = dbutils.secrets.get(secrets_scope, "client_id")
zerobus_client_secret = dbutils.secrets.get(secrets_scope, "client_secret")
sp_application_id = dbutils.secrets.get(secrets_scope, "sp_application_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Target Table

# COMMAND ----------

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {table_name} (
  uc_file_path STRING,
  sequence_number STRING,
  partition_key STRING,
  processing_timestamp TIMESTAMP,
  parsed_doc STRING
)
COMMENT 'Parsed PDF documents from RTM pipeline'
"""
)

# Zerobus SDK OAuth requires explicit table-level SELECT + MODIFY grants.
# These are lost when the table is dropped and recreated, so re-grant every run.
# GRANTs use the SP applicationId (UUID), not the OAuth client_id.
spark.sql(f"GRANT SELECT, MODIFY ON TABLE {table_name} TO `{sp_application_id}`")

print(f"Target table ready: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema Definitions

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType

lambda_event_schema = StructType(
    [
        StructField("bucket", StringType(), False),
        StructField("objectKey", StringType(), False),
        StructField("eventTime", StringType(), False),
        StructField("timestamp", StringType(), False),
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Start Streaming from Kinesis with RTM

# COMMAND ----------

kinesis_stream = (
    spark.readStream.format("kinesis")
    .option("streamName", stream_name)
    .option("region", aws_region)
    .option("awsAccessKey", aws_access_key)
    .option("awsSecretKey", aws_secret_key)
    .option("consumerMode", "efo")
    .option("consumerName", consumer_name)
    .option("initialPosition", "trim_horizon")
    .option("maxFetchDuration", "400ms")
    .option("minFetchPeriod", "210ms")
    .option("maxFetchRate", "2.0")
    .option("maxRecordsPerFetch", "1000")
    .option("shardsPerTask", "1")
    .load()
)

print(f"Connected to Kinesis stream: {stream_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform: Parse Events and Map to UC Volume Paths

# COMMAND ----------

from pyspark.sql.functions import from_json, col, concat, lit, expr

parsed_events = (
    kinesis_stream.selectExpr(
        "cast(data as string) as json_data",
        "partitionKey as partition_key",
        "sequenceNumber as sequence_number",
    )
    .select(
        from_json("json_data", lambda_event_schema).alias("event"),
        "partition_key",
        "sequence_number",
    )
    .select(
        col("event.objectKey").alias("object_key"),
        "partition_key",
        "sequence_number",
    )
)

# Build UC Volume file path from S3 object key
with_uc_path = parsed_events.withColumn(
    "uc_file_path",
    concat(
        lit(f"{source_volume_path}/"),
        expr("split(object_key, '/')[size(split(object_key, '/')) - 1]"),
    ),
).drop("object_key")

print("Event parsing and path mapping configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read PDFs and Parse with ai_parse_document

# COMMAND ----------

from pyspark.sql.functions import udf, when, lit, expr, col, length
from pyspark.sql.types import BinaryType


@udf(BinaryType())
def read_pdf_content(path: str):
    """Read binary PDF content from UC Volume path."""
    if path is None:
        return None
    try:
        with open(path, "rb") as f:
            return f.read()
    except Exception:
        return None


# Read PDF binary content and repartition for parallelism
with_pdf_content = with_uc_path.repartition(8).withColumn(
    "pdf_content", read_pdf_content(col("uc_file_path"))
)

# Apply ai_parse_document
parsed_with_variant = with_pdf_content.withColumn(
    "parsed_variant",
    when(col("pdf_content").isNull(), lit(None)).otherwise(
        expr("ai_parse_document(pdf_content, map('version', '2.0'))")
    ),
)

# Extract text from parsed variant
parsed_docs = parsed_with_variant.withColumn(
    "parsed_doc",
    when(col("pdf_content").isNull(), lit("ERROR: PDF content is NULL"))
    .when(col("parsed_variant").isNull(), lit("ERROR: ai_parse_document returned NULL"))
    .otherwise(
        expr(
            """
            coalesce(
                concat_ws(
                    '\n\n',
                    transform(
                        try_cast(parsed_variant:document:elements AS ARRAY<VARIANT>),
                        element -> try_cast(element:content AS STRING)
                    )
                ),
                CASE
                    WHEN try_cast(parsed_variant:error_status AS STRING) IS NOT NULL
                    THEN concat('ERROR: ', try_cast(parsed_variant:error_status AS STRING))
                    ELSE 'ERROR: Could not extract text from parsed document'
                END
            )
        """
        )
    ),
).drop("parsed_variant", "pdf_content")

# Select columns for Zerobus ingestion
output_stream = parsed_docs.select(
    "uc_file_path",
    "sequence_number",
    "partition_key",
    "parsed_doc",
)

print("PDF parsing configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Protobuf Schema

# COMMAND ----------

from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import runtime_version as _runtime_version
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder

_runtime_version.ValidateProtobufRuntimeVersion(
    _runtime_version.Domain.PUBLIC, 6, 31, 1, "", "parsed_pdfs_rtm_simple.proto"
)

_sym_db = _symbol_database.Default()

DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(
    b'\n\x1cparsed_pdfs_rtm_simple.proto"\x93\x01\n\x19parsed_pdfs_rtm_simple_v1\x12\x14\n\x0cuc_file_path\x18\x01 \x01(\t\x12\x17\n\x0fsequence_number\x18\x02 \x01(\t\x12\x15\n\rpartition_key\x18\x03 \x01(\t\x12\x1c\n\x14processing_timestamp\x18\x04 \x01(\x03\x12\x12\n\nparsed_doc\x18\x05 \x01(\tb\x06proto3'
)

_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(
    DESCRIPTOR, "parsed_pdfs_rtm_simple_pb2", _globals
)
if not _descriptor._USE_C_DESCRIPTORS:
    DESCRIPTOR._loaded_options = None
    _globals["_PARSED_PDFS_RTM_SIMPLE_V1"]._serialized_start = 33
    _globals["_PARSED_PDFS_RTM_SIMPLE_V1"]._serialized_end = 180

parsed_pdfs_rtm_simple_v1 = _globals["parsed_pdfs_rtm_simple_v1"]

print(f"Protobuf schema loaded: parsed_pdfs_rtm_simple_v1")
print(
    f"Available fields: {[field.name for field in parsed_pdfs_rtm_simple_v1.DESCRIPTOR.fields]}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ForeachWriter: Write to Delta using Zerobus

# COMMAND ----------

class ZerobusWriter:
    """ForeachWriter that ingests parsed PDF data to Delta using Zerobus SDK."""

    def __init__(
        self, client_id, client_secret, server_endpoint, workspace_url, table_name
    ):
        self.client_id = client_id
        self.client_secret = client_secret
        self.server_endpoint = server_endpoint
        self.workspace_url = workspace_url
        self.table_name = table_name

    def open(self, partition_id, epoch_id):
        """Initialize partition processing and Zerobus stream."""
        self.partition_id = partition_id
        self.epoch_id = epoch_id
        self.record_count = 0

        try:
            from zerobus.sdk.sync import ZerobusSdk
            from zerobus.sdk.shared import TableProperties
            from google.protobuf import descriptor_pool as _descriptor_pool
            from google.protobuf import symbol_database as _symbol_database
            from google.protobuf.internal import builder as _builder

            # Recreate protobuf descriptor in the executor
            DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(
                b'\n\x1cparsed_pdfs_rtm_simple.proto"\x93\x01\n\x19parsed_pdfs_rtm_simple_v1\x12\x14\n\x0cuc_file_path\x18\x01 \x01(\t\x12\x17\n\x0fsequence_number\x18\x02 \x01(\t\x12\x15\n\rpartition_key\x18\x03 \x01(\t\x12\x1c\n\x14processing_timestamp\x18\x04 \x01(\x03\x12\x12\n\nparsed_doc\x18\x05 \x01(\tb\x06proto3'
            )

            _globals = {}
            _builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
            _builder.BuildTopDescriptorsAndMessages(
                DESCRIPTOR, "parsed_pdfs_rtm_simple_pb2", _globals
            )

            self.parsed_pdfs_rtm_simple_v1 = _globals["parsed_pdfs_rtm_simple_v1"]

            # Initialize Zerobus SDK
            sdk = ZerobusSdk(self.server_endpoint, self.workspace_url)
            table_properties = TableProperties(
                self.table_name, self.parsed_pdfs_rtm_simple_v1.DESCRIPTOR
            )

            self.stream = sdk.create_stream(
                self.client_id, self.client_secret, table_properties
            )
            print(
                f"Zerobus stream initialized for partition {partition_id}, epoch {epoch_id}"
            )
            return True

        except Exception as e:
            print(f"Error initializing Zerobus stream: {e}")
            import traceback

            traceback.print_exc()
            return False

    def _recreate_stream(self):
        """Recreate Zerobus stream with fresh OAuth token."""
        from zerobus.sdk.sync import ZerobusSdk
        from zerobus.sdk.shared import TableProperties

        print(f"Recreating Zerobus stream for partition {self.partition_id}")
        sdk = ZerobusSdk(self.server_endpoint, self.workspace_url)
        table_properties = TableProperties(
            self.table_name, self.parsed_pdfs_rtm_simple_v1.DESCRIPTOR
        )
        self.stream = sdk.create_stream(
            self.client_id, self.client_secret, table_properties
        )
        print("Zerobus stream recreated successfully")

    def process(self, row):
        """Process each event and ingest to Delta using Zerobus.

        Retries up to 3 times with exponential backoff. On final failure,
        raises to let Spark retry the micro-batch (prevents silent data loss).

        NOTE: Spark micro-batch retry re-processes ALL rows in the batch,
        including already-ingested ones. This can cause duplicates until
        dedup is implemented (see FUTURE_IMPROVEMENTS.md #4).
        """
        import time

        max_retries = 3
        attempt = 0

        while attempt < max_retries:
            attempt += 1
            try:
                processing_timestamp_micros = int(time.time() * 1_000_000)
                record = self.parsed_pdfs_rtm_simple_v1(
                    uc_file_path=row.uc_file_path,
                    sequence_number=row.sequence_number,
                    partition_key=row.partition_key,
                    processing_timestamp=processing_timestamp_micros,
                    parsed_doc=row.parsed_doc or "",
                )

                self.stream.ingest_record(record)
                self.record_count += 1
                return  # success

            except Exception as e:
                error_str = str(e)
                is_oauth = "401" in error_str or "Unauthorized" in error_str or "OAuth" in error_str

                if is_oauth:
                    print(f"OAuth token expired (attempt {attempt}/{max_retries}), "
                          f"recreating stream for row {row.sequence_number}: {type(e).__name__}: {e}")
                    self._recreate_stream()
                    attempt -= 1  # OAuth recovery doesn't consume retry budget
                elif attempt < max_retries:
                    backoff = 0.5 * (2 ** (attempt - 1))  # 0.5s, 1.0s
                    print(f"Ingest failed (attempt {attempt}/{max_retries}), "
                          f"retrying in {backoff}s for row {row.sequence_number}: {type(e).__name__}: {e}")
                    time.sleep(backoff)
                else:
                    print(f"Ingest failed after {max_retries} attempts for row "
                          f"{row.sequence_number}: {type(e).__name__}: {e}")
                    import traceback
                    traceback.print_exc()
                    raise  # Let Spark retry the micro-batch

    def close(self, error):
        """Report completion and close stream."""
        try:
            if hasattr(self, "stream"):
                # Blocks until all remaining records are flushed to Zerobus
                self.stream.close()

            if error:
                print(f"Error in partition {self.partition_id}: {error}")
            else:
                print(
                    f"Ingested {self.record_count} records from partition {self.partition_id}, epoch {self.epoch_id}"
                )
        except Exception as e:
            print(f"Error closing stream: {e}")


print("ForeachWriter registered: ZerobusWriter()")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Stream

# COMMAND ----------

zerobus_table_name = f"{catalog}.{schema}.{rtm_table_name}"

query = (
    output_stream.writeStream.outputMode("update")
    .foreach(
        ZerobusWriter(
            client_id=zerobus_client_id,
            client_secret=zerobus_client_secret,
            server_endpoint=zerobus_server_endpoint,
            workspace_url=workspace_url,
            table_name=zerobus_table_name,
        )
    )
    .option("checkpointLocation", checkpoint_location)
    .trigger(realTime="5 minutes")
    .start()
)

print(f"Streaming query started")
print(f"Writing to: {table_name}")
print(f"Checkpoint: {checkpoint_location}")

# COMMAND ----------

query.awaitTermination()
print(f"Streaming query completed")
