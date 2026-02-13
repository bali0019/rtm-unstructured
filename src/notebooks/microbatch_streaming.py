# Databricks notebook source
# MAGIC %md
# MAGIC # Microbatch PDF Processing Pipeline
# MAGIC
# MAGIC Structured Streaming microbatch pipeline for PDF processing. Reads PDFs from a UC Volume
# MAGIC using binaryFile format, parses with ai_parse_document, and writes to Delta.
# MAGIC
# MAGIC In microbatch mode, large files block small files in the same batch -- this is the
# MAGIC head-of-line blocking problem that RTM solves.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "", "Schema")
dbutils.widgets.text("source_volume_path", "", "Source Volume Path")
dbutils.widgets.text("checkpoint_base_path", "", "Checkpoint Base Path")
dbutils.widgets.text("microbatch_table_name", "parsed_pdfs_microbatch_v2", "Microbatch Table Name")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_volume_path = dbutils.widgets.get("source_volume_path")
checkpoint_base_path = dbutils.widgets.get("checkpoint_base_path")
microbatch_table_name = dbutils.widgets.get("microbatch_table_name")

table_name = f"{catalog}.{schema}.{microbatch_table_name}"
checkpoint_location = f"{checkpoint_base_path}/microbatch_checkpoint"

print(f"Table: {table_name}")
print(f"Source: {source_volume_path}")
print(f"Checkpoint: {checkpoint_location}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Target Table

# COMMAND ----------

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {table_name} (
  file_path STRING,
  file_size_bytes LONG,
  processing_start_timestamp TIMESTAMP,
  processing_end_timestamp TIMESTAMP,
  parsed_doc STRING,
  batch_id STRING
)
COMMENT 'Parsed PDF documents from microbatch pipeline'
"""
)

print(f"Target table ready: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema Definition

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType, BinaryType

binary_file_schema = StructType(
    [
        StructField("path", StringType(), False),
        StructField("modificationTime", TimestampType(), False),
        StructField("length", LongType(), False),
        StructField("content", BinaryType(), True),
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read PDFs from Volume

# COMMAND ----------

pdf_stream = (
    spark.readStream.format("binaryFile")
    .option("pathGlobFilter", "*.pdf")
    .option("recursiveFileLookup", "true")
    .schema(binary_file_schema)
    .load(source_volume_path)
)

print(f"Reading PDFs from: {source_volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process with ai_parse_document

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, when, lit, expr, col

# Add processing start timestamp
with_start_time = pdf_stream.withColumn(
    "processing_start_timestamp", current_timestamp()
)

# Apply ai_parse_document
parsed_with_variant = with_start_time.withColumn(
    "parsed_variant",
    when(col("content").isNull(), lit(None)).otherwise(
        expr("ai_parse_document(content, map('version', '2.0'))")
    ),
)

# Extract text from parsed variant
parsed_docs = parsed_with_variant.withColumn(
    "parsed_doc",
    when(col("content").isNull(), lit("ERROR: PDF content is NULL"))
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
)

# Add processing end timestamp and file size
output_stream = parsed_docs.withColumn(
    "processing_end_timestamp", current_timestamp()
).withColumn(
    "file_size_bytes", col("length")
).select(
    col("path").alias("file_path"),
    "file_size_bytes",
    "processing_start_timestamp",
    "processing_end_timestamp",
    "parsed_doc",
)

print("PDF parsing with ai_parse_document configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta

# COMMAND ----------

def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.withColumn("batch_id", lit(str(batch_id))).write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(table_name)
    print(f"Batch {batch_id}: wrote {batch_df.count()} records to {table_name}")

# COMMAND ----------

query = (
    output_stream.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", checkpoint_location)
    .trigger(availableNow=True)
    .start()
)

print(f"Streaming query started")
print(f"Writing to: {table_name}")
print(f"Checkpoint: {checkpoint_location}")

# COMMAND ----------

query.awaitTermination()
print(f"Streaming query completed")
