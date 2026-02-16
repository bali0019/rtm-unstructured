# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Phase 1: Validate delta-rs writes to UC managed table
# MAGIC
# MAGIC Approach: Create managed table via Spark (low writer version to avoid
# MAGIC unsupported features), get S3 path via DESCRIBE DETAIL, write directly
# MAGIC to S3 using delta-rs (instance profile provides S3 creds).

# COMMAND ----------

# MAGIC %pip install deltalake>=1.2.0 --quiet

# COMMAND ----------

import time
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import write_deltalake

print(f"deltalake version: {__import__('deltalake').__version__}")
print(f"pyarrow version: {pa.__version__}")

# COMMAND ----------

CATALOG = "jas_bali"
SCHEMA = "rtm_benchmark"
TABLE = "delta_rs_test"
FULL_TABLE = f"{CATALOG}.{SCHEMA}.{TABLE}"
print(f"Target table: {FULL_TABLE}")

# COMMAND ----------

# Step 1: Create managed table with low protocol version
# writerVersion=2 avoids DomainMetadata/RowTracking that delta-rs doesn't support
print("Step 1: Creating managed table (writerVersion=2)...")
spark.sql(f"DROP TABLE IF EXISTS {FULL_TABLE}")
spark.sql(f"""
CREATE TABLE {FULL_TABLE} (
  id INT, name STRING, ts TIMESTAMP, value DOUBLE
) USING DELTA
TBLPROPERTIES (
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2'
)
""")
print("  Table created.")

# COMMAND ----------

# Step 2: Get underlying S3 path
print("Step 2: Getting table S3 location...")
detail = spark.sql(f"DESCRIBE DETAIL {FULL_TABLE}").collect()[0]
table_location = detail.location
print(f"  Location: {table_location}")

# COMMAND ----------

# Step 3: Write 3 rows using delta-rs directly to S3 path
# Instance profile on the cluster should provide S3 write access
print("Step 3: Writing 3 rows via write_deltalake...")
test_marker = f"test_{int(time.time())}"

data = pa.table({
    "id": pa.array([1, 2, 3], type=pa.int32()),
    "name": pa.array([f"dr_{test_marker}_a", f"dr_{test_marker}_b", f"dr_{test_marker}_c"]),
    "ts": pa.array([datetime.now(timezone.utc)] * 3, type=pa.timestamp("us", tz="UTC")),
    "value": pa.array([1.1, 2.2, 3.3], type=pa.float64()),
})

storage_options = {
    "AWS_REGION": "us-east-1",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

write_deltalake(table_location, data, mode="append", storage_options=storage_options)
print(f"  Done. Marker: {test_marker}")

# COMMAND ----------

# Step 4: Verify via Spark SQL
print("Step 4: Verifying...")
spark.sql(f"REFRESH TABLE {FULL_TABLE}")
count_after = spark.sql(f"SELECT COUNT(*) AS cnt FROM {FULL_TABLE}").collect()[0].cnt
print(f"  Rows after write: {count_after}")

results = spark.sql(f"SELECT * FROM {FULL_TABLE} WHERE name LIKE '%{test_marker}%' ORDER BY id").collect()
print(f"  Marker rows found: {len(results)}")
for r in results:
    print(f"    id={r.id} name={r.name} value={r.value}")

if len(results) == 3:
    print("\n>>> PHASE 1 PASSED <<<")
else:
    print(f"\n>>> PHASE 1 FAILED: expected 3, got {len(results)} <<<")

# COMMAND ----------

# Step 5: Cleanup
print("Step 5: Cleanup...")
spark.sql(f"DROP TABLE IF EXISTS {FULL_TABLE}")
print("Done.")
