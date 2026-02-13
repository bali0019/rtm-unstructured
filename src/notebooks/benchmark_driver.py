# Databricks notebook source
# MAGIC %pip install reportlab boto3 databricks-sdk
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import json
import os
import random
import shutil
import time
import uuid
from datetime import datetime

import boto3
from databricks.sdk import WorkspaceClient
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import (
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

# COMMAND ----------

# Widget parameters (all overridable from job definition)
dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "", "Schema")
dbutils.widgets.text("secrets_scope", "", "Secrets Scope")
dbutils.widgets.text("stream_name", "", "Kinesis Stream Name")
dbutils.widgets.text("consumer_name", "", "EFO Consumer Name")
dbutils.widgets.text("aws_region", "us-east-1", "AWS Region")
dbutils.widgets.text("source_volume_base", "", "Volume Base Path")
dbutils.widgets.text("s3_bucket", "", "S3 Bucket")
dbutils.widgets.text("s3_prefix", "benchmark-uploads/", "S3 Prefix")
dbutils.widgets.text("rtm_job_id", "", "RTM Job ID")
dbutils.widgets.text("microbatch_job_id", "", "Microbatch Job ID")
dbutils.widgets.text("mode", "smoke", "Mode: smoke or full")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
secrets_scope = dbutils.widgets.get("secrets_scope")
stream_name = dbutils.widgets.get("stream_name")
consumer_name = dbutils.widgets.get("consumer_name")
aws_region = dbutils.widgets.get("aws_region")
source_volume_base = dbutils.widgets.get("source_volume_base")
s3_bucket = dbutils.widgets.get("s3_bucket")
s3_prefix = dbutils.widgets.get("s3_prefix")
rtm_job_id = dbutils.widgets.get("rtm_job_id")
microbatch_job_id = dbutils.widgets.get("microbatch_job_id")
mode = dbutils.widgets.get("mode")

# AWS credentials from secrets scope
aws_access_key = dbutils.secrets.get(secrets_scope, "aws_access_key")
aws_secret_key = dbutils.secrets.get(secrets_scope, "aws_secret_key")

SMOKE_CONFIGS = [
    {"name": "test_small_5", "num_small": 5, "num_large": 0},
    {"name": "test_mixed_3", "num_small": 2, "num_large": 1},
]

FULL_CONFIGS = [
    {"name": "hol_50_small_1_large", "num_small": 50, "num_large": 1},
    {"name": "hol_100_small_2_large", "num_small": 100, "num_large": 2},
    {"name": "hol_200_small_2_large", "num_small": 200, "num_large": 2},
    {"name": "hol_300_small_3_large", "num_small": 300, "num_large": 3},
    {"name": "hol_500_small_3_large", "num_small": 500, "num_large": 3},
]

configs = FULL_CONFIGS if mode == "full" else SMOKE_CONFIGS
print(f"Mode: {mode} | Running {len(configs)} benchmark configs")

# COMMAND ----------

# --- PDF Generation (from generate_test_pdfs.py) ---

LOREM_IPSUM = (
    "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod "
    "tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim "
    "veniam, quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea "
    "commodo consequat. Duis aute irure dolor in reprehenderit in voluptate "
    "velit esse cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat "
    "cupidatat non proident, sunt in culpa qui officia deserunt mollit anim id "
    "est laborum."
)


def _build_page_content(styles, page_num, total_pages, include_table=False):
    elements = []
    elements.append(Paragraph(f"Document Page {page_num} of {total_pages}", styles["Heading2"]))
    elements.append(Spacer(1, 12))
    for i in range(3):
        elements.append(Paragraph(f"Section {page_num}.{i + 1}: {LOREM_IPSUM}", styles["Normal"]))
        elements.append(Spacer(1, 8))
    if include_table:
        table_data = [
            ["Metric", "Value", "Status", "Notes"],
            ["Throughput", f"{page_num * 100} rec/s", "OK", "Within SLA"],
            ["Latency P50", f"{page_num * 5} ms", "OK", "Normal range"],
            ["Latency P99", f"{page_num * 25} ms", "WARN", "Elevated"],
            ["Error Rate", f"{0.1 * page_num}%", "OK", "Acceptable"],
        ]
        t = Table(table_data, colWidths=[100, 100, 80, 150])
        t.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.grey),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.whitesmoke),
            ("ALIGN", (0, 0), (-1, -1), "CENTER"),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("GRID", (0, 0), (-1, -1), 1, colors.black),
        ]))
        elements.append(Spacer(1, 12))
        elements.append(t)
    elements.append(Spacer(1, 12))
    elements.append(Paragraph(LOREM_IPSUM, styles["Normal"]))
    return elements


def generate_pdf(filepath, num_pages, include_tables=False):
    doc = SimpleDocTemplate(filepath, pagesize=letter)
    styles = getSampleStyleSheet()
    elements = []
    for page_num in range(1, num_pages + 1):
        elements.extend(_build_page_content(styles, page_num, num_pages, include_table=include_tables))
        if page_num < num_pages:
            elements.append(PageBreak())
    doc.build(elements)
    return os.path.getsize(filepath)


def generate_pdfs(output_dir, num_small, num_large):
    """Generate a batch of test PDFs. Returns list of filenames."""
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)
    os.makedirs(output_dir, exist_ok=True)

    batch_id = uuid.uuid4().hex[:12]
    rng = random.Random(42)
    filenames = []

    for i in range(1, num_small + 1):
        num_pages = rng.randint(1, 5)
        filename = f"batch-{batch_id}-small-{i:03d}.pdf"
        generate_pdf(os.path.join(output_dir, filename), num_pages, include_tables=False)
        filenames.append(filename)

    for i in range(1, num_large + 1):
        num_pages = rng.randint(50, 200)
        filename = f"batch-{batch_id}-large-{i:03d}.pdf"
        generate_pdf(os.path.join(output_dir, filename), num_pages, include_tables=True)
        filenames.append(filename)

    print(f"  Generated {len(filenames)} PDFs ({num_small} small + {num_large} large)")
    return filenames

# COMMAND ----------

# --- S3 Upload ---

def upload_to_s3(pdf_dir, bucket, prefix):
    """Upload all PDFs from local dir to S3."""
    s3 = boto3.client(
        "s3",
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
        region_name=aws_region,
    )
    uploaded = 0
    for filename in sorted(os.listdir(pdf_dir)):
        if filename.endswith(".pdf"):
            s3.upload_file(os.path.join(pdf_dir, filename), bucket, f"{prefix}{filename}")
            uploaded += 1
    print(f"  Uploaded {uploaded} PDFs to s3://{bucket}/{prefix}")
    return uploaded

# COMMAND ----------

# --- UC Volume Upload ---

def upload_to_volume(pdf_dir, volume_path):
    """Upload all PDFs from local dir to UC Volume via FUSE (serverless compatible)."""
    os.makedirs(volume_path, exist_ok=True)
    uploaded = 0
    for filename in sorted(os.listdir(pdf_dir)):
        if filename.endswith(".pdf"):
            shutil.copy(os.path.join(pdf_dir, filename), os.path.join(volume_path, filename))
            uploaded += 1
    print(f"  Uploaded {uploaded} PDFs to {volume_path}")
    return uploaded

# COMMAND ----------

# --- Kinesis Stream Recreation ---

def recreate_stream(stream_name, consumer_name):
    """Delete and recreate Kinesis stream with EFO consumer."""
    kinesis = boto3.client(
        "kinesis",
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
        region_name=aws_region,
    )

    # Delete existing stream
    try:
        kinesis.delete_stream(StreamName=stream_name, EnforceConsumerDeletion=True)
        print(f"  Deleting stream '{stream_name}'...")
        waiter = kinesis.get_waiter("stream_not_exists")
        waiter.wait(StreamName=stream_name)
        print(f"  Stream deleted")
    except Exception as e:
        if "ResourceNotFoundException" in str(e):
            print(f"  Stream does not exist, skipping delete")
        else:
            print(f"  Warning during delete: {e}")

    # Create fresh stream
    kinesis.create_stream(StreamName=stream_name, ShardCount=1)
    print(f"  Creating stream '{stream_name}'...")
    waiter = kinesis.get_waiter("stream_exists")
    waiter.wait(StreamName=stream_name)

    # Enable encryption
    try:
        kinesis.start_stream_encryption(
            StreamName=stream_name,
            EncryptionType="KMS",
            KeyId="alias/aws/kinesis",
        )
    except Exception as e:
        print(f"  Warning: encryption failed (non-fatal): {e}")

    # Get stream ARN for EFO registration
    desc = kinesis.describe_stream(StreamName=stream_name)
    stream_arn = desc["StreamDescription"]["StreamARN"]

    # Register EFO consumer
    response = kinesis.register_stream_consumer(
        StreamARN=stream_arn,
        ConsumerName=consumer_name,
    )
    consumer_arn = response["Consumer"]["ConsumerARN"]
    print(f"  Registered EFO consumer '{consumer_name}'")

    # Wait for consumer to become ACTIVE
    for _ in range(30):
        time.sleep(2)
        resp = kinesis.describe_stream_consumer(
            StreamARN=stream_arn,
            ConsumerName=consumer_name,
        )
        status = resp["ConsumerDescription"]["ConsumerStatus"]
        if status == "ACTIVE":
            print(f"  EFO consumer is ACTIVE")
            return consumer_arn
    raise RuntimeError(f"EFO consumer did not become ACTIVE within 60 seconds")

# COMMAND ----------

# --- Job Triggering and Polling ---

def run_pipeline_jobs(rtm_job_id, mb_job_id, notebook_params):
    """Trigger RTM + Microbatch jobs and wait for both to complete.
    Returns (rtm_success, rtm_seconds, mb_success, mb_seconds).
    """
    w = WorkspaceClient()

    # Trigger both jobs
    rtm_response = w.jobs.run_now(job_id=int(rtm_job_id), notebook_params=notebook_params)
    rtm_run_id = rtm_response.run_id
    print(f"  Triggered RTM job, run_id={rtm_run_id}")

    mb_response = w.jobs.run_now(job_id=int(mb_job_id), notebook_params=notebook_params)
    mb_run_id = mb_response.run_id
    print(f"  Triggered Microbatch job, run_id={mb_run_id}")

    # Poll both until complete
    start_time = time.time()
    rtm_done = False
    mb_done = False
    rtm_success = False
    mb_success = False
    rtm_exec_ms = 0
    mb_exec_ms = 0

    while not (rtm_done and mb_done):
        time.sleep(30)
        elapsed = time.time() - start_time

        if not rtm_done:
            run = w.jobs.get_run(run_id=rtm_run_id)
            state = run.state
            if state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                rtm_done = True
                rtm_success = state.result_state and state.result_state.value == "SUCCESS"
                rtm_exec_ms = run.execution_duration or 0
                rtm_setup_ms = run.setup_duration or 0
                print(f"  RTM finished: {state.result_state} (exec={rtm_exec_ms/1000:.0f}s, setup={rtm_setup_ms/1000:.0f}s)")

        if not mb_done:
            run = w.jobs.get_run(run_id=mb_run_id)
            state = run.state
            if state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                mb_done = True
                mb_success = state.result_state and state.result_state.value == "SUCCESS"
                mb_exec_ms = run.execution_duration or 0
                mb_setup_ms = run.setup_duration or 0
                print(f"  Microbatch finished: {state.result_state} (exec={mb_exec_ms/1000:.0f}s, setup={mb_setup_ms/1000:.0f}s)")

        if not (rtm_done and mb_done):
            print(f"  Waiting... ({elapsed:.0f}s elapsed)")

        if elapsed > 3600:
            print(f"  TIMEOUT after 1 hour")
            break

    rtm_seconds = rtm_exec_ms / 1000
    mb_seconds = mb_exec_ms / 1000
    return rtm_success, rtm_seconds, mb_success, mb_seconds

# COMMAND ----------

# --- Results Query ---

def count_results(full_table_name, run_folder, path_column):
    """Count rows in a Delta table matching the run folder."""
    try:
        df = spark.sql(
            f"SELECT COUNT(*) as cnt FROM {full_table_name} "
            f"WHERE {path_column} LIKE '%{run_folder}%'"
        )
        return df.first().cnt
    except Exception as e:
        print(f"  Warning: failed to query {full_table_name}: {e}")
        return 0

# COMMAND ----------

# --- Create Results Table ---

results_table = f"{catalog}.{schema}.benchmark_results_v2"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {results_table} (
        run_id STRING,
        config_name STRING,
        num_small INT,
        num_large INT,
        total_files INT,
        rtm_seconds DOUBLE,
        microbatch_seconds DOUBLE,
        speedup DOUBLE,
        rtm_row_count INT,
        mb_row_count INT,
        rtm_success BOOLEAN,
        mb_success BOOLEAN,
        run_timestamp TIMESTAMP
    )
""")
print(f"Results table: {results_table}")

# COMMAND ----------

# --- Main Benchmark Loop ---

PDF_DIR = "/tmp/benchmark_pdfs"
rtm_table = f"{catalog}.{schema}.parsed_pdfs_rtm"
mb_table = f"{catalog}.{schema}.parsed_pdfs_microbatch"

print(f"\n{'='*70}")
print(f"STARTING BENCHMARK SUITE: {len(configs)} configs")
print(f"RTM Job ID: {rtm_job_id} | Microbatch Job ID: {microbatch_job_id}")
print(f"{'='*70}")

all_results = []

for i, config in enumerate(configs):
    print(f"\n{'='*70}")
    print(f"BENCHMARK {i+1}/{len(configs)}: {config['name']} ({config['num_small']} small + {config['num_large']} large)")
    print(f"{'='*70}")

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_folder = f"run_{ts}"
    run_volume = f"{source_volume_base}/{run_folder}"
    s3_run_prefix = f"{s3_prefix}{run_folder}/"
    checkpoint_path = f"{source_volume_base}/{run_folder}/_checkpoints"

    try:
        # Step 1: Generate PDFs
        print(f"\n  [1/7] Generating PDFs...")
        filenames = generate_pdfs(PDF_DIR, config["num_small"], config["num_large"])

        # Step 2: Recreate Kinesis stream (must be BEFORE S3 upload so Lambda records aren't deleted)
        print(f"  [2/7] Recreating Kinesis stream...")
        recreate_stream(stream_name, consumer_name)

        # Step 3: Upload to UC Volume (for microbatch)
        print(f"  [3/7] Uploading to UC Volume...")
        upload_to_volume(PDF_DIR, run_volume)

        # Step 4: Upload to S3 (triggers Lambda -> Kinesis, records land in fresh stream)
        print(f"  [4/7] Uploading to S3...")
        upload_to_s3(PDF_DIR, s3_bucket, s3_run_prefix)

        # Step 5: Trigger both jobs
        print(f"  [5/7] Triggering pipeline jobs...")
        notebook_params = {
            "source_volume_path": run_volume,
            "stream_name": stream_name,
            "consumer_name": consumer_name,
            "checkpoint_base_path": checkpoint_path,
        }
        rtm_ok, rtm_secs, mb_ok, mb_secs = run_pipeline_jobs(rtm_job_id, microbatch_job_id, notebook_params)

        # Step 7: Query results
        print(f"  [6/7] Querying results...")
        rtm_rows = count_results(rtm_table, run_folder, "uc_file_path")
        mb_rows = count_results(mb_table, run_folder, "file_path")

        # Step 8: Write summary row
        total_files = config["num_small"] + config["num_large"]
        speedup = mb_secs / rtm_secs if rtm_secs > 0 else 0

        spark.sql(f"""
            INSERT INTO {results_table} VALUES (
                '{run_folder}', '{config["name"]}', {config["num_small"]}, {config["num_large"]},
                {total_files}, {rtm_secs:.2f}, {mb_secs:.2f}, {speedup:.2f},
                {rtm_rows}, {mb_rows}, {str(rtm_ok).lower()}, {str(mb_ok).lower()},
                current_timestamp()
            )
        """)

        result = {
            "config": config["name"],
            "files": total_files,
            "rtm_secs": round(rtm_secs, 1),
            "mb_secs": round(mb_secs, 1),
            "speedup": round(speedup, 2),
            "rtm_rows": rtm_rows,
            "mb_rows": mb_rows,
            "rtm_ok": rtm_ok,
            "mb_ok": mb_ok,
        }
        all_results.append(result)

        print(f"\n  [7/7] RESULT: RTM={rtm_secs:.1f}s, MB={mb_secs:.1f}s, Speedup={speedup:.2f}x, Rows={rtm_rows}/{mb_rows}")

    except Exception as e:
        print(f"\n  ERROR in config '{config['name']}': {e}")
        all_results.append({"config": config["name"], "error": str(e)})
        continue

    # Sleep briefly between configs to avoid resource contention
    if i < len(configs) - 1:
        print(f"\n  Sleeping 10s before next config...")
        time.sleep(10)

# COMMAND ----------

# --- Final Summary ---

print(f"\n{'='*70}")
print(f"BENCHMARK SUITE COMPLETE")
print(f"{'='*70}")
print(f"{'Config':<20} {'Files':>6} {'RTM(s)':>8} {'MB(s)':>8} {'Speedup':>8} {'RTM rows':>9} {'MB rows':>8}")
print("-" * 70)
for r in all_results:
    if "error" in r:
        print(f"{r['config']:<20} {'ERROR':>6}")
    else:
        print(
            f"{r['config']:<20} {r['files']:>6} {r['rtm_secs']:>8.1f} {r['mb_secs']:>8.1f} "
            f"{r['speedup']:>7.2f}x {r['rtm_rows']:>9} {r['mb_rows']:>8}"
        )
print("=" * 70)

# COMMAND ----------

# --- Display Results Table ---

display(spark.sql(f"SELECT * FROM {results_table} ORDER BY run_timestamp DESC"))
