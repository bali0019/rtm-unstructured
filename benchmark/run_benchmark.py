#!/usr/bin/env python3
"""Run RTM vs Microbatch benchmark: generate PDFs, trigger jobs, collect results."""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import boto3
from dotenv import load_dotenv

# Allow importing setup modules from the project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from setup.aws_setup import KinesisSetup


def load_config():
    """Load configuration from .env file."""
    load_dotenv()

    required_keys = [
        "S3_BUCKET_NAME",
        "RTM_JOB_ID",
        "MICROBATCH_JOB_ID",
        "CATALOG_NAME",
        "SCHEMA_NAME",
        "RTM_TABLE_NAME",
        "MICROBATCH_TABLE_NAME",
    ]

    config = {}
    for key in required_keys:
        value = os.environ.get(key)
        if not value:
            print(f"ERROR: Missing required config key: {key}")
            sys.exit(1)
        config[key] = value

    # Optional keys with defaults
    config["DATABRICKS_PROFILE"] = os.environ.get("DATABRICKS_PROFILE", "e2demo-aws")
    config["AWS_REGION"] = os.environ.get("AWS_DEFAULT_REGION", os.environ.get("AWS_REGION", "us-east-1"))
    config["S3_PREFIX"] = os.environ.get("S3_PREFIX", "benchmark-uploads/")
    config["KINESIS_STREAM_NAME"] = os.environ.get("KINESIS_STREAM_NAME", "rtm-benchmark-stream")
    config["KINESIS_SHARD_COUNT"] = os.environ.get("KINESIS_SHARD_COUNT", "1")
    config["EFO_CONSUMER_NAME"] = os.environ.get("EFO_CONSUMER_NAME", "databricks-consumer")
    config["UC_VOLUME_PATH"] = os.environ.get(
        "UC_VOLUME_PATH",
        f"/Volumes/{config['CATALOG_NAME']}/{config['SCHEMA_NAME']}/benchmark_pdfs",
    )
    checkpoint_base = os.environ.get("CHECKPOINT_BASE_PATH", "")
    config["RTM_CHECKPOINT_PATH"] = os.environ.get(
        "RTM_CHECKPOINT_PATH",
        f"{checkpoint_base}/rtm_checkpoint" if checkpoint_base else "",
    )
    config["MICROBATCH_CHECKPOINT_PATH"] = os.environ.get(
        "MICROBATCH_CHECKPOINT_PATH",
        f"{checkpoint_base}/microbatch_checkpoint" if checkpoint_base else "",
    )

    return config


def run_databricks_cli(args, profile):
    """Run a databricks CLI command and return the result.

    Args:
        args: List of CLI arguments (without 'databricks' prefix).
        profile: Databricks CLI profile name.

    Returns:
        subprocess.CompletedProcess with stdout/stderr.
    """
    cmd = ["databricks"] + args + ["--profile", profile]
    print(f"  Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if result.returncode != 0:
        print(f"  CLI error (exit {result.returncode}): {result.stderr.strip()}")
    return result


def upload_to_s3(local_dir, bucket_name, prefix, region):
    """Upload all PDF files from local_dir to S3.

    Args:
        local_dir: Local directory containing PDFs.
        bucket_name: S3 bucket name.
        prefix: S3 key prefix for uploads.
        region: AWS region.

    Returns:
        List of uploaded S3 keys.
    """
    s3 = boto3.client("s3", region_name=region)
    uploaded = []

    pdf_files = sorted(Path(local_dir).glob("*.pdf"))
    if not pdf_files:
        print(f"WARNING: No PDF files found in {local_dir}")
        return uploaded

    print(f"Uploading {len(pdf_files)} PDFs to s3://{bucket_name}/{prefix}")

    for pdf_path in pdf_files:
        key = f"{prefix}{pdf_path.name}"
        file_size = pdf_path.stat().st_size
        s3.upload_file(str(pdf_path), bucket_name, key)
        uploaded.append(key)
        print(f"  Uploaded {pdf_path.name} ({file_size} bytes) -> s3://{bucket_name}/{key}")

    print(f"Uploaded {len(uploaded)} files to S3")
    return uploaded


def upload_to_volume(local_dir, volume_path, profile):
    """Upload all PDF files from local_dir to a UC Volume.

    Args:
        local_dir: Local directory containing PDFs.
        volume_path: Databricks Volume path (e.g. /Volumes/catalog/schema/volume).
        profile: Databricks CLI profile.

    Returns:
        List of uploaded Volume paths.
    """
    uploaded = []
    pdf_files = sorted(Path(local_dir).glob("*.pdf"))
    if not pdf_files:
        print(f"WARNING: No PDF files found in {local_dir}")
        return uploaded

    print(f"Uploading {len(pdf_files)} PDFs to Volume: {volume_path}")

    for pdf_path in pdf_files:
        dest = f"dbfs:{volume_path}/{pdf_path.name}"
        result = run_databricks_cli(
            ["fs", "cp", str(pdf_path), dest],
            profile,
        )
        if result.returncode == 0:
            uploaded.append(dest)
            print(f"  Uploaded {pdf_path.name} -> {dest}")
        else:
            print(f"  FAILED to upload {pdf_path.name}: {result.stderr.strip()}")

    print(f"Uploaded {len(uploaded)} files to UC Volume")
    return uploaded


def trigger_job(job_id, profile, notebook_params=None):
    """Trigger a Databricks job and return the run ID.

    Args:
        job_id: Databricks job ID.
        profile: Databricks CLI profile.
        notebook_params: Optional dict of notebook parameter overrides.

    Returns:
        Run ID string, or None on failure.
    """
    if notebook_params:
        payload = json.dumps({"job_id": int(job_id), "notebook_params": notebook_params})
        cmd = ["jobs", "run-now", "--no-wait", "--json", payload]
    else:
        cmd = ["jobs", "run-now", str(job_id), "--no-wait"]

    result = run_databricks_cli(
        cmd,
        profile,
    )
    if result.returncode != 0:
        print(f"ERROR: Failed to trigger job {job_id}")
        return None

    try:
        output = json.loads(result.stdout)
        run_id = str(output.get("run_id", ""))
        if run_id:
            print(f"Triggered job {job_id}, run ID: {run_id}")
            return run_id
    except json.JSONDecodeError:
        pass

    print(f"ERROR: Could not parse run ID from output: {result.stdout}")
    return None


def wait_for_job(run_id, profile, poll_interval=30, timeout=3600):
    """Poll a Databricks job run until it completes.

    Args:
        run_id: Databricks run ID.
        profile: Databricks CLI profile.
        poll_interval: Seconds between status checks.
        timeout: Maximum seconds to wait.

    Returns:
        Tuple of (success: bool, duration_seconds: float).
    """
    start_time = time.time()
    terminal_states = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}

    print(f"Waiting for run {run_id} to complete (poll every {poll_interval}s, timeout {timeout}s)")

    while True:
        elapsed = time.time() - start_time
        if elapsed > timeout:
            print(f"ERROR: Run {run_id} timed out after {timeout}s")
            return False, elapsed

        result = run_databricks_cli(
            ["jobs", "get-run", str(run_id)],
            profile,
        )
        if result.returncode != 0:
            print(f"WARNING: Failed to get run status, retrying in {poll_interval}s")
            time.sleep(poll_interval)
            continue

        try:
            run_info = json.loads(result.stdout)
        except json.JSONDecodeError:
            print(f"WARNING: Could not parse run info, retrying in {poll_interval}s")
            time.sleep(poll_interval)
            continue

        life_cycle_state = run_info.get("state", {}).get("life_cycle_state", "UNKNOWN")
        result_state = run_info.get("state", {}).get("result_state", "")

        print(
            f"  Run {run_id}: state={life_cycle_state}, result={result_state}, "
            f"elapsed={elapsed:.0f}s"
        )

        if life_cycle_state in terminal_states:
            success = result_state == "SUCCESS"
            if not success:
                state_message = run_info.get("state", {}).get("state_message", "")
                print(f"  Run {run_id} finished with result: {result_state}")
                if state_message:
                    print(f"  Message: {state_message}")
            else:
                print(f"  Run {run_id} completed successfully in {elapsed:.1f}s")
            return success, elapsed

        time.sleep(poll_interval)


def clear_checkpoint(checkpoint_path, profile):
    """Remove a streaming checkpoint directory.

    Args:
        checkpoint_path: Databricks filesystem path to checkpoint.
        profile: Databricks CLI profile.
    """
    if not checkpoint_path:
        print("No checkpoint path configured, skipping checkpoint cleanup")
        return

    print(f"Clearing checkpoint: {checkpoint_path}")
    result = run_databricks_cli(
        ["fs", "rm", "-r", f"dbfs:{checkpoint_path}"],
        profile,
    )
    if result.returncode == 0:
        print("  Checkpoint cleared")
    else:
        print(f"  Checkpoint clear failed (may not exist): {result.stderr.strip()}")


def get_warehouse_id(profile):
    """Get a SQL warehouse ID from the workspace."""
    cmd = ["databricks", "warehouses", "list", "--profile", profile, "-o", "json"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if result.returncode == 0:
        try:
            warehouses = json.loads(result.stdout)
            if isinstance(warehouses, list) and warehouses:
                return warehouses[0].get("id", "")
        except json.JSONDecodeError:
            pass
    return ""


_warehouse_id_cache = {}


def run_sql_statement(statement, profile):
    """Execute a SQL statement via the Databricks REST API.

    Args:
        statement: SQL statement to execute.
        profile: Databricks CLI profile name.

    Returns:
        Tuple of (success, parsed_json_output).
    """
    if profile not in _warehouse_id_cache:
        _warehouse_id_cache[profile] = get_warehouse_id(profile)
    warehouse_id = _warehouse_id_cache[profile]
    payload = json.dumps({
        "statement": statement,
        "wait_timeout": "50s",
        "warehouse_id": warehouse_id,
    })
    cmd = [
        "databricks", "api", "post",
        "/api/2.0/sql/statements",
        "--json", payload,
        "--profile", profile,
    ]
    print(f"  Running SQL: {statement[:100]}...")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if result.returncode != 0:
        print(f"  SQL error: {result.stderr.strip()}")
        return False, None

    try:
        output = json.loads(result.stdout)
        status = output.get("status", {}).get("state", "")
        if status == "FAILED":
            msg = output.get("status", {}).get("error", {}).get("message", "unknown")
            print(f"  SQL failed: {msg}")
            return False, None
        return True, output
    except json.JSONDecodeError:
        return False, None


def query_results(config, table_name):
    """Query per-file processing results from a Delta table.

    Args:
        config: Configuration dict.
        table_name: Delta table name.

    Returns:
        List of dicts with per-file results.
    """
    full_table = f"{config['CATALOG_NAME']}.{config['SCHEMA_NAME']}.{table_name}"
    # RTM table uses uc_file_path/processing_timestamp;
    # microbatch uses file_path/file_size_bytes/processing_start_timestamp.
    # Use COALESCE to handle both schemas.
    query = (
        f"SELECT * "
        f"FROM {full_table} "
        f"ORDER BY 1"
    )

    print(f"Querying results from {full_table}")
    success, output = run_sql_statement(query, config["DATABRICKS_PROFILE"])
    if not success:
        print(f"WARNING: Failed to query {full_table}")
        return []

    try:
        result_data = output.get("result", {})
        rows = result_data.get("data_array", [])
        if isinstance(rows, list):
            return rows
    except (AttributeError, TypeError):
        print(f"WARNING: Could not parse query results")

    return []


def clean_previous_run(config):
    """Drop Delta tables, clear checkpoints, and remove local PDFs.

    Args:
        config: Configuration dict from load_config().
    """
    profile = config["DATABRICKS_PROFILE"]
    catalog = config["CATALOG_NAME"]
    schema = config["SCHEMA_NAME"]

    # Drop Delta tables
    for table_key in ("RTM_TABLE_NAME", "MICROBATCH_TABLE_NAME"):
        full_table = f"{catalog}.{schema}.{config[table_key]}"
        print(f"Dropping table: {full_table}")
        run_sql_statement(f"DROP TABLE IF EXISTS {full_table}", profile)

    # Clear streaming checkpoints
    clear_checkpoint(config["RTM_CHECKPOINT_PATH"], profile)
    clear_checkpoint(config["MICROBATCH_CHECKPOINT_PATH"], profile)

    # Clear local PDFs from output dir
    sample_dir = Path("benchmark/sample_pdfs")
    if sample_dir.exists():
        pdf_files = list(sample_dir.glob("*.pdf"))
        if pdf_files:
            print(f"Removing {len(pdf_files)} local PDFs from {sample_dir}")
            for f in pdf_files:
                f.unlink()

    print("Previous run artifacts cleaned.\n")


def run_benchmark(
    config, pdf_dir, skip_generate=False, results_file=None, num_small=20, num_large=5, clean=False
):
    """Run the full RTM vs Microbatch benchmark.

    Args:
        config: Configuration dict from load_config().
        pdf_dir: Directory containing (or to generate) test PDFs.
        skip_generate: If True, skip PDF generation step.
        results_file: Path to write results JSON. Auto-generated if None.
        num_small: Number of small PDFs to generate.
        num_large: Number of large PDFs to generate.
        clean: If True, drop tables and clear checkpoints before running.
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_folder = f"run_{timestamp}"
    if results_file is None:
        results_file = f"benchmark/results_{timestamp}.json"

    if clean:
        print("\n--- Step 0: Cleaning previous run ---")
        clean_previous_run(config)

    results = {
        "timestamp": timestamp,
        "run_folder": run_folder,
        "config": {
            "s3_bucket": config["S3_BUCKET_NAME"],
            "catalog": config["CATALOG_NAME"],
            "schema": config["SCHEMA_NAME"],
            "rtm_table": config["RTM_TABLE_NAME"],
            "microbatch_table": config["MICROBATCH_TABLE_NAME"],
        },
    }

    # Step 1: Generate test PDFs
    if skip_generate:
        pdf_count = len(list(Path(pdf_dir).glob("*.pdf")))
        print(f"Skipping PDF generation. Found {pdf_count} existing PDFs in {pdf_dir}")
        if pdf_count == 0:
            print("ERROR: No PDFs found. Run without --skip-generate first.")
            sys.exit(1)
    else:
        print("\n--- Step 1: Generating test PDFs ---")
        # Import and run generator
        sys.path.insert(0, str(Path(__file__).parent))
        from generate_test_pdfs import generate_batch

        batch_info = generate_batch(output_dir=pdf_dir, num_small=num_small, num_large=num_large)
        results["batch_info"] = batch_info

    # Step 2: Recreate Kinesis stream (guarantees empty stream, apples-to-apples)
    print("\n--- Step 2: Recreating Kinesis stream (clean slate) ---")
    kinesis = KinesisSetup(
        stream_name=config["KINESIS_STREAM_NAME"],
        region=config.get("AWS_REGION", "us-east-1"),
        shard_count=int(config.get("KINESIS_SHARD_COUNT", "1")),
    )
    efo_consumer = config.get("EFO_CONSUMER_NAME", "databricks-consumer")
    # Delete existing stream (with all consumers)
    try:
        kinesis.kinesis_client.delete_stream(
            StreamName=config["KINESIS_STREAM_NAME"],
            EnforceConsumerDeletion=True,
        )
        print(f"  Deleting stream '{config['KINESIS_STREAM_NAME']}'...")
        waiter = kinesis.kinesis_client.get_waiter("stream_not_exists")
        waiter.wait(StreamName=config["KINESIS_STREAM_NAME"])
        print("  Stream deleted")
    except Exception as e:
        if "ResourceNotFoundException" in str(e):
            print("  Stream does not exist, skipping delete")
        else:
            print(f"  Warning: {e}")

    # Create fresh stream + EFO consumer
    if not kinesis.create_kinesis_stream():
        print("ERROR: Failed to create Kinesis stream. Aborting.")
        sys.exit(1)
    consumer_arn = kinesis.register_efo_consumer(efo_consumer)
    if not consumer_arn:
        print("ERROR: Failed to register EFO consumer. Aborting.")
        sys.exit(1)
    results["stream_recreated"] = True

    # Step 3: Upload PDFs to S3 with per-run subfolder (triggers Lambda -> Kinesis)
    print(f"\n--- Step 3: Uploading PDFs to S3 ({run_folder}) ---")
    s3_prefix = f"{config['S3_PREFIX']}{run_folder}/"
    s3_keys = upload_to_s3(pdf_dir, config["S3_BUCKET_NAME"], s3_prefix, config["AWS_REGION"])
    results["s3_upload_count"] = len(s3_keys)

    # Step 4: Upload PDFs to UC Volume with per-run subfolder (for microbatch)
    run_volume_path = f"{config['UC_VOLUME_PATH']}/{run_folder}"
    print(f"\n--- Step 4: Uploading PDFs to UC Volume ({run_folder}) ---")
    # Create the run subfolder first (Volumes don't auto-create directories)
    print(f"  Creating directory: {run_volume_path}")
    run_databricks_cli(["fs", "mkdir", f"dbfs:{run_volume_path}"], config["DATABRICKS_PROFILE"])
    volume_paths = upload_to_volume(pdf_dir, run_volume_path, config["DATABRICKS_PROFILE"])
    results["volume_upload_count"] = len(volume_paths)

    # Step 5: Clear checkpoints
    print("\n--- Step 5: Clearing streaming checkpoints ---")
    clear_checkpoint(config["RTM_CHECKPOINT_PATH"], config["DATABRICKS_PROFILE"])
    clear_checkpoint(config["MICROBATCH_CHECKPOINT_PATH"], config["DATABRICKS_PROFILE"])

    # Step 6: Trigger both jobs in parallel with run-specific volume path
    print("\n--- Step 6: Triggering RTM + Microbatch jobs in parallel ---")
    run_params = {"source_volume_path": run_volume_path}
    rtm_run_id = trigger_job(config["RTM_JOB_ID"], config["DATABRICKS_PROFILE"], notebook_params=run_params)
    mb_run_id = trigger_job(config["MICROBATCH_JOB_ID"], config["DATABRICKS_PROFILE"], notebook_params=run_params)

    if rtm_run_id is None:
        print("ERROR: Failed to trigger RTM job. Aborting.")
        sys.exit(1)
    if mb_run_id is None:
        print("ERROR: Failed to trigger Microbatch job. Aborting.")
        sys.exit(1)

    # Step 7: Wait for both jobs concurrently
    print("\n--- Step 7: Waiting for both jobs to complete ---")
    from concurrent.futures import ThreadPoolExecutor

    profile = config["DATABRICKS_PROFILE"]
    with ThreadPoolExecutor(max_workers=2) as executor:
        rtm_future = executor.submit(wait_for_job, rtm_run_id, profile)
        mb_future = executor.submit(wait_for_job, mb_run_id, profile)
        rtm_success, rtm_duration = rtm_future.result()
        mb_success, mb_duration = mb_future.result()

    results["rtm_total_seconds"] = round(rtm_duration, 2)
    results["rtm_success"] = rtm_success
    results["microbatch_total_seconds"] = round(mb_duration, 2)
    results["microbatch_success"] = mb_success

    # Step 8: Query per-file results
    print("\n--- Step 8: Querying per-file results ---")
    results["rtm_per_file"] = query_results(config, config["RTM_TABLE_NAME"])
    results["microbatch_per_file"] = query_results(config, config["MICROBATCH_TABLE_NAME"])

    # Compute throughput
    total_files = len(s3_keys)
    if rtm_duration > 0 and total_files > 0:
        results["rtm_files_per_minute"] = round(total_files / (rtm_duration / 60), 2)
    else:
        results["rtm_files_per_minute"] = 0

    if mb_duration > 0 and total_files > 0:
        results["microbatch_files_per_minute"] = round(total_files / (mb_duration / 60), 2)
    else:
        results["microbatch_files_per_minute"] = 0

    # Write results
    os.makedirs(os.path.dirname(results_file) or ".", exist_ok=True)
    with open(results_file, "w") as f:
        json.dump(results, f, indent=2, default=str)
    print(f"\nResults written to {results_file}")

    # Print summary
    print("\n" + "=" * 60)
    print("BENCHMARK RESULTS SUMMARY")
    print("=" * 60)
    print(f"Total files:              {total_files}")
    print(f"RTM total time:           {results['rtm_total_seconds']}s")
    print(f"Microbatch total time:    {results['microbatch_total_seconds']}s")
    print(f"RTM throughput:           {results['rtm_files_per_minute']} files/min")
    print(f"Microbatch throughput:    {results['microbatch_files_per_minute']} files/min")
    print(f"RTM success:              {results['rtm_success']}")
    print(f"Microbatch success:       {results['microbatch_success']}")

    if rtm_duration > 0 and mb_duration > 0:
        speedup = mb_duration / rtm_duration
        print(f"RTM speedup factor:       {speedup:.2f}x")

    print("=" * 60)

    return results


def main():
    parser = argparse.ArgumentParser(
        description="Run RTM vs Microbatch benchmark: generate PDFs, trigger jobs, collect results."
    )
    parser.add_argument(
        "--skip-generate",
        action="store_true",
        help="Skip PDF generation (use existing files in output dir)",
    )
    parser.add_argument(
        "--output-dir",
        default="benchmark/sample_pdfs",
        help="Directory for test PDFs (default: benchmark/sample_pdfs)",
    )
    parser.add_argument(
        "--results-file",
        default=None,
        help="Path to write results JSON (default: benchmark/results_{timestamp}.json)",
    )
    parser.add_argument(
        "--num-small",
        type=int,
        default=20,
        help="Number of small PDFs to generate (default: 20)",
    )
    parser.add_argument(
        "--num-large",
        type=int,
        default=5,
        help="Number of large PDFs to generate (default: 5)",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Drop Delta tables, clear checkpoints, and remove local PDFs before running",
    )
    args = parser.parse_args()

    config = load_config()
    run_benchmark(
        config=config,
        pdf_dir=args.output_dir,
        skip_generate=args.skip_generate,
        results_file=args.results_file,
        num_small=args.num_small,
        num_large=args.num_large,
        clean=args.clean,
    )


if __name__ == "__main__":
    main()
