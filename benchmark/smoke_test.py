#!/usr/bin/env python3
"""Pre-benchmark smoke test: verify all infrastructure is ready before running benchmarks."""

import json
import os
import subprocess
import sys
from pathlib import Path

import boto3
from dotenv import load_dotenv


def run_cli(cmd, capture=True):
    """Run a shell command and return (success, stdout, stderr)."""
    result = subprocess.run(cmd, capture_output=capture, text=True, timeout=60)
    return result.returncode == 0, result.stdout.strip(), result.stderr.strip()


def check(name, ok, detail=""):
    """Print check result and return success bool."""
    status = "PASS" if ok else "FAIL"
    msg = f"  [{status}] {name}"
    if detail:
        msg += f" -- {detail}"
    print(msg)
    return ok


def smoke_test():
    """Run all smoke tests. Returns True if all pass."""
    load_dotenv()

    profile = os.environ.get("DATABRICKS_PROFILE", "DEFAULT")
    region = os.environ.get("AWS_REGION", "us-east-1")
    s3_bucket = os.environ.get("S3_BUCKET_NAME", "")
    stream_name = os.environ.get("KINESIS_STREAM_NAME", "rtm-benchmark-stream")
    consumer_name = os.environ.get("EFO_CONSUMER_NAME", "databricks-consumer")
    secrets_scope = os.environ.get("SECRETS_SCOPE", "rtm-benchmark-scope")
    catalog = os.environ.get("CATALOG_NAME", "")
    schema = os.environ.get("SCHEMA_NAME", "rtm_benchmark")
    volume_path = os.environ.get(
        "UC_VOLUME_PATH", f"/Volumes/{catalog}/{schema}/benchmark_pdfs" if catalog else ""
    )

    all_pass = True
    failures = []

    # --- AWS Checks ---
    print("\n=== AWS Infrastructure ===")

    # 1. AWS credentials
    try:
        sts = boto3.client("sts", region_name=region)
        identity = sts.get_caller_identity()
        account = identity["Account"]
        ok = check("AWS credentials", True, f"account {account}")
    except Exception as e:
        ok = check("AWS credentials", False, str(e))
    if not ok:
        all_pass = False
        failures.append("AWS credentials invalid or expired")

    # 2. S3 bucket
    try:
        s3 = boto3.client("s3", region_name=region)
        s3.head_bucket(Bucket=s3_bucket)
        ok = check("S3 bucket", True, s3_bucket)
    except Exception as e:
        ok = check("S3 bucket", False, f"{s3_bucket}: {e}")
    if not ok:
        all_pass = False
        failures.append(f"S3 bucket {s3_bucket} not accessible")

    # 3. Kinesis stream
    try:
        kinesis = boto3.client("kinesis", region_name=region)
        desc = kinesis.describe_stream(StreamName=stream_name)
        status = desc["StreamDescription"]["StreamStatus"]
        shard_count = len(desc["StreamDescription"]["Shards"])
        ok = check(
            "Kinesis stream", status == "ACTIVE", f"{stream_name}: {status}, {shard_count} shard(s)"
        )
    except Exception as e:
        ok = check("Kinesis stream", False, f"{stream_name}: {e}")
    if not ok:
        all_pass = False
        failures.append(f"Kinesis stream {stream_name} not active")

    # 4. EFO consumer
    try:
        consumers = kinesis.list_stream_consumers(
            StreamARN=desc["StreamDescription"]["StreamARN"]
        )
        consumer_names = [c["ConsumerName"] for c in consumers.get("Consumers", [])]
        found = consumer_name in consumer_names
        ok = check(
            "EFO consumer",
            found,
            f"{'found' if found else 'NOT found'}: {consumer_name} (available: {consumer_names})",
        )
    except Exception as e:
        ok = check("EFO consumer", False, str(e))
    if not ok:
        all_pass = False
        failures.append(f"EFO consumer {consumer_name} not found")

    # 5. Lambda function
    try:
        lam = boto3.client("lambda", region_name=region)
        lambda_name = os.environ.get("LAMBDA_FUNCTION_NAME", f"s3-to-kinesis-{stream_name.rsplit('-stream', 1)[0]}")
        func = lam.get_function(FunctionName=lambda_name)
        state = func["Configuration"]["State"]
        ok = check("Lambda function", state == "Active", f"{lambda_name}: {state}")
    except Exception as e:
        ok = check("Lambda function", False, f"{lambda_name}: {e}")
    if not ok:
        all_pass = False
        failures.append(f"Lambda function not active")

    # --- Databricks Checks ---
    print("\n=== Databricks Infrastructure ===")

    # 6. Databricks CLI auth
    success, stdout, stderr = run_cli(
        ["databricks", "auth", "env", "--profile", profile]
    )
    if success:
        try:
            env_info = json.loads(stdout)
            host = env_info.get("env", {}).get("DATABRICKS_HOST", "unknown")
            ok = check("Databricks CLI auth", True, f"profile={profile}, host={host}")
        except json.JSONDecodeError:
            ok = check("Databricks CLI auth", True, f"profile={profile}")
    else:
        ok = check("Databricks CLI auth", False, stderr[:100])
    if not ok:
        all_pass = False
        failures.append("Databricks CLI auth failed")

    # 7. Secrets scope and keys
    required_secrets = ["aws_access_key", "aws_secret_key", "client_id", "client_secret"]
    success, stdout, stderr = run_cli(
        ["databricks", "secrets", "list-secrets", secrets_scope, "--profile", profile, "-o", "json"]
    )
    if success:
        try:
            secrets_list = json.loads(stdout)
            secret_keys = [s.get("key", "") for s in secrets_list]
            missing = [k for k in required_secrets if k not in secret_keys]
            ok = check(
                "Secrets scope",
                len(missing) == 0,
                f"{secrets_scope}: {'all keys present' if not missing else f'MISSING: {missing}'}",
            )
        except json.JSONDecodeError:
            ok = check("Secrets scope", False, "could not parse secrets list")
    else:
        ok = check("Secrets scope", False, f"{secrets_scope}: {stderr[:100]}")
    if not ok:
        all_pass = False
        failures.append(f"Secrets scope missing keys: {missing if 'missing' in dir() else 'unknown'}")

    # 8. UC Volume
    success, stdout, stderr = run_cli(
        ["databricks", "fs", "ls", f"dbfs:{volume_path}", "--profile", profile]
    )
    if success:
        file_count = len([l for l in stdout.strip().split("\n") if l.strip()]) if stdout.strip() else 0
        ok = check("UC Volume", True, f"{volume_path}: {file_count} items")
    else:
        ok = check("UC Volume", False, f"{volume_path}: {stderr[:100]}")
    if not ok:
        all_pass = False
        failures.append(f"UC Volume {volume_path} not accessible")

    # 9. DAB bundle jobs
    for job_name in ["rtm-streaming-benchmark", "microbatch-streaming-benchmark", "benchmark-analysis"]:
        success, stdout, stderr = run_cli(
            ["databricks", "jobs", "list", "--name", job_name, "--profile", profile, "-o", "json"]
        )
        if success:
            try:
                jobs = json.loads(stdout)
                job_list = jobs.get("jobs", jobs) if isinstance(jobs, dict) else jobs
                found = len(job_list) > 0 if isinstance(job_list, list) else False
                ok = check(f"Job: {job_name}", found, "exists" if found else "NOT FOUND")
            except json.JSONDecodeError:
                ok = check(f"Job: {job_name}", False, "parse error")
        else:
            ok = check(f"Job: {job_name}", False, stderr[:80])
        if not ok:
            all_pass = False
            failures.append(f"Job {job_name} not found")

    # 10. Clusters
    success, stdout, stderr = run_cli(
        ["databricks", "clusters", "list", "--profile", profile, "-o", "json"]
    )
    if success:
        try:
            clusters = json.loads(stdout)
            cluster_list = clusters.get("clusters", clusters) if isinstance(clusters, dict) else clusters
            for cname in ["rtm-benchmark-cluster", "microbatch-benchmark-cluster"]:
                matches = [c for c in cluster_list if c.get("cluster_name") == cname]
                if matches:
                    state = matches[0].get("state", "UNKNOWN")
                    ok = check(f"Cluster: {cname}", True, f"state={state}")
                else:
                    ok = check(f"Cluster: {cname}", False, "NOT FOUND")
                if not ok:
                    all_pass = False
                    failures.append(f"Cluster {cname} not found")
        except json.JSONDecodeError:
            ok = check("Clusters", False, "parse error")
            all_pass = False
    else:
        ok = check("Clusters", False, stderr[:80])
        all_pass = False

    # 11. Target Delta tables
    print("\n=== Target Tables ===")
    rtm_table = os.environ.get("RTM_TABLE_NAME", "parsed_pdfs_rtm")
    mb_table = os.environ.get("MICROBATCH_TABLE_NAME", "parsed_pdfs_microbatch")

    warehouse_id = ""
    success, stdout, stderr = run_cli(
        ["databricks", "warehouses", "list", "--profile", profile, "-o", "json"]
    )
    if success:
        try:
            warehouses = json.loads(stdout)
            if isinstance(warehouses, list) and warehouses:
                warehouse_id = warehouses[0].get("id", "")
        except json.JSONDecodeError:
            pass

    for label, table_name in [("RTM", rtm_table), ("Microbatch", mb_table)]:
        full_table = f"{catalog}.{schema}.{table_name}"
        if not warehouse_id:
            ok = check(f"Table: {full_table}", False, "no SQL warehouse found")
            all_pass = False
            failures.append(f"Cannot check table {full_table}: no SQL warehouse")
            continue

        payload = json.dumps({
            "statement": f"SELECT COUNT(*) AS cnt FROM {full_table}",
            "wait_timeout": "30s",
            "warehouse_id": warehouse_id,
        })
        success, stdout, stderr = run_cli([
            "databricks", "api", "post", "/api/2.0/sql/statements",
            "--json", payload, "--profile", profile,
        ])
        if success:
            try:
                output = json.loads(stdout)
                state = output.get("status", {}).get("state", "")
                if state == "FAILED":
                    error_msg = output.get("status", {}).get("error", {}).get("message", "")
                    if "TABLE_OR_VIEW_NOT_FOUND" in error_msg:
                        ok = check(f"Table: {full_table}", True, "does not exist yet (will be created by benchmark)")
                    else:
                        ok = check(f"Table: {full_table}", False, error_msg[:80])
                else:
                    rows = output.get("result", {}).get("data_array", [])
                    count = int(rows[0][0]) if rows else 0
                    ok = check(f"Table: {full_table}", True, f"queryable, {count} rows")
            except (json.JSONDecodeError, ValueError, IndexError, TypeError):
                ok = check(f"Table: {full_table}", False, "could not parse query result")
        else:
            ok = check(f"Table: {full_table}", False, stderr[:80])

        if not ok:
            all_pass = False
            failures.append(f"Table {full_table} not queryable")

    # --- Summary ---
    print("\n" + "=" * 50)
    if all_pass:
        print("ALL CHECKS PASSED -- ready for benchmark")
    else:
        print(f"FAILURES ({len(failures)}):")
        for f in failures:
            print(f"  - {f}")
        print("\nFix the above issues before running the benchmark.")
    print("=" * 50)

    return all_pass


if __name__ == "__main__":
    success = smoke_test()
    sys.exit(0 if success else 1)
