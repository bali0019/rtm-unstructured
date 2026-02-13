#!/usr/bin/env python3
"""End-to-end smoke test: run benchmark with 2 files and validate results."""

import json
import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv


def run_cli(cmd, timeout=600):
    """Run a shell command and return (success, stdout, stderr)."""
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return result.returncode == 0, result.stdout.strip(), result.stderr.strip()


def get_warehouse_id(profile):
    """Get a SQL warehouse ID from the workspace."""
    success, stdout, stderr = run_cli(
        ["databricks", "warehouses", "list", "--profile", profile, "-o", "json"]
    )
    if success:
        try:
            warehouses = json.loads(stdout)
            if isinstance(warehouses, list) and warehouses:
                return warehouses[0].get("id", "")
        except json.JSONDecodeError:
            pass
    return ""


_warehouse_id_cache = {}


def run_sql_statement(statement, profile):
    """Execute a SQL statement via the Databricks REST API."""
    if profile not in _warehouse_id_cache:
        _warehouse_id_cache[profile] = get_warehouse_id(profile)
    warehouse_id = _warehouse_id_cache[profile]
    payload = json.dumps({
        "statement": statement,
        "wait_timeout": "50s",
        "warehouse_id": warehouse_id,
    })
    success, stdout, stderr = run_cli(
        [
            "databricks", "api", "post",
            "/api/2.0/sql/statements",
            "--json", payload,
            "--profile", profile,
        ]
    )
    if not success:
        return False, None
    try:
        output = json.loads(stdout)
        status = output.get("status", {}).get("state", "")
        if status == "FAILED":
            return False, None
        return True, output
    except json.JSONDecodeError:
        return False, None


def query_table_count(full_table, profile):
    """Query row count from a Delta table. Returns count or -1 on failure."""
    success, output = run_sql_statement(
        f"SELECT COUNT(*) AS cnt FROM {full_table}", profile
    )
    if not success:
        print(f"  FAIL: Could not query {full_table}")
        return -1

    try:
        rows = output.get("result", {}).get("data_array", [])
        if rows and len(rows) > 0:
            return int(rows[0][0]) if isinstance(rows[0], list) else int(rows[0])
    except (ValueError, IndexError, TypeError):
        pass

    print(f"  FAIL: Could not parse row count from {full_table}")
    return -1


def query_has_valid_docs(full_table, profile):
    """Check that parsed_doc column is non-empty and not ERROR."""
    success, output = run_sql_statement(
        f"SELECT LEFT(parsed_doc, 100) AS doc_preview "
        f"FROM {full_table} "
        f"WHERE parsed_doc IS NOT NULL AND parsed_doc != '' AND parsed_doc NOT LIKE 'ERROR:%' "
        f"LIMIT 5",
        profile,
    )
    if not success:
        print(f"  FAIL: Could not query parsed_doc from {full_table}")
        return False

    try:
        rows = output.get("result", {}).get("data_array", [])
        if rows and len(rows) > 0:
            return True
    except (TypeError, AttributeError):
        pass

    print(f"  FAIL: No valid parsed_doc rows found in {full_table}")
    return False


def main():
    load_dotenv()

    profile = os.environ.get("DATABRICKS_PROFILE", "DEFAULT")
    catalog = os.environ.get("CATALOG_NAME", "")
    schema = os.environ.get("SCHEMA_NAME", "")
    rtm_table = os.environ.get("RTM_TABLE_NAME", "parsed_pdfs_rtm")
    mb_table = os.environ.get("MICROBATCH_TABLE_NAME", "parsed_pdfs_microbatch")

    if not catalog or not schema:
        print("ERROR: CATALOG_NAME and SCHEMA_NAME must be set in .env")
        sys.exit(1)

    rtm_full = f"{catalog}.{schema}.{rtm_table}"
    mb_full = f"{catalog}.{schema}.{mb_table}"

    num_small = 1
    num_large = 1
    expected_new_rows = num_small + num_large

    # Step 1: Snapshot row counts before the run
    print("=" * 60)
    print(f"E2E SMOKE TEST: Running benchmark with {expected_new_rows} files")
    print("=" * 60)

    print("\n--- Snapshotting row counts before benchmark ---")
    before_counts = {}
    for label, full_table in [("RTM", rtm_full), ("Microbatch", mb_full)]:
        count = query_table_count(full_table, profile)
        # Table may not exist yet (-1) — treat as 0
        before_counts[label] = max(count, 0)
        print(f"  {label} before: {before_counts[label]} rows")

    # Step 2: Run benchmark (no --clean, we use before/after counts)
    benchmark_script = str(Path(__file__).parent / "run_benchmark.py")
    results_file = str(Path(__file__).parent / "smoke_test_e2e_results.json")

    success, stdout, stderr = run_cli(
        [
            sys.executable, benchmark_script,
            "--num-small", str(num_small),
            "--num-large", str(num_large),
            "--results-file", results_file,
        ],
        timeout=1800,
    )

    print(stdout)
    if stderr:
        print(stderr, file=sys.stderr)

    if not success:
        print("\nFAIL: Benchmark run failed")
        sys.exit(1)

    # Step 3: Validate row count increased by expected amount
    print("\n--- Validating results (before/after) ---")
    all_pass = True

    for label, full_table in [("RTM", rtm_full), ("Microbatch", mb_full)]:
        after_count = query_table_count(full_table, profile)
        before = before_counts[label]
        new_rows = after_count - before
        if new_rows >= expected_new_rows:
            print(
                f"  PASS: {label} table gained {new_rows} rows "
                f"({before} -> {after_count}, expected >= {expected_new_rows})"
            )
        else:
            print(
                f"  FAIL: {label} table gained {new_rows} rows "
                f"({before} -> {after_count}, expected >= {expected_new_rows})"
            )
            all_pass = False

    # Step 4: Validate parsed_doc content
    for label, full_table in [("RTM", rtm_full), ("Microbatch", mb_full)]:
        if query_has_valid_docs(full_table, profile):
            print(f"  PASS: {label} table has valid parsed_doc content")
        else:
            print(f"  FAIL: {label} table has no valid parsed_doc content")
            all_pass = False

    # Summary
    print("\n" + "=" * 60)
    if all_pass:
        print("E2E SMOKE TEST PASSED")
    else:
        print("E2E SMOKE TEST FAILED")
    print("=" * 60)

    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
