#!/usr/bin/env python3
"""
Standalone Zerobus write test.

Sends 3 mock records to the RTM Delta table via Zerobus SDK
to isolate whether the write path works independently of the full RTM pipeline
(Kinesis read, PDF parsing, Spark ForeachWriter serialization).

Usage:
    ZEROBUS_CLIENT_SECRET=<secret> .venv/bin/python benchmark/test_zerobus_write.py

Or provide client_secret interactively when prompted.
Reads configuration from .env file.
"""

import json
import os
import subprocess
import sys
import time

from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Configuration (reads from .env)
# ---------------------------------------------------------------------------
WORKSPACE_URL = os.environ.get("WORKSPACE_URL", "")
ZEROBUS_SERVER_ENDPOINT = os.environ.get("ZEROBUS_SERVER_ENDPOINT", "")
CLIENT_ID = os.environ.get("SP_CLIENT_ID", "")
_catalog = os.environ.get("CATALOG_NAME", "")
_schema = os.environ.get("SCHEMA_NAME", "rtm_benchmark")
_table = os.environ.get("RTM_TABLE_NAME", "parsed_pdfs_rtm")
TABLE_NAME = f"{_catalog}.{_schema}.{_table}" if _catalog else ""
DATABRICKS_PROFILE = os.environ.get("DATABRICKS_PROFILE", "DEFAULT")

# Marker to identify test records when querying
TEST_MARKER = f"zerobus_write_test_{int(time.time())}"


def get_client_secret():
    """Get client_secret from env var or prompt."""
    secret = os.environ.get("ZEROBUS_CLIENT_SECRET", "").strip()
    if secret:
        return secret
    try:
        import getpass
        secret = getpass.getpass("Enter ZEROBUS_CLIENT_SECRET (SP client_secret): ").strip()
    except EOFError:
        pass
    if not secret:
        print("ERROR: ZEROBUS_CLIENT_SECRET is required.")
        print("Set env var or provide interactively.")
        sys.exit(1)
    return secret


def main():
    print("=" * 60)
    print("Standalone Zerobus Write Test")
    print("=" * 60)
    print(f"Workspace:  {WORKSPACE_URL}")
    print(f"Endpoint:   {ZEROBUS_SERVER_ENDPOINT}")
    print(f"Table:      {TABLE_NAME}")
    print(f"Client ID:  {CLIENT_ID}")
    print(f"Marker:     {TEST_MARKER}")
    print("=" * 60)
    print()

    client_secret = get_client_secret()

    # ------------------------------------------------------------------
    # Step 1: Import Zerobus SDK
    # ------------------------------------------------------------------
    print("Step 1: Import Zerobus SDK")
    print("-" * 60)
    try:
        from zerobus.sdk.sync import ZerobusSdk
        from zerobus.sdk.shared import TableProperties
        print("  OK - Zerobus SDK imported")
    except ImportError as e:
        print(f"  FAIL - {e}")
        print("  Install with: pip install databricks-zerobus-ingest-sdk")
        sys.exit(1)

    # ------------------------------------------------------------------
    # Step 2: Build protobuf schema
    # ------------------------------------------------------------------
    print()
    print("Step 2: Load protobuf schema")
    print("-" * 60)
    try:
        from google.protobuf import descriptor_pool as _descriptor_pool
        from google.protobuf import runtime_version as _runtime_version
        from google.protobuf.internal import builder as _builder

        _runtime_version.ValidateProtobufRuntimeVersion(
            _runtime_version.Domain.PUBLIC, 6, 31, 1, "", "parsed_pdfs_rtm_simple.proto"
        )

        DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(
            b'\n\x1cparsed_pdfs_rtm_simple.proto"\x93\x01\n\x19parsed_pdfs_rtm_simple_v1'
            b"\x12\x14\n\x0cuc_file_path\x18\x01 \x01(\t\x12\x17\n\x0fsequence_number"
            b"\x18\x02 \x01(\t\x12\x15\n\rpartition_key\x18\x03 \x01(\t\x12\x1c\n\x14"
            b"processing_timestamp\x18\x04 \x01(\x03\x12\x12\n\nparsed_doc\x18\x05 \x01"
            b"(\tb\x06proto3"
        )

        _globals = {}
        _builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
        _builder.BuildTopDescriptorsAndMessages(
            DESCRIPTOR, "parsed_pdfs_rtm_simple_pb2", _globals
        )

        MessageClass = _globals["parsed_pdfs_rtm_simple_v1"]
        fields = [f.name for f in MessageClass.DESCRIPTOR.fields]
        print(f"  OK - Fields: {fields}")
    except Exception as e:
        print(f"  FAIL - {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    # ------------------------------------------------------------------
    # Step 3: Initialize SDK and create stream
    # ------------------------------------------------------------------
    print()
    print("Step 3: Create Zerobus stream (tests OAuth)")
    print("-" * 60)
    try:
        sdk = ZerobusSdk(ZEROBUS_SERVER_ENDPOINT, WORKSPACE_URL)
        table_properties = TableProperties(TABLE_NAME, MessageClass.DESCRIPTOR)
        stream = sdk.create_stream(CLIENT_ID, client_secret, table_properties)
        print("  OK - Stream created (OAuth succeeded)")
    except Exception as e:
        print(f"  FAIL - {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    # ------------------------------------------------------------------
    # Step 4: Ingest 3 mock records
    # ------------------------------------------------------------------
    print()
    print("Step 4: Ingest 3 mock records")
    print("-" * 60)

    mock_records = []
    for i in range(1, 4):
        mock_records.append({
            "uc_file_path": f"/test/{TEST_MARKER}/mock_{i}.pdf",
            "sequence_number": f"test-seq-{TEST_MARKER}-{i}",
            "partition_key": f"test-pk-{i}",
            "processing_timestamp": int(time.time() * 1_000_000),
            "parsed_doc": f"Mock parsed content #{i} -- marker={TEST_MARKER}",
        })

    ingested = 0
    for i, data in enumerate(mock_records, 1):
        try:
            record = MessageClass(
                uc_file_path=data["uc_file_path"],
                sequence_number=data["sequence_number"],
                partition_key=data["partition_key"],
                processing_timestamp=data["processing_timestamp"],
                parsed_doc=data["parsed_doc"],
            )
            ack = stream.ingest_record(record)
            ack.wait_for_ack()
            ingested += 1
            print(f"  Record {i}/3 ingested + ACK received")
        except Exception as e:
            print(f"  Record {i}/3 FAILED: {e}")
            import traceback
            traceback.print_exc()

    # ------------------------------------------------------------------
    # Step 5: Close stream
    # ------------------------------------------------------------------
    print()
    print("Step 5: Close stream")
    print("-" * 60)
    try:
        stream.close()
        print("  OK - Stream closed")
    except Exception as e:
        print(f"  FAIL - {e}")

    # ------------------------------------------------------------------
    # Step 6: Verify data via SQL Statements API
    # ------------------------------------------------------------------
    print()
    print("Step 6: Verify data in Delta table")
    print("-" * 60)
    print("  Waiting 5s for data to settle...")
    time.sleep(5)

    query = (
        f"SELECT uc_file_path, sequence_number, parsed_doc "
        f"FROM {TABLE_NAME} "
        f"WHERE uc_file_path LIKE '%{TEST_MARKER}%' "
        f"ORDER BY sequence_number"
    )

    try:
        # Get warehouse ID
        wh_cmd = [
            "databricks", "warehouses", "list",
            "--profile", DATABRICKS_PROFILE, "-o", "json",
        ]
        wh_result = subprocess.run(wh_cmd, capture_output=True, text=True, timeout=30)
        warehouse_id = ""
        if wh_result.returncode == 0:
            warehouses = json.loads(wh_result.stdout)
            if isinstance(warehouses, list) and warehouses:
                warehouse_id = warehouses[0].get("id", "")

        if not warehouse_id:
            print("  WARN - Could not find SQL warehouse. Skipping verification.")
            print(f"  Run manually: SELECT * FROM {TABLE_NAME} WHERE uc_file_path LIKE '%{TEST_MARKER}%'")
        else:
            payload = json.dumps({
                "statement": query,
                "wait_timeout": "50s",
                "warehouse_id": warehouse_id,
            })
            sql_cmd = [
                "databricks", "api", "post",
                "/api/2.0/sql/statements",
                "--json", payload,
                "--profile", DATABRICKS_PROFILE,
            ]
            sql_result = subprocess.run(sql_cmd, capture_output=True, text=True, timeout=120)

            if sql_result.returncode != 0:
                print(f"  WARN - SQL query failed: {sql_result.stderr.strip()}")
            else:
                output = json.loads(sql_result.stdout)
                status = output.get("status", {}).get("state", "")
                if status == "FAILED":
                    msg = output.get("status", {}).get("error", {}).get("message", "unknown")
                    print(f"  SQL error: {msg}")
                else:
                    rows = output.get("result", {}).get("data_array", [])
                    print(f"  Query returned {len(rows)} rows")
                    for row in rows:
                        print(f"    {row}")
    except Exception as e:
        print(f"  WARN - Verification failed: {e}")
        print(f"  Run manually: SELECT * FROM {TABLE_NAME} WHERE uc_file_path LIKE '%{TEST_MARKER}%'")

    # ------------------------------------------------------------------
    # Summary
    # ------------------------------------------------------------------
    print()
    print("=" * 60)
    print("SUMMARY")
    print("=" * 60)
    print(f"Records ingested: {ingested}/3")

    if ingested == 3:
        print("Result: Zerobus write path is WORKING.")
        print()
        print("If RTM pipeline still shows 0 rows, the issue is in:")
        print("  - Spark ForeachWriter serialization")
        print("  - Kinesis event read / PDF parsing upstream")
        print("  - Protobuf schema mismatch in executor vs driver")
    elif ingested > 0:
        print("Result: PARTIAL success. Some records failed.")
    else:
        print("Result: Zerobus write path is BROKEN.")
        print("Check credentials, endpoint, and table config above.")

    print()
    print(f"Verify: SELECT * FROM {TABLE_NAME} WHERE uc_file_path LIKE '%{TEST_MARKER}%'")
    print("=" * 60)

    return ingested == 3


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
