# delta-rs (deltalake) Issues on Databricks Unity Catalog

Issues discovered during Phase 1 validation of delta-rs as an alternative write path to Zerobus.

**Environment**: DBR 17.3, deltalake 1.4.2, pyarrow 19.0.1, fevm-stable-classic workspace

---

## Issue 1: `uc://` URI Hangs Indefinitely

**Symptom**: `DeltaTable("uc://catalog.schema.table")` hangs forever with no error output. Tested twice with 5+ minute waits each time.

**Environment variables set**:
```python
os.environ["DATABRICKS_WORKSPACE_URL"] = workspace_url  # from notebook context
os.environ["DATABRICKS_ACCESS_TOKEN"] = token            # from notebook context
```

**Root cause**: Unknown. Possibly a networking/DNS issue on the fevm workspace, or the Rust-side UC client implementation doesn't work with this workspace configuration.

**Workaround**: Use the UC REST APIs directly instead of relying on delta-rs UC integration:
1. `GET /api/2.1/unity-catalog/tables/{full_name}` to get `table_id` and `storage_location`
2. `POST /api/2.1/unity-catalog/temporary-table-credentials` with `table_id` to get STS creds
3. Pass creds as `storage_options` to `write_deltalake()`

---

## Issue 2: `DeltaTable.from_data_catalog()` Removed in v1.4.2

**Symptom**: `from deltalake.data_catalog import DataCatalog` raises `ModuleNotFoundError`.

**Details**: The `DataCatalog` enum and `DeltaTable.from_data_catalog()` class method were removed from the deltalake Python API sometime between v1.2.0 and v1.4.2. Documentation and examples still reference this API but it no longer exists.

**Workaround**: Use `uc://` URI format (which itself has Issue 1), or use the REST API approach from Issue 1's workaround.

---

## Issue 3: RowTracking / DomainMetadata Table Features Unsupported

**Symptom**: `write_deltalake()` fails with:
```
CommitFailedError: Unsupported table features required: [RowTracking, DomainMetadata]
```

**Root cause**: Unity Catalog managed tables on this workspace default to `minWriterVersion = 7`, which enables RowTracking and DomainMetadata table features. delta-rs 1.4.2 has not implemented write support for these features. The check occurs during the commit phase -- data is written to S3 but the Delta transaction log commit fails.

**Attempted workaround**: Create tables with `TBLPROPERTIES ('delta.minWriterVersion' = '2')`. **Does NOT work** -- the workspace enforces a minimum protocol version and overrides the TBLPROPERTIES setting. Tables are always created with `minWriterVersion = 7` regardless.

**Actual workaround**: Write to an external S3 path where delta-rs controls the protocol version. delta-rs creates the Delta log with `reader=1, writer=2` (no RowTracking/DomainMetadata). The table can be registered in UC as an external table if needed, or queried directly via delta-rs.

---

## Issue 4: No IMDS (Instance Metadata) on Databricks Clusters

**Symptom**: `write_deltalake()` without explicit credentials fails with:
```
OSError: Kernel error -> Operation not supported
         the credential provider was not enabled
         no providers in chain provided credentials
```

Accompanied by warnings about IMDS connection refused (169.254.169.254:80).

**Root cause**: Databricks clusters (at least with USER_ISOLATION security mode) do not expose the EC2 Instance Metadata Service. delta-rs's default AWS credential chain (env vars -> config files -> IMDS) finds nothing.

**Workaround**: Always provide explicit credentials via `storage_options`:
```python
storage_options = {
    "aws_access_key_id": access_key_id,
    "aws_secret_access_key": secret_access_key,
    "aws_region": "us-east-1",
    "aws_token": "",  # IMPORTANT: set empty to prevent stale token pickup (Issue 5)
}
write_deltalake(table_path, data, mode="append", storage_options=storage_options)
```

---

## Issue 5: Stale Session Token Picked Up from Container

**Symptom**: `write_deltalake()` with explicit IAM user credentials (long-term access key + secret) fails with:
```
OSError: Kernel error -> Generic S3 error
         Error performing GET ... - Server returned non-2xx status code
         400 Bad Request
         <Error><Code>InvalidToken</Code><Message>The provided token is malformed or otherwise invalid.</Message>
```

The error shows an STS session token being sent despite only providing access key + secret in `storage_options`.

**Root cause**: The Databricks container environment has a stale/internal session token that the Rust AWS SDK picks up through some credential provider, even when explicit credentials are provided in `storage_options`. There are no `AWS_*` environment variables set and no `~/.aws/` config files.

**Workaround**: Set `aws_token` to an empty string in `storage_options` to explicitly override any inherited session token:
```python
storage_options = {
    "aws_access_key_id": access_key_id,
    "aws_secret_access_key": secret_access_key,
    "aws_region": "us-east-1",
    "aws_token": "",  # Blocks stale session token pickup
}
```

**Note**: Use lowercase keys (`aws_access_key_id`, not `AWS_ACCESS_KEY_ID`) for consistency with the object_store crate.

---

## Phase 1 Validation Summary

### What works:
- `write_deltalake()` to external S3 bucket with IAM creds + `aws_token=""` -- **PASSED**
- `DeltaTable().to_pyarrow_table()` read-back -- **PASSED**
- Multiple appends (concurrent-safe) -- **PASSED**
- Protocol created by delta-rs: `reader=1, writer=2` (no RowTracking)
- deltalake 1.4.2 + pyarrow 19.0.1 on DBR 17.3 -- compatible

### What does NOT work:
- `uc://` URI -- hangs indefinitely
- `DeltaTable.from_data_catalog()` -- API removed
- Writing to UC managed table path -- RowTracking unsupported (workspace enforces minWriterVersion=7)
- UC Temporary Table Credentials -- work for auth, but managed table protocol blocks writes

### Chosen approach for benchmark:
Write to external S3 bucket (`rtm-benchmark-pdfs-332745`) using IAM user credentials from Databricks secrets. delta-rs creates the Delta log with its own protocol (v2 writer). Data is queryable via delta-rs read or by registering as an external table in UC.

### Why we shelved this approach:
delta-rs cannot write to UC managed tables (workspace enforces RowTracking). Writing to external S3 works but is fragile -- any accidental Spark write to a UC external table permanently upgrades the protocol to v7, breaking delta-rs. Not worth the risk for a benchmark.

---

## When to Revisit

This approach becomes viable once delta-rs adds write support for RowTracking and DomainMetadata table features (minWriterVersion=7).

### GitHub Issues to Track
- https://github.com/delta-io/delta-rs/issues/1535 -- "Cannot write to Deltlake: min_writer_version is 7"
- https://github.com/delta-io/delta-rs/issues/1568 -- "Path to reader version 3, writer version 7 transaction log protocol support"

### Re-test Checklist
When delta-rs releases a version claiming v7 writer support:

1. Install the new version: `pip install deltalake>=X.Y.Z`
2. Run the test notebook: `src/notebooks/test_delta_rs_uc_write.py`
   - It creates a UC managed table, gets the S3 path, and tries `write_deltalake()`
   - If it passes Step 3 (no `CommitFailedError`), delta-rs can now write to UC managed tables
3. Also retest `uc://` URI: `DeltaTable("uc://catalog.schema.table")` -- may be fixed in newer versions
4. If both work, the full benchmark can use UC managed tables directly (simplest path)

### Test Environment
- **Cluster**: Any DBR 17.x+ single-node cluster on fevm workspace
- **Table**: `jas_bali.rtm_benchmark.delta_rs_test`
- **S3 bucket**: `rtm-benchmark-pdfs-332745`
- **Secrets scope**: `rtm-benchmark-scope` (keys: `aws_access_key`, `aws_secret_key`)
