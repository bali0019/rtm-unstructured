# RTM vs Microbatch: Unstructured Data Processing

Databricks Real-Time Mode (RTM) eliminates head-of-line blocking for unstructured data processing. This repo benchmarks RTM against traditional microbatch streaming using `ai_parse_document` on files of varying sizes.

- [The Problem](#the-problem)
- [The Solution](#the-solution)
- [Architecture](#architecture)
- [Benchmark Results](#benchmark-results)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup](#setup)
- [Running the Benchmark](#running-the-benchmark)
- [Running & Productionizing RTM Unstructured Pipeline](#running--productionizing-rtm-unstructured-pipeline)
- [Deployed Jobs](#deployed-jobs)

## The Problem

In microbatch streaming, all files in a batch are processed together. A 2-page document waits for a 200-page document in the same batch to finish before results are committed. This is **head-of-line blocking**.

## The Solution

RTM processes each record independently as it arrives from Kinesis. Small files complete in seconds regardless of how long large files take. Per-file latency is proportional to file size, not batch size.

```
RTM:        S3 → Lambda → Kinesis (EFO) → Spark RTM → ai_parse_document → Zerobus → Delta
Microbatch: UC Volume → binaryFile → Spark foreachBatch → ai_parse_document → Delta
```

## Architecture

![Architecture](docs/images/architecture_diagram.png)

**Data flow:**
1. Files uploaded to S3 bucket (mapped as UC External Volume)
2. S3 event notification triggers Lambda, which publishes event metadata to Kinesis
3. Kinesis stream with EFO consumer delivers records to Databricks RTM
4. RTM executes stages concurrently with streaming shuffle:
   - Parse Kinesis event, map to UC Volume path
   - Read file content, apply AI parsing (`ai_parse_document`)
   - Write to Delta via Zerobus SDK
5. Each file flows independently — no batch boundaries

**Key technical advantages:**
- **No head-of-line blocking** — large files don't delay small files
- **Concurrent stage execution** — file read, AI parsing, and Delta writes run simultaneously
- **Predictable per-file latency** — processing time depends only on file size and complexity
- **Linear scalability** — add Kinesis shards and cluster cores to increase throughput

### When to Use MicroBatch vs RTM

| Use MicroBatch when... | Use RTM when... |
|---|---|
| Sources or sinks aren't RTM-compatible (RTM requires Kinesis EFO or Kafka) | You have an RTM-compatible source and sink |
| Workload is aggregation-heavy or medallion-oriented (batching is natural) | Workload involves per-record processing (file parsing, AI extraction) |
| Processing time is uniform across records (no HOL blocking concern) | Per-record cost/variance is high and you want to avoid head-of-line blocking |
| Latency requirements are modest (batch-level SLA is acceptable) | Latency matters — results needed as each file completes |
| One-time backfill without existing event pipeline (simpler to set up) | Backfill of variable-size unstructured data with existing RTM pipeline (faster due to no HOL blocking) |

**Note on backfill**: RTM was 1.4-2.9x faster in our benchmarks even when processing all available files at once — effectively a backfill scenario. The main reason to prefer microbatch for backfill is infrastructure simplicity: you can read directly from a directory (`binaryFile`/`cloudFiles`) without needing Kinesis/Lambda.

## Benchmark Results

### Test Data

PDFs are generated synthetically by `benchmark/generate_test_pdfs.py` using [ReportLab](https://pypi.org/project/reportlab/). Each PDF contains [lorem ipsum](https://en.wikipedia.org/wiki/Lorem_ipsum) text (standard placeholder text used in publishing to simulate realistic page content) with page headers and section numbering. Large PDFs also include styled data tables on every page to increase content complexity and file size.

| Category | Pages | Content | Typical Size |
|----------|-------|---------|-------------|
| Small | 1–5 (random) | Text paragraphs only | ~10–30 KB |
| Large | 50–200 (random) | Text + data tables per page | ~300 KB–1.2 MB |

Page counts are randomized with a fixed seed (`random.seed(42)`) for reproducibility. Each benchmark config specifies how many small and large files to generate (e.g., "50 small + 1 large"). Both pipelines process the same files — RTM reads them via Kinesis events, Microbatch reads them via `binaryFile` from a UC Volume. All files are parsed with `ai_parse_document`.

### End-to-End Execution Time

| Config | Total Files | RTM (s) | Microbatch (s) | Speedup |
|--------|-------------|---------|----------------|---------|
| 50 small + 1 large | 51 | 286 | 439 | **1.5x** |
| 100 small + 2 large | 102 | 858 | 2,516 | **2.9x** |
| 200 small + 2 large | 202 | 368 | 853 | **2.3x** |
| 300 small + 3 large | 303 | 669 | 933 | **1.4x** |
| 500 small + 3 large | 503 | 665 | 1,089 | **1.6x** |

RTM is **1.4x–2.9x faster** end-to-end across all configurations.

### Head-of-Line Blocking Evidence

RTM per-file latency (seconds from first file in batch to each file's completion):

| Config (RTM) | Small Files | Avg Latency | Min | Max | Large Files | Avg Latency |
|--------------|-------------|-------------|-----|-----|-------------|-------------|
| 51 files | 50 | 44.7s | 0s | 157s | 1 | 156.0s |
| 102 files | 100 | 189.0s | 0s | 673s | 2 | 559.0s |
| 202 files | 201 | 70.3s | 0s | 161s | 1 | 156.0s |
| 303 files | 301 | 211.8s | 0s | 506s | 2 | 207.0s |
| 503 files | 500 | 249.2s | 0s | 415s | 3 | 210.3s |

**Key insight**: In RTM, small files start completing at **0 seconds** — each parsed result is written to Delta immediately via Zerobus, independent of other files still in-flight. In Microbatch, no result is committed to Delta until `foreachBatch` returns — even a 2-page PDF parsed in seconds waits for the slowest file in the batch.

### File Arrival Timelines

RTM (blue) delivers files continuously as each one finishes parsing. Microbatch (red) delivers all files at once after the entire batch completes — head-of-line blocking visualized.

**51 files** (50 small + 1 large)
![Timeline - 51 files](docs/images/timeline_run_20260213_141440_51files.png)

**102 files** (100 small + 2 large)
![Timeline - 102 files](docs/images/timeline_run_20260213_142909_102files.png)

**202 files** (200 small + 2 large)
![Timeline - 202 files](docs/images/timeline_run_20260213_151417_202files.png)

**303 files** (300 small + 3 large)
![Timeline - 303 files](docs/images/timeline_run_20260213_153608_303files.png)

**503 files** (500 small + 3 large)
![Timeline - 503 files](docs/images/timeline_run_20260213_155913_503files.png)

### Processing Latency vs File Size

Per-file processing latency (seconds from batch start) plotted against file size. RTM (blue) shows latency proportional to file size. Microbatch (red) shows all files at the full batch execution time.

**51 files** (50 small + 1 large)
![Scatter - 51 files](docs/images/scatter_run_20260213_141440_51files.png)

**102 files** (100 small + 2 large)
![Scatter - 102 files](docs/images/scatter_run_20260213_142909_102files.png)

**202 files** (200 small + 2 large)
![Scatter - 202 files](docs/images/scatter_run_20260213_151417_202files.png)

**303 files** (300 small + 3 large)
![Scatter - 303 files](docs/images/scatter_run_20260213_153608_303files.png)

**503 files** (500 small + 3 large)
![Scatter - 503 files](docs/images/scatter_run_20260213_155913_503files.png)

## Project Structure

```
rtm-unstructured/
├── databricks.yml              # DAB bundle config
├── resources/                  # Job definitions (4 jobs)
│   ├── rtm_streaming_job.yml
│   ├── microbatch_streaming_job.yml
│   ├── benchmark_driver_job.yml
│   └── benchmark_job.yml
├── src/
│   ├── notebooks/
│   │   ├── rtm_streaming.py        # RTM pipeline: Kinesis → ai_parse_document → Zerobus → Delta
│   │   ├── microbatch_streaming.py  # Microbatch pipeline: binaryFile → ai_parse_document → Delta
│   │   ├── benchmark_driver.py      # Orchestrates benchmark configs, triggers both pipelines
│   │   └── benchmark_results.py     # Analysis + visualizations (charts, verdict)
│   └── proto/
│       └── parsed_pdfs.proto        # Protobuf schema for Zerobus ingestion
├── setup/
│   ├── setup_all.sh            # One-command infrastructure setup
│   ├── aws_setup.py            # Creates S3, Lambda, Kinesis, IAM
│   └── uc_setup.py             # Creates UC schema, volume, service principal, secrets
├── benchmark/
│   ├── generate_test_pdfs.py   # Generates small + large test PDFs
│   ├── run_benchmark.py        # Local benchmark orchestration (alternative to driver notebook)
│   └── smoke_test.py           # Infrastructure validation
└── .env.example                # Configuration template
```

## Prerequisites

- Databricks workspace on **AWS**
- AWS account with permissions for Kinesis, S3, Lambda, IAM
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html) configured
- [uv](https://github.com/astral-sh/uv) package manager
- Zerobus SDK access (for RTM pipeline's Delta ingestion)

## Setup

```bash
# 1. Configure credentials
cp .env.example .env
# Edit .env with your AWS keys, Databricks workspace URL, catalog/schema names

# 2. Create infrastructure (AWS + Databricks UC resources)
uv venv && source .venv/bin/activate && uv pip install -e ".[dev]"
bash setup/setup_all.sh

# 3. Deploy jobs to Databricks
databricks bundle deploy --target dev
```

`setup_all.sh` creates: S3 bucket, Lambda function (S3→Kinesis event bridge), Kinesis stream with EFO consumer, IAM user, UC schema, managed volume, service principal, and secrets scope.

### Setup Scripts

All scripts read defaults from `.env` — flags override those defaults.

**`setup/setup_all.sh`** — No parameters. Reads `.env`, runs `aws_setup.py` then `uc_setup.py` in sequence.

**`setup/aws_setup.py`** — Creates AWS resources (Kinesis, S3, Lambda, IAM).

| Flag | Description |
|------|-------------|
| `--stream-name` | Kinesis stream name |
| `--shard-count` | Number of shards |
| `--region` | AWS region |
| `--efo-consumer` | EFO consumer name (required for RTM) |
| `--s3-bucket` | S3 bucket name for Lambda trigger |
| `--create-lambda` / `--no-create-lambda` | Create Lambda function for S3→Kinesis |
| `--create-user` / `--no-create-user` | Create IAM user with access keys |
| `--cleanup` | Delete resources instead of creating |
| `--delete-stream` | Also delete Kinesis stream during cleanup |
| `--delete-s3-bucket` | Also delete S3 bucket during cleanup |

**`setup/uc_setup.py`** — Creates Databricks UC resources (schema, volume, service principal, secrets).

| Flag | Description |
|------|-------------|
| `--profile` | Databricks CLI profile |
| `--catalog` / `--schema` | UC catalog and schema |
| `--volume-name` | Volume name |
| `--sp-display-name` | Service principal display name |
| `--secrets-scope` | Secrets scope name |
| `--rtm-table-name` | Delta table name for Zerobus grants |
| `--cleanup` / `--delete-sp` | Delete resources / also delete service principal |

**`benchmark/run_benchmark.py`** — Generates PDFs, triggers both pipeline jobs, collects results.

| Flag | Description |
|------|-------------|
| `--num-small N` | Number of small PDFs (default: 20) |
| `--num-large N` | Number of large PDFs (default: 5) |
| `--skip-generate` | Use existing PDFs instead of generating |
| `--clean` | Drop tables, clear checkpoints, remove local PDFs before run |
| `--output-dir` | Directory for test PDFs |
| `--results-file` | Path to write results JSON |

**`benchmark/smoke_test.py`** — No flags. Reads `.env` and validates all infrastructure (AWS + Databricks) is reachable and correctly configured.

## Running the Benchmark

There are two ways to run the benchmark:

### Option 1: Databricks Notebooks (Serverless)

Runs entirely on Databricks serverless compute. Requires infrastructure setup (`setup/setup_all.sh`) and job deployment (`databricks bundle deploy`).

```bash
# Run full benchmark (5 configs: 51 to 503 files each)
databricks bundle run benchmark_driver --target dev \
  --notebook-params '{"mode": "full"}'

# Run smoke test first (1 config, 7 files)
databricks bundle run benchmark_driver --target dev \
  --notebook-params '{"mode": "smoke"}'

# View results (charts + verdict)
databricks bundle run benchmark_analysis --target dev
```

The driver notebook (`src/notebooks/benchmark_driver.py`) generates test PDFs, uploads to S3/Volume, triggers both pipeline jobs in parallel, and records timing to `benchmark_results_v2` table. The analysis notebook produces scatter plots, cumulative arrival timelines, box plots, and a per-batch verdict.

### Option 2: Local CLI

Runs from your laptop. Handles infrastructure setup, PDF generation, job triggering, and result collection.

```bash
# 1. Set up infrastructure (AWS + UC resources)
cp .env.example .env  # Edit with your credentials
uv venv && source .venv/bin/activate && uv pip install -e ".[dev]"
bash setup/setup_all.sh

# 2. Run the benchmark
python benchmark/run_benchmark.py --mode full

# 3. Smoke test first (recommended)
python benchmark/run_benchmark.py --mode smoke
```

`run_benchmark.py` orchestrates the full workflow: generates test PDFs, uploads to S3 and UC Volume, triggers both jobs via Databricks CLI, polls for completion, and saves results to `benchmark/results_*.json`. Requires `.env` configured with AWS credentials and Databricks CLI profile.

## Running & Productionizing RTM Unstructured Pipeline

### Running the Pipeline

To run the RTM streaming pipeline independently (not as part of the benchmark):

```bash
databricks bundle run rtm_streaming_benchmark --target dev
```

This runs `rtm_streaming.py`:
1. Reads events from Kinesis (EFO mode) — each event contains an S3 object key
2. Maps the S3 key to a UC Volume file path
3. Reads the file binary content
4. Parses with `ai_parse_document`
5. Writes each result to Delta via Zerobus (per-record, no batching)

The job uses `trigger(availableNow=True)` — processes all available Kinesis records and stops. To run continuously, change to `trigger(realTime="5 minutes")`.

**Notebook parameters** (configured via `databricks.yml` variables):

| Parameter | Description |
|-----------|-------------|
| `catalog` / `schema` | UC catalog and schema for target table |
| `stream_name` | Kinesis stream name |
| `consumer_name` | EFO consumer name |
| `source_volume_path` | UC Volume path where source files are stored |
| `secrets_scope` | Databricks secrets scope (AWS keys + SP credentials) |
| `zerobus_server_endpoint` | Zerobus ingestion endpoint |

### Infrastructure Requirements

**AWS resources:**
- **Kinesis Data Stream** with Enhanced Fan-Out (EFO) consumer — required for RTM
- **Lambda function** triggered by S3 event notifications — publishes event metadata (bucket, key, timestamp) to Kinesis
- **S3 bucket** with event notifications configured to trigger Lambda
- **IAM user** with Kinesis permissions — `aws_setup.py` creates this user with an inline policy granting: standard Kinesis operations (`PutRecord`, `GetRecords`, `DescribeStream`, etc.) scoped to the stream ARN, plus EFO-specific actions (`SubscribeToShard`, `RegisterStreamConsumer`, `ListStreamConsumers`) scoped to the consumer ARN. `SubscribeToShard` is the critical one — without it, Databricks cannot establish an EFO subscription and RTM will fail to start. The user's access key and secret key are stored in the Databricks secrets scope (see below)

**Databricks resources:**
- **UC External Volume** pointing to the S3 bucket — allows RTM to read files via `/Volumes/` paths
- **Secrets scope** storing AWS access key and secret key from the IAM user above, plus Zerobus service principal credentials (client ID, client secret)
- **Databricks Runtime 17.1+** — required for `ai_parse_document`
- **Zerobus service principal** — OAuth 2.0 credentials for gRPC Delta ingestion

All resources are created automatically by `setup/setup_all.sh`.

### Task Slot Sizing

RTM requires enough task slots to run all pipeline stages concurrently. If slots are insufficient, RTM falls back to sequential execution.

**Pipeline stages for this workload:**

| Stage | Tasks | Per... |
|-------|-------|--------|
| Kinesis Read | 1 | per shard |
| DataFrame Transformations | 1–2 | per data partition |
| Zerobus Write (ForeachWriter) | 1 | per partition |
| **Total** | **3–4** | **per shard** |

**Sizing guidance:**
- **Minimum**: `slots >= total tasks across all stages` (e.g., 4 for 1-shard setup)
- **Recommended**: 2x minimum (~50% utilization target per RTM best practices)
- **Scaling**: each additional Kinesis shard adds ~3 task slots needed

**Impact of insufficient slots**: RTM falls back to sequential execution — effectively microbatch behavior with extra overhead.

### Cluster Configuration

Spark settings for RTM (configured in `resources/rtm_streaming_job.yml`):

```yaml
spark_conf:
  spark.databricks.streaming.realTimeMode.enabled: "true"      # Required
  spark.sql.execution.arrow.maxRecordsPerBatch: "1"            # Optional
  spark.sql.execution.sortBeforeRepartition: "false"           # Optional
```

- `realTimeMode.enabled` — **required**, enables RTM execution mode
- `arrow.maxRecordsPerBatch: "1"` — optimizes Python UDF latency by processing one record at a time (optional, but recommended for per-record workloads like document parsing)
- `sortBeforeRepartition: "false"` — avoids unnecessary sorting if using `.repartition()` (optional, only needed if repartitioning)

### Checkpoint & Recovery

```python
.trigger(realTime="5 minutes")
```

Despite the name, `realTime="5 minutes"` does **not** introduce a 5-minute delay. RTM processes events continuously with sub-second latency. The `"5 minutes"` parameter controls how often Spark saves checkpoint progress to durable storage for fault tolerance.

- **Shorter interval** (e.g., 1 min): more frequent checkpoints, higher overhead, faster recovery on failure
- **Longer interval** (e.g., 10 min): less overhead, but more reprocessing needed if the stream fails
- **Choose based on RTO**: how much reprocessing is acceptable? If the job restarts, it replays from the last checkpoint — so a 5-minute interval means up to 5 minutes of reprocessing on failure

On restart, the stream **always** resumes from the last checkpoint — `initialPosition` only applies on the very first run with no existing checkpoint.

### Scaling for Production

**Cluster best practices (from Databricks RTM docs):**
- Use **Dedicated (Single User)** compute mode — RTM is not supported on Shared clusters
- **Disable Photon** — RTM does not benefit from Photon
- **Disable autoscaling** — RTM task scheduling requires a stable slot count; autoscaling causes disruptions
- **Disable spot instances** — spot preemption causes stream restarts and checkpoint replays
- Run **one RTM job per cluster** — multiple streaming queries compete for task slots
- Target **~50% utilization** — RTM tasks can idle while waiting for data, so right-size to avoid paying for consistently idle cores

**Horizontal scaling:**
- Add **Kinesis shards** to increase ingestion parallelism (each shard provides 1 MB/s write, 2 MB/s EFO read)
- Add **cluster cores** to match — each shard needs ~3-4 task slots
- Our benchmark processed 503 files on a single i3.xlarge (4 cores) — production workloads should scale nodes proportionally

**Vertical scaling:**
- Use larger instance types for heavier AI parsing workloads (e.g., `ai_parse_document` on complex multi-page documents)
**Rule of thumb:** `cluster_cores >= kinesis_shards * 4` to ensure enough task slots for all concurrent stages.

### Monitoring

Production checklist:
- **Kinesis `IteratorAgeMilliseconds`** — if growing, add shards or cluster cores
- **Spark Streaming metrics** — `inputRowsPerSecond` vs `processedRowsPerSecond`; processed should keep up with input
- **Checkpoint failures** — alert on stream restarts or checkpoint write errors
- **`ai_parse_document` latency** — track p50/p99 to detect outlier documents
- **Zerobus ingestion errors** — monitor gRPC failures and OAuth token refresh issues

## Deployed Jobs

| Job | Notebook | Compute | Purpose |
|-----|----------|---------|---------|
| `benchmark-driver` | `benchmark_driver.py` | Serverless | Orchestrates benchmark: generates PDFs, triggers pipelines, records timing |
| `rtm-streaming-benchmark` | `rtm_streaming.py` | i3.xlarge (single node) | RTM pipeline: Kinesis EFO → ai_parse_document → Zerobus → Delta |
| `microbatch-streaming-benchmark` | `microbatch_streaming.py` | i3.xlarge (single node) | Microbatch pipeline: binaryFile → ai_parse_document → foreachBatch → Delta |
| `benchmark-analysis` | `benchmark_results.py` | Serverless | Analysis: per-batch latency charts, HOL evidence, verdict |
