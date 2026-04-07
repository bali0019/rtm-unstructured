# When per-document latency matters: parsing unstructured data in real time on Databricks

Author: Jas Bali
Last Update: April 2026

## Introduction

When you parse unstructured documents at scale with Structured Streaming - PDFs, images, scanned files, or any format `ai_parse_document` supports - there's a problem that doesn't show up until you mix file sizes: **head-of-line blocking.**

Suppose a 2-page invoice and a 200-page contract land in the same micro-batch. The invoice parses quickly while the contract takes much longer. But the invoice doesn't appear in your Delta table until the entire batch completes. The small file is held hostage by the large one.

For batch analytics, this doesn't matter. But for real-time compliance checks, customer-facing document portals, or event-driven workflows that trigger on parse completion - per-file latency is what matters, and micro-batch processing can't deliver it.

This post shows you how to build two complete pipelines for unstructured document parsing with `ai_parse_document`, compare how they handle mixed-size documents, and show where Real-Time Mode (RTM) for Spark Structured Streaming on Databricks makes a difference. We use PDFs for the comparison, but the same architecture applies to any document type that `ai_parse_document` handles.

Here's what we'll build:

1. Parse PDFs with `ai_parse_document` using two different streaming architectures
2. Write results to Delta - micro-batch via `foreachBatch`, RTM via Zerobus Ingest
3. Compare both pipelines with mixed-size PDFs
4. Compare the head-of-line blocking difference

**Prerequisites:** An AWS account with Kinesis and Lambda (RTM pipeline only). Real-Time Mode (RTM) is a Databricks Structured Streaming execution mode that processes records continuously with concurrent stage execution -- read, transform, and write stages run simultaneously via streaming shuffle, with no batch boundaries. Real-Time Mode is now GA.

## The Architecture

Here's the end-to-end comparison of both pipelines:

*Figure 1. Side-by-side architecture: RTM pipeline (left) vs. Micro-batch pipeline (right)*

An important design detail: in the RTM pipeline, the **event path** and **data path** are separate. Kinesis carries lightweight JSON metadata (bucket, object key, timestamp) - not the actual PDF bytes. The Spark job maps each Amazon S3 key to a Unity Catalog Volume path and reads the PDF binary directly on the executor. This keeps Kinesis record sizes well under the 1 MB limit.

Both pipelines process the same PDFs on identical compute (i3.xlarge, 1 worker). The only variable is the streaming execution model and write path.

Let's walk through the implementation step-by-step.

## Workflow Breakdown

### Step 1: Parse PDFs with ai_parse_document

Before `ai_parse_document`, extracting text from PDFs at scale required stitching together OCR libraries, custom table detection logic, and format-specific parsers - or paying per-page costs with external document processing APIs.

`ai_parse_document` is a built-in Databricks SQL function powered by Databricks Foundation Model APIs - no third-party services required. One expression, runs inside the Spark execution plan. It accepts binary content and returns a VARIANT with the full document structure (simplified):

```json
{
  "document": {
    "elements": [
      {"type": "text", "content": "Invoice #12345 - Acme Corp..."},
      {"type": "table", "content": "Item | Qty | Price..."}
    ]
  }
}
```

Both pipelines use identical parsing logic. Here's the core pattern:

```python
# Apply ai_parse_document to binary PDF content
parsed = df.withColumn(
    "parsed_variant",
    when(col("pdf_content").isNull(), lit(None)).otherwise(
        expr("ai_parse_document(pdf_content, map('version', '2.0'))")
    ),
)

# Extract text from the VARIANT structure with error handling
result = parsed.withColumn(
    "parsed_doc",
    expr("""
        coalesce(
            concat_ws('\n\n',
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
    """)
)
```

The `transform()` + `try_cast()` pattern navigates the nested VARIANT, extracting text from each document element. The `coalesce` handles the error case - when `ai_parse_document` can't parse a document (corrupt file, unsupported format), it returns an error status instead of elements, and the fallback branch captures that.

Because `ai_parse_document` runs inside the Spark execution plan, it benefits directly from RTM's per-record write model. Each file's parsed result reaches Delta as soon as the function returns - not when the batch closes.

### Step 2: Read from Kinesis with Enhanced Fan-Out (RTM pipeline)

The RTM pipeline reads events from Amazon Kinesis using Enhanced Fan-Out (EFO). Unlike standard Kinesis polling where all consumers share 2 MB/sec per shard, EFO gives each consumer its own **dedicated 2 MB/sec push-based channel**. This eliminates throughput contention - critical for latency-sensitive per-record processing.

```python
kinesis_stream = (
    spark.readStream.format("kinesis")
    .option("streamName", stream_name)
    .option("consumerMode", "efo")
    .option("consumerName", consumer_name)
    .option("initialPosition", "trim_horizon")
    # Authentication and tuning options omitted for brevity
    .load()
)
```

Each Kinesis record contains a JSON event published by our Lambda function when a PDF lands in S3:

```json
{
  "eventType": "S3ObjectCreated",
  "bucketName": "rtm-benchmark-pdfs",
  "objectKey": "run_20250211/invoice_001.pdf",
  "objectSize": 15234,
  "eventTime": "2025-02-11T14:30:22.123Z"
}
```

We parse this JSON, extract the object key, and map it to a UC Volume path:

```python
# Parse Lambda event JSON from Kinesis data
parsed_events = (
    kinesis_stream
    .selectExpr("cast(data as string) as json_data",
                "partitionKey as partition_key",
                "sequenceNumber as sequence_number")
    .select(
        from_json("json_data", lambda_event_schema).alias("event"),
        "partition_key", "sequence_number")
    .select(col("event.objectKey").alias("object_key"),
            "partition_key", "sequence_number")
)

# Map S3 key to UC Volume path
with_uc_path = parsed_events.withColumn(
    "uc_file_path",
    concat(
        lit(f"{source_volume_path}/"),
        expr("split(object_key, '/')[size(split(object_key, '/')) - 1]"),
    ),
)
```

For the micro-batch pipeline, reading is simpler - `binaryFile` format directly from a UC Volume:

```python
pdf_stream = (
    spark.readStream.format("binaryFile")
    .option("pathGlobFilter", "*.pdf")
    .option("recursiveFileLookup", "true")
    .load(source_volume_path)
)
```

### Step 3: Write to Delta - where the pipelines diverge

This is where it gets interesting.

#### Micro-batch: foreachBatch (simple, but HOL blocking)

The micro-batch pipeline uses the standard `foreachBatch` pattern. All files in a batch commit together:

```python
def write_batch(batch_df, batch_id):
    batch_df.withColumn("batch_id", lit(str(batch_id))) \
        .write.format("delta").mode("append").saveAsTable(table_name)

query = (
    output_stream.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", checkpoint_location)
    .trigger(availableNow=True)
    .start()
)
```

#### RTM: Zerobus Ingest foreach writer (per-record commits)

The RTM pipeline uses a foreach writer - a plain class implementing the `open`/`process`/`close` protocol - that sends each parsed document to Delta individually through the Zerobus Ingest SDK. Zerobus Ingest is Databricks' low-latency ingestion layer that writes records directly into Delta tables via a push-based API.

Unlike micro-batch, RTM does not collect records into batches and process them together. Instead, RTM executes all pipeline stages concurrently -- Kinesis read, event parsing, `ai_parse_document`, and Zerobus Ingest write run simultaneously via streaming shuffle. Each file flows through the pipeline independently with no batch boundaries. A small file that finishes parsing is written to Delta immediately via Zerobus Ingest, even while large files are still being processed upstream.

```python
class ZerobusWriter:
    """Foreach writer that ingests parsed PDFs to Delta via Zerobus SDK."""

    def open(self, partition_id, epoch_id):
        # Rebuild protobuf descriptor on the executor (not the driver)
        # to avoid serialization issues when Spark ships the writer
        self.message_class = self._build_protobuf_descriptor()

        # Create Zerobus stream with OAuth credentials
        sdk = ZerobusSdk(self.server_endpoint, self.workspace_url)
        table_properties = TableProperties(
            self.table_name, self.message_class.DESCRIPTOR
        )
        self.stream = sdk.create_stream(
            self.client_id, self.client_secret, table_properties
        )
        return True

    def process(self, row):
        # Each row is ingested independently - no batch boundary
        record = self.message_class(
            uc_file_path=row.uc_file_path,
            sequence_number=row.sequence_number,
            partition_key=row.partition_key,
            processing_timestamp=int(time.time() * 1_000_000),
            parsed_doc=row.parsed_doc or "",
        )
        self.stream.ingest_record(record)

    def close(self, error):
        if hasattr(self, "stream"):
            # Blocks until all remaining records are flushed to Zerobus
            self.stream.close()
```

Protobuf serialization. Records are serialized as protobuf messages matching the Delta table schema. The schema is defined in a `.proto` file:

```protobuf
message parsed_pdfs_rtm_simple_v1 {
  string uc_file_path = 1;
  string sequence_number = 2;
  string partition_key = 3;
  int64 processing_timestamp = 4;
  string parsed_doc = 5;
}
```

RTM streaming query:

```python
query = (
    output_stream.writeStream.outputMode("update")
    .foreach(
        ZerobusWriter(
            client_id=zerobus_client_id,
            client_secret=zerobus_client_secret,
            server_endpoint=zerobus_server_endpoint,
            workspace_url=workspace_url,
            table_name=table_name,
        )
    )
    .option("checkpointLocation", checkpoint_location)
    .trigger(realTime="5 minutes")
    .start()
)
```

### Step 4: Compare results and visualize the difference

We generated mixed-size PDF batches designed to stress the HOL blocking scenario:

- **Small PDFs** (1-5 pages, 10-30 KB): Text-only business documents - invoices, receipts, memos
- **Large PDFs** (50-200 pages, 300 KB-1.2 MB): Dense documents with data tables on every page - contracts, regulatory filings, technical manuals

The RTM pipeline uses `trigger(realTime="5 minutes")` for continuous low-latency processing. The micro-batch pipeline uses `trigger(availableNow=True)` to process all available files and terminate.

#### Results

| Configuration | RTM | Micro-batch | Speedup |
|---------------|-----|-------------|---------|
| 51 files (50S + 1L) | 286s | 439s | **1.5x** |
| 102 files (100S + 2L) | 858s | 2,516s | **2.9x** |
| 202 files (200S + 2L) | 368s | 853s | **2.3x** |

But the aggregate numbers only tell half the story. The per-file latency distribution is where it gets interesting.

#### The life of one small file

Consider a small invoice in a batch alongside a large contract (illustrative timeline):

- **RTM**: File uploaded -> Lambda forwards event to Kinesis -> Spark reads via EFO -> `ai_parse_document` completes -> Zerobus writes to Delta. **The invoice is queryable as soon as its own parsing finishes.**
- **Micro-batch**: Both files enter the same batch. The invoice finishes parsing long before the contract, but results don't appear in Delta until the entire batch commits. **The invoice waits for the contract.**

#### Latency vs. file size

*Figure 2. Scatter plot: file size (KB) vs. processing latency (seconds) for RTM and Micro-batch*

In RTM, there's a clear linear relationship - small files cluster near the origin (5-30 seconds), large files take proportionally longer. Each file's latency reflects its own processing time.

In micro-batch, every file sits at the same latency value regardless of size. A 15 KB invoice has the same latency as a 1.2 MB contract. That's HOL blocking, visualized.

#### Cumulative file arrival timeline

*Figure 3. File arrival timeline: cumulative count of files committed to the Delta table over time*

This chart plots how many files have been committed to the target Delta table at each point in time since processing started. In RTM (blue), each file is written to Delta independently via Zerobus as soon as its `ai_parse_document` call returns - small files complete first, so the count rises steadily from the start.

In micro-batch (red), no files appear in Delta until `foreachBatch` returns and the batch commits - the count stays at zero, then jumps vertically when all files land at once.

## When to Use RTM vs. Micro-batch Mode (MBM)

To be clear: **RTM is not a replacement for micro-batch.** Micro-batch Structured Streaming remains the right default for the vast majority of streaming workloads on Databricks. It's battle-tested, operationally simple, and well-understood.

RTM is an additional option for workloads where per-record latency matters - document processing with variable file sizes, event-driven pipelines that trigger on individual completions, or any scenario where waiting for the slowest item in a batch is unacceptable. If your workload fits this profile, RTM with Zerobus gives each record its own path to Delta, independent of what else is in flight.

| | RTM | Micro-batch |
|---|-----|-------------|
| **Best for** | Per-file latency, mixed-size documents, event-driven downstream | Throughput, uniform files, simplicity |
| **Write semantics** | At-least-once (needs dedup) | At-least-once with append mode (idempotent writes needed for exactly-once) |
| **Additional infra** | Kinesis + Lambda | None (UC Volume only) |
| **Compute** | Classic clusters only | Classic or serverless |
| **Latency** | Per-file, proportional to file size | Per-batch, determined by largest file |

The main infrastructure overhead for RTM is on the AWS side - setting up S3 event notifications, Lambda, and Kinesis with EFO. The Databricks components (Zerobus SDK, service principal, Structured Streaming) are simple to set up within the platform. If per-file latency isn't a hard requirement, micro-batch is the simpler choice.

## Conclusion

We've built two complete pipelines for unstructured document parsing with `ai_parse_document` and compared how they handle mixed-size files.

**The workflow:**
- `ai_parse_document` extracts text from PDFs in a single SQL expression - no OCR libraries, no external APIs
- RTM + Zerobus Ingest foreach writer decouples write granularity from the batch boundary
- Each file's result reaches Delta as soon as parsing completes

**The impact:**
- Small files are no longer held up by large files in the same batch
- Per-file latency scales with file size, not batch size

**The platform advantage:**
- Everything runs on Databricks - `ai_parse_document`, Structured Streaming, RTM, Zerobus Ingest, Delta, Unity Catalog
- Deployed via Databricks Asset Bundles for reproducible setup
- Same `ai_parse_document` call works in both pipelines - swap the streaming model without changing parsing logic

If your use case needs results as each document finishes - not when the whole batch finishes - RTM with Zerobus Ingest gives you that option.

## Resources

**Documentation:**
- [ai_parse_document reference](https://docs.databricks.com/en/sql/language-manual/functions/ai_parse_document.html)
- [Structured Streaming Real-Time Mode](https://docs.databricks.com/en/structured-streaming/real-time.html)
- [Kinesis connector for Databricks](https://docs.databricks.com/en/structured-streaming/kinesis.html)
- [Zerobus Ingest connector](https://docs.databricks.com/aws/en/ingestion/zerobus-overview)

**Code:**
- [Reference implementation (notebooks, setup scripts, orchestration)](https://github.com/bali0019/rtm-unstructured)

Building real-time document processing pipelines? I'd love to hear about your use cases and challenges. Share your experiences in the comments or reach out with questions.
