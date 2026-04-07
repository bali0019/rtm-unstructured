# Future Improvements

Deferred items from the RTM-Unstructured code review. Each includes context on why it matters and when to revisit.

| # | Area | Summary | Priority |
|---|------|---------|----------|
| 1 | Benchmark | Single run per config lacks statistical significance | High |
| 2 | Benchmark | No warm-up run before benchmark | Medium |
| 3 | Streaming | `repartition(8)` with 1 Kinesis shard | Medium |
| 4 | Pipeline | No deduplication in RTM pipeline | Medium |
| 5 | Infrastructure | Lambda function not idempotent | Medium |
| 6 | Security | IAM wildcard consumer ARN | Low |

---

## 1. Benchmark: Single Run Per Config (High)

**Problem**: Each benchmark configuration runs exactly once. A single run is subject to JVM warmup, GC pauses, cluster noise, and network jitter — results aren't statistically reliable.

**Fix**: Add `--runs-per-config N` flag to the benchmark driver. Run each config N times (default 3), compute mean, stddev, and p95 across runs. Discard outliers using IQR or similar. Store per-run results alongside aggregated stats in the `benchmark_results` table.

**When to revisit**: Before drawing any performance conclusions or publishing benchmark results.

---

## 2. Benchmark: No Warm-Up Run (Medium)

**Problem**: The first benchmark config absorbs JVM class loading, Kinesis EFO subscription setup, and Spark task scheduling overhead. This inflates its latency numbers relative to subsequent configs.

**Fix**: Add a 2-file warm-up config that runs before the real configs. Discard its results. This isolates cold-start costs from actual benchmark measurements.

**When to revisit**: When implementing #1 (multi-run support). The warm-up run could be built into the same framework.

---

## 3. `repartition(8)` with 1 Kinesis Shard (Medium)

**Problem**: `repartition(8)` in `rtm_streaming.py` forces a shuffle on a single-shard stream. Currently intentional — it parallelizes the CPU-bound `ai_parse_document` calls across 8 tasks so one large PDF doesn't block others.

**Why it's OK now**: With 1 shard, the shuffle cost is small relative to PDF parsing time. The parallelism gain outweighs the shuffle overhead.

**Fix (when scaling)**: When moving to multi-shard streams, match `repartition()` to shard count or remove it entirely — EFO already provides per-shard parallelism. Profile to confirm whether the extra shuffle is still beneficial.

**When to revisit**: When scaling beyond 1 Kinesis shard.

---

## 4. No Deduplication in RTM Pipeline (Medium)

**Problem**: The RTM pipeline does not deduplicate records. If Spark retries a micro-batch (e.g., after a transient Zerobus failure), the same records are re-ingested into the Delta table. Kinesis itself can also deliver duplicates in rare cases (at-least-once delivery).

**Fix**: Use `sequence_number + partition_key` as a composite dedup key. Options:
- **Write path**: Use `MERGE INTO ... WHEN NOT MATCHED` instead of `INSERT` when writing to Delta.
- **Read path**: Add a dedup operator in the streaming query using `dropDuplicatesWithinWatermark()`.
- **Downstream**: Accept duplicates in the raw table and dedup in a downstream view/materialized table.

**When to revisit**: After confirming the retry fix (implemented in this PR) actually causes micro-batch retries in practice. Also relevant if moving to production workloads where exactness matters.

---

## 5. Lambda Function Not Idempotent (Medium)

**Problem**: The S3-to-Kinesis Lambda publishes one Kinesis record per S3 event notification. S3 event notifications are at-least-once — the same upload can trigger multiple notifications. This means duplicate records can enter the Kinesis stream before Databricks even sees them.

**Fix**: Either:
- Add ETag-based idempotency in the Lambda (check if this S3 object+ETag was already published, skip if so). Requires a small DynamoDB table or similar state store.
- Accept duplicates at the Lambda level and handle dedup downstream (#4).

**When to revisit**: Together with #4. If downstream dedup is implemented, Lambda idempotency becomes less critical.

---

## 6. IAM Wildcard Consumer ARN (Low)

**Problem**: The IAM policy for `SubscribeToShard` uses `arn:aws:kinesis:REGION:ACCOUNT:stream/STREAM_NAME/consumer/*`. This grants access to all EFO consumers on the stream, not just the one we registered.

**Fix**: After registering the EFO consumer and obtaining its ARN, scope the policy to the specific consumer: `arn:aws:kinesis:REGION:ACCOUNT:stream/STREAM_NAME/consumer/CONSUMER_NAME/*`.

**Why it's low priority**: In practice, the IAM user only has access to the specific stream, and consumer names are not secret. The blast radius is limited to consumers on that one stream.

**When to revisit**: Before moving to production or multi-tenant environments.
