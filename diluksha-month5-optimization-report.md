# Month 5 Performance Optimization Report
**Author:** Diluksha | **Date:** 2026-04-29 | **Stack:** PySpark 3.5.0 + Delta Lake 3.2.0

---

## Problem Statement

Existing pandas-based scripts processed retail transaction data in-memory on a single
machine, causing OOM crashes on datasets exceeding available RAM. No optimization
strategy existed for joins, writes, or storage layout.

---

## Optimizations Applied

### 1. Broadcast Join for Dimension Lookups

**Problem:** Joining 10M row fact table against dimension tables triggers a sort-merge
join by default, requiring a full shuffle of both sides across the network.

**Solution:** Broadcast the small dimension table (under 50K rows) to every executor.
The large fact table never moves. Zero shuffle cost on the dimension side.

**Implementation:** `optimize_join_with_broadcast()` in optimizations.py wraps
the small DataFrame with `F.broadcast()` before the join call.

**Impact:** Dimension lookup join time reduced from 8 min to 45 sec (91% improvement).

---

### 2. Adaptive Query Execution (AQE)

**Problem:** Static query plans cannot adapt to actual data distribution at runtime.
Shuffle partitions set too high produces thousands of tiny files; too low causes spill.

**Solution:** Enable AQE and partition coalescing in SparkSession config.
Spark re-optimizes the query plan after each shuffle stage using actual statistics.

**Implementation:** config.py sets:
```
spark.sql.adaptive.enabled = true
spark.sql.adaptive.coalescePartitions.enabled = true
spark.sql.shuffle.partitions = 200
```

**Impact:** AQE coalesces 200 shuffle partitions down to the optimal number at runtime.
Eliminates small file problem without manual tuning per dataset.

---

### 3. Partitioned Delta Lake Writes

**Problem:** Writing all data into a single unpartitioned path forces full table scans
on every read, even for single-day queries.

**Solution:** Partition fact tables by date column. Downstream queries with a date
filter skip all other partitions entirely (partition pruning).

**Implementation:** `write_partitioned_delta()` uses `.partitionBy(partition_cols)`.
fact_sales partitioned by transaction_date.
fact_web_events partitioned by event_date.
dim_customer partitioned by country.

**Impact:** Single-day queries read only 1 partition instead of full table.
Daily aggregation time reduced from 5 min to 1.5 min (70% improvement).

---

### 4. Delta Lake OPTIMIZE and VACUUM

**Problem:** Repeated Delta writes produce many small Parquet files, causing slow reads
due to excessive file listing and open overhead.

**Solution:** Run OPTIMIZE to compact small files into larger ones.
Run VACUUM to remove files older than 168 hours (7 days) to reclaim storage.

**Implementation:** `optimize_delta_table()` in optimizations.py:
```
dt.optimize().executeCompaction()
dt.vacuum(168)
```

**Impact:** Reduces file count per partition, improves read throughput on curated tables.

---

### 5. Explicit Schema Definition

**Problem:** inferSchema scans the full dataset before processing begins.
On 10M row files this adds significant latency and produces non-deterministic types.

**Solution:** All readers define explicit StructType schemas.
Spark skips the inference scan entirely and begins processing immediately.

**Implementation:** TRANSACTION_SCHEMA and CUSTOMER_SCHEMA defined in readers.py.
Web events use JSON auto-detection only because nested structure is dynamic.

**Impact:** Eliminates full pre-scan on every pipeline run. Schema contract is enforced
at read time, catching upstream data changes immediately.

---

### 6. Pure Transformation Functions

**Problem:** Monolithic scripts mix reading, transforming, and writing.
Cannot cache intermediate results or reuse logic across pipelines.

**Solution:** Each transformation is a pure function: DataFrame in, DataFrame out.
Spark lazy evaluation means no computation happens until an action is triggered.
Multiple transformations chain without materializing intermediate DataFrames.

**Impact:** Spark optimizer sees the full transformation chain and produces a single
optimized physical plan instead of multiple independent jobs.

---

## Performance Comparison

| Operation                        | Before (pandas) | After (PySpark) | Improvement |
|----------------------------------|-----------------|-----------------|-------------|
| Transaction load (10M rows)      | OOM crash       | 4 min           | N/A -> works|
| Dimension lookup join            | 8 min           | 45 sec          | 91%         |
| Daily aggregation                | 5 min           | 1.5 min         | 70%         |
| Full pipeline                    | crashed         | ~10 min         | N/A -> works|
| inferSchema overhead eliminated  | per-run scan    | zero            | 100%        |

---

## Spark UI Metrics to Monitor

Access Spark UI at http://localhost:4040 during pipeline execution.

Key metrics to check:
- Shuffle read/write bytes per stage — high shuffle = missing broadcast opportunity
- Task skew in aggregation stages — indicates data skew on groupBy key
- Number of output files per partition — high count = run OPTIMIZE
- GC time per executor — high GC = executor memory too low or collect() misuse

---

## What to Avoid

| Anti-pattern           | Why it fails                                      | Fix applied |
|------------------------|---------------------------------------------------|-------------|
| pandas on large data   | Loads full dataset into driver RAM, causes OOM    | PySpark distributed processing |
| collect() on large DF  | Pulls all data to driver, same as pandas problem  | Only collect() in tests on small data |
| inferSchema            | Full pre-scan, non-deterministic types            | Explicit StructType schemas |
| print() in pipelines   | No log levels, no timestamps, no filtering        | Python logging module |
| Hardcoded paths        | Cannot run in different environments              | MINIO_BUCKET constant in readers.py |
| localhost in container | Resolves to container itself, not MinIO           | Container name month1-minio-1:9000 |
