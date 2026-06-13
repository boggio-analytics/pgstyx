# Methodology

## What PGStyx is

PGStyx is a Spark **DataSource V2** connector that writes Spark DataFrames into PostgreSQL. You use it like any other Spark format:

```python
df.write.format("pgstyx").option("url", jdbc_url).option("dbtable", "events").save()
```

It targets high-throughput ingestion (batch and streaming) with write modes (`append` / `overwrite` / `upsert`), schema-evolution and validation options, and exactly-once delivery for streaming. This repo benchmarks those capabilities.

## Environment

A small, realistic cluster — three Spark workers writing into one dedicated Postgres over a private network in a single datacenter (Hetzner Cloud):

| Role | Spec |
|---|---|
| Spark driver / master | 4 vCPU / 8 GB (runs no executors) |
| Spark workers ×3 | 8 vCPU / 16 GB each (shared vCPU) → 21 executor cores total |
| PostgreSQL 16 | 8 **dedicated** vCPU / 32 GB / NVMe, tuned for write-heavy ingest |

Software: **Spark 4.0.3** (standalone, Scala 2.13), **PostgreSQL 16**, **JDK 17**, **PGStyx 1.0.1** (`pgstyx-spark4_2.13-1.0.1.jar`, SHA-256 `4632a8e3…`). Source data and streaming checkpoints live in S3-compatible object storage.

## Datasets

1. **TPC-H `lineitem`, scale factor 8** — ~48 million rows, ~16 columns (integers, decimals, dates, text, flags). An industry-standard, well-understood shape.
2. **Custom "complex events" table** — 10 million rows exercising the harder type mappings: **arrays, JSON objects, nested structs, arrays-of-structs, binary, decimals, timestamps, and nullable fields** — representative of modern event/telemetry data.

## What we tested

- **Batch write modes:** `append`, `overwrite`, single-key `upsert`, composite-key `upsert`.
- **Schema evolution:** how writes behave when the DataFrame schema differs from the target table (strict / warn / add-columns / align-to-target).
- **Row validation:** how invalid rows are handled (skip / fail-fast / filter).
- **Streaming append:** sustained throughput and latency across micro-batch trigger intervals (1 s / 5 s / 30 s / 60 s), plus behavior when the input rate exceeds write capacity.
- **Exactly-once delivery:** correctness when infrastructure fails mid-stream — a **driver crash, an executor crash, a PostgreSQL restart, and a network partition**.

## How we measured

- **Throughput** = rows written ÷ end-to-end wall-clock time. For every batch load we confirmed the **Postgres row count matched the source** (and, for upserts, that re-running the same keys didn't grow the table).
- **Streaming throughput / latency** = per-micro-batch metrics from Spark's `StreamingQueryProgress` (processed rows/s and batch duration). We report latency from a single clock (the driver) to avoid cross-machine clock skew.
- **Exactly-once correctness** = we streamed a **monotonically increasing key**, injected a failure mid-stream, let the job recover, then checked Postgres for **(a) duplicate keys** and **(b) gaps in the key sequence**. "Pass" means every committed record appears exactly once and the sequence has no holes.

## Assumptions & caveats

- Numbers are **specific to this hardware and these schemas**. Wider rows, a bigger or smaller Postgres, different `batchsize`, or a different cluster shape will move the absolute rows/s. The **relationships** (append vs. upsert cost, throughput-vs-latency tradeoff, the exactly-once guarantees) are what generalize.
- Spark workers used **shared-vCPU** instances, which carry some run-to-run variance; Postgres used dedicated vCPU + NVMe.
- This is a **single-datacenter, single-Postgres** setup — no replication, failover, or cross-region effects.
- It is **not** a head-to-head comparison against other Spark→Postgres paths; it characterizes PGStyx on its own.
- The cluster was ephemeral (provisioned per run, then destroyed), so these are point-in-time measurements, not a continuous monitor.

You can reproduce the shape of these tests on your own laptop with the [notebooks](../notebooks/) — see the repo README.
