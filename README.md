# PGStyx

**An Apache Spark to PostgreSQL connector** for high-throughput, correctness-first data ingestion — upsert, schema evolution, rich-type fidelity, structured streaming, and exactly-once delivery.

> `com.pgstyx:pgstyx-spark4_2.13:1.0.1` · published to **Maven Central** · full docs at **[pgstyx.com](https://pgstyx.com)**

PGStyx writes Apache Spark DataFrames into PostgreSQL for teams that have outgrown Spark's generic JDBC path (`df.write.jdbc(...)` / `.write.format("jdbc")`). It is PostgreSQL-specific and write-only, and it gives you the things stock JDBC makes you build by hand: managed connection pressure, native upsert, `JSONB`/array/`UUID`/precise-numeric fidelity, schema drift handling, and replay-safe streaming.

This repository is the **public home of PGStyx**: a hands-on quickstart, runnable benchmark notebooks, and the measured performance & correctness numbers.
While the connector is commercial software distributed as a signed JAR on Maven Central, **the Community Plan is free for commercial use**. For the complete reference (all options, every plan tier), visit [pgstyx.com](https://pgstyx.com).

---

## Install

PGStyx publishes signed artifacts to Maven Central. The artifact name tracks the Spark major version and Scala binary version (`pgstyx-spark{3|4}_{2.12|2.13}`).

| Spark | Scala | Maven coordinate |
| --- | --- | --- |
| 3.2.x | 2.12 / 2.13 | `com.pgstyx:pgstyx-spark3_2.12:1.0.1` |
| 3.3.x | 2.12 / 2.13 | `com.pgstyx:pgstyx-spark3_2.12:1.0.1` |
| 3.4.x | 2.12 / 2.13 | `com.pgstyx:pgstyx-spark3_2.12:1.0.1` |
| 3.5.x | 2.12 / 2.13 | `com.pgstyx:pgstyx-spark3_2.13:1.0.1` |
| 4.0.x | 2.13 | `com.pgstyx:pgstyx-spark4_2.13:1.0.1` |

Spark 3 artifacts target JDK 11+; Spark 4 artifacts target JDK 17+. The `_2.12` / `_2.13` suffix **must** match the runtime's Scala binary version — a mismatch fails at class-loading time, not at dependency resolution.

**spark-submit** (pulls the connector and its runtime deps from Maven Central):

```bash
spark-submit --packages com.pgstyx:pgstyx-spark4_2.13:1.0.1 my-job.py
```

**sbt**

```scala
libraryDependencies += "com.pgstyx" %% "pgstyx-spark4" % "1.0.1"  // scalaVersion := "2.13.x"
```

**Maven**

```xml
<dependency>
  <groupId>com.pgstyx</groupId>
  <artifactId>pgstyx-spark4_2.13</artifactId>
  <version>1.0.1</version>
</dependency>
```

**Gradle**

```groovy
implementation 'com.pgstyx:pgstyx-spark4_2.13:1.0.1'
```

**Managed runtimes** — on Databricks, attach it as a Maven cluster library (covers driver + executors). On EMR/Dataproc, pass `--packages` (Dataproc: `--properties spark.jars.packages=com.pgstyx:pgstyx-spark4_2.13:1.0.1`).

---

## Quickstart

Four options are always required: `url`, `dbtable`, `user`, `password`. `writeMode` defaults to `append`. If `dbtable` doesn't exist on the first write, PGStyx creates it from the DataFrame schema.

**Upsert** — create or refresh rows by a stable key. Set `writeMode=upsert` and name the identity columns in `mergeKeys`:

```python
df.write \
  .format("pgstyx") \
  .option("url", "jdbc:postgresql://localhost:5432/warehouse") \
  .option("dbtable", "users") \
  .option("user", "postgres") \
  .option("password", "secret") \
  .option("writeMode", "upsert") \
  .option("mergeKeys", "user_id") \
  .save()
```

**Append** — add rows to a target:

```python
df.write \
  .format("pgstyx") \
  .option("url", "jdbc:postgresql://localhost:5432/warehouse") \
  .option("dbtable", "events") \
  .option("user", "postgres") \
  .option("password", "secret") \
  .option("writeMode", "append") \
  .save()
```

The Scala and Spark SQL forms use the exact same option names — see [pgstyx.com/getting-started](https://pgstyx.com/getting-started).

### Write modes

| Mode | What it does | Best fit |
| --- | --- | --- |
| `append` | Adds rows; duplicate-key conflicts fail the write | Event ingest, raw landing, additive feeds |
| `upsert` | Inserts new rows, refreshes existing ones by `mergeKeys` | Dimension sync, idempotent pipelines, record updates |
| `overwrite` | Replaces table contents, keeps the schema | Snapshots, full rebuilds, compacted tables |

Single-key `upsert`, `append`, and `overwrite` work on the **free Community tier** — no license key. Composite-key upsert, schema-evolution modes beyond `strict`, validation modes beyond `skip`, custom TLS material, structured streaming, and exactly-once delivery are paid-plan capabilities; see [pgstyx.com/pricing](https://pgstyx.com/pricing).

---

## Benchmarks

Independent of the guide above, this repo publishes the **numbers, methodology, and interpretation** so you can judge how PGStyx behaves at production-relevant scale before adopting it.

> Measured against PGStyx **1.0.1** · Spark **4.0.3** (Scala 2.13) · PostgreSQL **16** · JDK **17**.
> Every number was produced by the published `pgstyx-spark4_2.13-1.0.1.jar` (SHA-256 `4632a8e3…`).

- **Batch ingestion:** up to **~416,000 rows/s** appending TPC-H `lineitem` at scale factor 8 (≈48M rows) on a modest 3-worker cluster.
- **Streaming:** sustained micro-batch append up to a **~700,000 rows/s** write ceiling on this hardware; throughput vs. latency is tunable via the trigger interval.
- **Exactly-once:** under a **driver crash, executor crash, PostgreSQL restart, and a network partition**, the target table ended up with **every input record exactly once — no duplicates and no missing rows** — at only **~8% throughput cost**.
- **Rich types:** arrays, JSON, nested structs, binary, decimals, timestamps and nullable columns all ingest correctly.

| | |
|---|---|
| ![Batch write-mode throughput](docs/charts/batch_write_modes.png) | ![Streaming throughput vs latency](docs/charts/streaming_triggers.png) |

- **[docs/results.md](docs/results.md)** — full results, with a technical *and* a business reading of each.
- **[docs/methodology.md](docs/methodology.md)** — environment, datasets, what we tested, how we measured it, and the caveats.

**How to read these numbers:** they come from one specific hardware and schema configuration. Treat them as **representative**, not absolute — your throughput will shift with row width, Postgres sizing, and cluster shape. The *relationships* (append vs. upsert cost, the throughput-vs-latency tradeoff, the exactly-once correctness guarantees) generalize; the exact rows/s won't.

---

## Try it yourself

Run the benchmarks on your laptop in a few minutes — no cluster. The connector is pulled from Maven Central at runtime, and Postgres is a throwaway Docker container.

```bash
# 1. a JDK 17 or 21 on your PATH (java -version)
# 2. a local Postgres
docker compose up -d
# 3. python deps + JupyterLab
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
jupyter lab
```

Then open the notebooks (all parameters are at the top of each — change and re-run):

- **[notebooks/01_batch_ingestion.ipynb](notebooks/01_batch_ingestion.ipynb)** — append / overwrite / upsert + complex types. Uses only **Community** features (no license key).
- **[notebooks/02_streaming_exactly_once.ipynb](notebooks/02_streaming_exactly_once.ipynb)** — streaming append + exactly-once. Requires an **Enterprise** license key (`PGSTYX_LICENSE_KEY`).

When you're done: `docker compose down`.

---

## Links

- **Docs:** [pgstyx.com](https://pgstyx.com) · [Getting Started](https://pgstyx.com/getting-started) · [Write Modes](https://pgstyx.com/write-modes) · [Streaming](https://pgstyx.com/streaming)
- **Pricing & plans:** [pgstyx.com/pricing](https://pgstyx.com/pricing)
- **Support:** [pgstyx.com/support](https://pgstyx.com/support)
