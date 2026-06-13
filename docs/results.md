# Results

All figures: PGStyx 1.0.1 · Spark 4.0.3 · PostgreSQL 16 · the cluster described in [methodology](methodology.md). Every batch load was verified to match the source row count.

---

## 1. Batch ingestion

![Batch write-mode throughput](charts/batch_write_modes.png)

| Dataset | Write mode | Rows | Throughput |
|---|---|--:|--:|
| TPC-H lineitem (SF8) | append | 48 M | **416k rows/s** |
| TPC-H lineitem (SF8) | overwrite | 48 M | 379k rows/s |
| TPC-H lineitem (SF8) | upsert (composite key) | 48 M | 228k rows/s |
| Complex events | append | 10 M | 195k rows/s |
| Complex events | upsert (single key) | 10 M | 131k rows/s |

**Technically:** `append` is the fastest path; `overwrite` is close (it replaces the existing contents first). `upsert` is meaningfully slower because each row is matched against the merge key before it lands — expect roughly half the append rate. The complex-events table is ~2× slower than lineitem at the same operation because JSON/array/binary columns cost more to serialize and store. Schema-evolution and validation modes all behaved as documented and were verified against Postgres; rich types (arrays, JSON, nested structs, binary, decimals, timestamps, nulls) all round-tripped correctly.

**For your planning:** a 3-worker cluster ingested **48 million rows in under two minutes** via append. If your pipeline is insert-only, prefer `append`. Reserve `upsert` for genuinely mutable keys and budget ~2× the time. If your data is JSON/array-heavy, size for roughly half the throughput of a flat, numeric schema.

---

## 2. Streaming append

![Streaming throughput vs latency](charts/streaming_triggers.png)

Sustained micro-batch append, varying the trigger interval at a fixed input rate:

| Trigger | Throughput | Batch latency (p50 / p95) |
|---|--:|--:|
| 1 s | 114k rows/s | 1.7 s / 3.1 s |
| 5 s | 231k rows/s | 2.2 s / 4.3 s |
| 30 s | 479k rows/s | 4.4 s / 5.3 s |
| 60 s | 647k rows/s | 8.7 s / 8.7 s |

**Technically:** this is the classic micro-batch tradeoff. Longer trigger intervals accumulate more rows per batch, which amortizes per-batch overhead → **higher throughput but higher end-to-end latency**. Shorter intervals give fresher data at a throughput cost.

![Behavior under overload](charts/backpressure.png)

When we drove the input far above what the sink could absorb (1,000,000 rows/s into a pipeline whose measured ceiling on this hardware was ~700,000 rows/s), throughput pinned at that ceiling and **batch latency grew without bound** (tens of seconds). The ~700k rows/s is not a configured cap — it's where this cluster's write path saturates. The takeaway: the sustainable streaming rate is bounded by your Postgres + cluster write capacity; size the input rate below it, or the job will fall progressively behind.

**For your planning:** pick the trigger interval from your **freshness requirement**, then confirm the resulting throughput clears your peak ingest rate with headroom. If you need both low latency and high volume, scale Postgres/cluster write capacity rather than shortening the trigger indefinitely.

---

## 3. Exactly-once delivery

![Cost of exactly-once](charts/eo_overhead.png)

The headline question for streaming ingestion: **what happens to your data when something fails mid-write?** We turned on PGStyx's exactly-once mode (with a standard Spark checkpoint), then crashed things on purpose during a live stream and checked the result.

| Failure injected mid-stream | Outcome after recovery |
|---|---|
| **Spark driver crash** (then restarted) | ✅ Every input record present **exactly once** — no duplicates, no missing rows |
| **Spark executor crash** | ✅ No duplicates, no missing rows |
| **PostgreSQL restart** during writes | ✅ No duplicates, no missing rows |
| **Network partition** (Spark ↔ Postgres, 30 s) | ✅ No duplicates, no missing rows |

In every case the pipeline recovered on its own and Postgres ended up **correct** — each record written once, nothing dropped.

**Cost:** exactly-once added only **~8%** throughput overhead versus plain at-least-once append at the same input rate and trigger.

**Technically:** "exactly-once" here means end-to-end: even if a micro-batch is interrupted and replayed after a crash, the target table reflects each source record a single time. You get this with the connector's exactly-once option plus a Spark checkpoint — no manual dedup step.

**For your business:** this is the difference between *trusting* your ingested data and not. Without exactly-once, a crashed job typically forces a choice between **duplicates** (re-process and double-count) or **gaps** (skip and lose records) — and a cleanup/reconciliation job to sort it out. With it, common real-world failures — a node dying, the database bouncing, a network blip — heal automatically and leave the data correct, for ~8% throughput. That removes a whole class of on-call incidents and after-the-fact backfills.
