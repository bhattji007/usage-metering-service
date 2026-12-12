# Usage Metering Service

Multi-tenant usage event ingestion and querying. Python 3.12 · FastAPI ·
PostgreSQL 17.

Built against a **50,000,040-event / 500-tenant / 90-day** dataset, not a toy
one. Every number below was measured on that dataset; the commands that produce
them are in the repo.

```bash
make up          # ← the one command: database + migrations + API
```

---

## Headline numbers

| | Measured |
|---|---|
| Dashboard query (30 days, daily, by metric, whale tenant) | **9.3 ms** — vs 7278 ms from raw events |
| Billing query (90 days, monthly, by metric) | **85.9 ms** |
| Read load, 50 concurrent VUs | **1,053 req/s**, p95 **60 ms**, 0 errors |
| Write load, 100 concurrent VUs | **76,568 durable events/s**, p95 **57 ms**, 0 errors |
| Mixed read+write | reads p95 **52 ms** while writing, 0 errors |
| Deep pagination (page ~5,000) | **0.77 ms** — vs 360 ms with `OFFSET` |
| Seed 50M events from empty | **4 min 57 s** |
| Storage | **8.85 GB** (78.3 heap + 72.2 index bytes/event) |
| Tests | **75 passing** against a real Postgres |

Full evidence, including plans and the A/B that **disproved** one of my design
assumptions: **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)**.

---

## Setup

Requires Docker with Compose v2. Nothing else.

```bash
git clone https://github.com/bhattji007/usage-metering-service.git
cd usage-metering-service
make up
```

`make up` starts Postgres with a tuned config, waits for it to be healthy, runs
migrations as a one-shot container, then starts the API with 3 workers and
waits for readiness. API docs: <http://localhost:8000/docs>.

If port 5432 or 8000 is taken, `cp .env.example .env` and change
`POSTGRES_HOST_PORT` / `API_PORT`.

```bash
make seed        # 50M events, ~5 min    (make seed-small for 1M, ~10s)
make test        # 75 tests
make bench       # k6 load tests
make explain     # EXPLAIN (ANALYZE, BUFFERS) for every query shape
make stats       # storage, skew, rollup exactness
make down        # stop        /  make reset  — stop and destroy data
```

### Try it

`make up` creates a demo tenant with two keys (local-only, in the repo on
purpose so these commands are copy-pasteable):

```bash
W=usk_demo_write_000000000000000000000000
R=usk_demo_read_0000000000000000000000000

curl -s localhost:8000/v1/events -H "Authorization: Bearer $W" \
  -H 'Content-Type: application/json' \
  -d '{"metric":"call.duration","quantity":4200,"idempotency_key":"abc-1"}'
# {"accepted":1,"duplicates":0,"rejected":[],"durable":true}

# send it again — idempotency_key makes the retry free
# {"accepted":0,"duplicates":1,"rejected":[],"durable":true}

curl -s -G localhost:8000/v1/usage/summary -H "Authorization: Bearer $R" \
  --data-urlencode "start=$(date -u -v-1d +%FT%TZ)" \
  --data-urlencode "end=$(date -u -v+1d +%FT%TZ)" \
  -d granularity=day -d group_by_metric=true
```

---

## API

Authentication is `Authorization: Bearer <api key>`. **There is no tenant
parameter anywhere in the API** — the tenant is derived from the key and
nothing else. That is the single most important API decision here: if the
tenant were an input, isolation would reduce to "did every handler remember to
check it", which is the most common serious bug in multi-tenant SaaS.

| | |
|---|---|
| `POST /v1/events` | Record one event |
| `POST /v1/events/batch` | Record up to 1000 events in one transaction |
| `GET /v1/usage/summary` | Aggregated usage; `granularity`, `timezone`, `metric`, `group_by_metric` |
| `GET /v1/usage/events` | Raw events, newest first, keyset paginated |
| `GET /v1/usage/metrics` | Metric registry |
| `GET /health/live` `/health/ready` `/metrics` | Ops |

Three deliberate API behaviours:

**Writes return 200 only after COMMIT.** Not 202. The response carries
`"durable": true` and it is honest — there is no window where a client believes
an event is recorded and it is not. The cost is that a crashed API process
loses in-flight events, which is correct: the client never got a success, will
retry, and `idempotency_key` makes the retry safe.

**Batches are partially successful.** `accepted + duplicates + len(rejected)`
always equals what was sent, with per-index reasons. One stale timestamp in a
client's retry buffer should not cost them 999 good events.

**Summaries say where the answer came from.**

```json
{ "source": "raw",
  "source_reason": "timezone Asia/Kolkata has a non-whole-hour UTC offset in this
                    range, so calendar boundaries do not align with hourly rollup
                    buckets" }
```

A caller seeing `"raw"` knows the query was expensive and why. It also makes
the planner auditable in production instead of being invisible behaviour.

---

## Key decisions

### 1. `events` is RANGE-partitioned by day on `occurred_at`

Partitioning by **time**, not by tenant, because every tenant-facing query is
"my usage between A and B". Range partitioning on time lets the planner prune
to the few partitions that can contain the answer regardless of tenant count —
measured: `Subplans Removed: 96` of 104 partitions for a 7-day window. Hashing
by tenant would prune the tenant but still scan all of time, and would make
retention impossible to do by `DROP`.

Tenant selectivity is handled by putting `tenant_id` first in the composite
index. That is what indexes are good at; it is not what partitioning is good at.

Partitioning by **`occurred_at` (client event time)** rather than `received_at`
(server time) because pruning only helps if the pruning column is the one users
filter on. The cost is that backdated events scatter writes; that is bounded by
clamping accepted `occurred_at` to `[now − 7d, now + 1h]`.

Daily, not monthly: ~555k rows per partition, granular retention (`DROP` a day),
and small per-partition indexes. The cost is that a 90-day query touches 90
partitions — which is exactly why long ranges are answered from the rollup.

### 2. Exact hourly rollups, maintained in the same transaction

`usage_rollup_hourly (tenant_id, bucket_hour, metric_id) → (event_count, quantity_sum)`.

This is the reason reads are fast. It makes a query's cost proportional to the
**answer** size (buckets × metrics) instead of the **input** size (events). The
whale tenant has 6.3M events; its 30-day dashboard query reads 8,532 rollup
rows and 249 buffers instead of 2,083,086 rows and 2,090,805 buffers. **9.3 ms
vs 7278 ms — 780×.** The raw version also spills 69 MB of temp files to disk.

The delta is upserted in the **same transaction** as the `COPY` of the events it
summarises. There is no watermark, no lag, no "eventually consistent" caveat:
if an event is readable, its contribution is already counted, and if the
transaction aborts, neither exists. The test that proves it has no `sleep()` in
it, and the seeder re-verifies it across all 50M rows.

What this costs is stated in [§ What breaks first](#what-breaks-first-at-10x).

### 3. The timezone trap that routes queries back to raw

Hourly rollups can only answer a question whose calendar boundaries fall on UTC
hour boundaries. **Asia/Kolkata is UTC+05:30, so an IST day starts at 18:30
UTC — in the middle of a rollup bucket.** Summing whole buckets would attribute
half an hour of usage to the wrong day and produce a plausible, wrong invoice.

So the planner checks the zone's offset across the whole range and falls back to
raw events when it is not a whole number of hours. It samples daily rather than
at the endpoints, because `Australia/Lord_Howe` alternates between +10:30 and
+11:00 and a range can be whole-hour at both ends with a half-hour period in the
middle.

Slow and right beats fast and wrong when the output is a bill. `source_reason`
tells the caller it happened.

### 4. Idempotency in a bounded side table, not a unique index on `events`

The obvious design — `UNIQUE (tenant_id, idempotency_key)` on `events` — is
wrong three times over:

1. A unique index on a partitioned table **must contain the partition key**, so
   it becomes `(tenant_id, key, occurred_at)` and only enforces uniqueness
   *within a partition*. It would look like it works and quietly not.
2. It would add a ~50M-entry index (≈2.5 GB) covering all history to protect
   against duplicates that can only arrive within hours.
3. `ON CONFLICT` is incompatible with `COPY`.

Instead: `ingest_keys`, HASH-partitioned on `tenant_id`, holding only keys seen
inside the dedup window (default 24 h), swept in bounded chunks. Dedup is
**opt-in per event**, so the table is proportional to clients that actually
retry — it held **0 rows** after seeding 50M events.

HASH on `tenant_id` and not RANGE on time, specifically: range-partitioning by
time would put a retry that crosses midnight in a different partition from the
original, where the unique index cannot see it — silently breaking dedup at
exactly midnight.

### 5. Two database roles and row-level security

Tenant isolation does not rest on remembering a `WHERE` clause.

| Role | Privileges | RLS |
|---|---|---|
| `usage_app` | `SELECT` on `events`, rollups, `metrics` | **enforced** |
| `usage_ingest` | `INSERT` on `events`; no `SELECT` on `events` at all | bypass |

Reads run inside a transaction that does
`SET LOCAL app.tenant_id = <id>` first. `SET LOCAL`, not `SET`: on a *pooled*
connection a session-level `SET` would leak the previous caller's tenant into
the next request. The policy uses a `STABLE PARALLEL SAFE` function so the
predicate is still usable as an **index key** rather than a per-row filter.

It fails **closed**: with no tenant set, `current_setting(..., true)` returns
NULL, the policy yields NULL, and the query returns zero rows. Four tests
connect to the database directly, outside the application, and confirm this —
including that the read role cannot address a partition directly to sidestep the
parent's policy.

The ingest role genuinely cannot read events. An injection on the write path
cannot exfiltrate tenant history, because the privilege does not exist.

### 6. Keyset pagination, never OFFSET

`WHERE (occurred_at, event_id) < (:ts, :id) ORDER BY occurred_at DESC, event_id DESC`

The row-value comparison maps directly onto the composite index, so it becomes a
starting bound rather than a filter. Page 5,000 costs **0.77 ms**; the same
depth with `OFFSET 500000` costs **360 ms** and grows without limit.

`event_id` is the tiebreaker because `occurred_at` is not unique — a busy tenant
emits thousands of events in the same microsecond, and paginating on a
non-unique key skips or repeats rows at page boundaries. The test writes 250
events sharing timestamps and pages them 17 at a time to catch exactly that.

### 7. Narrow columns, because width is multiplied by 50 million

`tenant_id int` (not uuid) and `metric_id smallint` (not text) are repeated in
every row **and in every entry of both indexes**. Those two choices save roughly
1.8 GB at this size. `quantity` is `bigint` in the metric's base unit — integer
sums are exact and order-independent, which float sums are not, and this is
billing data. `properties` is nullable rather than `'{}'`: a NULL costs one bit
in the null bitmap, an empty jsonb costs ~20 bytes — ~1 GB at 50M rows.

### 8. Plain SQL migrations with a checksum ledger, not Alembic

The schema is partitioned DDL, RLS policies and grants — none of which Alembic
autogenerates, so it would be hand-written SQL inside Alembic wrappers either
way. The 150-line runner gives ordering, exactly-once, atomic-per-file, an
advisory lock so N replicas cannot interleave, and **drift detection**. It
caught me editing an applied migration during development, which is the point.

---

## How I know it's fast

Four independent lines of evidence, not one benchmark number:

1. **Query plans** (`make explain`) — `EXPLAIN (ANALYZE, BUFFERS)` for all nine
   query shapes. These show *why*: which index, how many partitions pruned,
   whether a sort was needed, buffers actually touched. Latency alone cannot
   distinguish "well planned" from "happened to be cached".
2. **Load tests** (`make bench`) — k6 with ramping concurrency, tenant selection
   Zipf-weighted to match the data so load lands on the hot keyspace, latency
   broken down per query shape, and a mixed read+write scenario because reads
   and writes in isolation prove nothing about production.
3. **Correctness under concurrency** (`make test`) — 75 tests including 60
   concurrent batches onto the same rollup row, 25 simultaneous retries of one
   idempotency key, and pagination across events sharing timestamps.
4. **Database-side truth** (`make stats`) — `pg_stat_statements`, cache hit
   ratios, checkpoint behaviour, per-index storage, and a full rollup-vs-raw
   reconciliation across all 50M rows.

The service also reports on itself: `/metrics` exposes flush batch sizes, queue
depth, backpressure rejections, and query latency **labelled by whether the
rollup or raw storage answered** — so "reads got slow" and "reads stopped
hitting the rollup" are distinguishable at 3 a.m.

**And one measurement went against me.** I built cross-request batching assuming
transaction overhead dominates ingest. A/B'd at identical load, it is worth ~3%
— inside run-to-run variance. The real limiter is per-request HTTP cost:
requests/second stays at 2.6k–4.3k in every configuration while events/second
swings 32× with client-side batch size. The mechanism stays (it is the right
shape for networked storage where `fsync` costs ~1 ms, and its bounded queue is
what provides backpressure), but the honest headline is that **the batching that
matters is in the client**. Details in
[BENCHMARKS § 5](docs/BENCHMARKS.md#5-the-result-that-contradicted-the-design).

---

## What breaks first at 10×

10× data is 500M events (~88 GB). 10× traffic is ~765k events/s. In order of
when they bite:

**1. The synchronous rollup upsert — the first and sharpest wall.**
Every flush updates `(tenant_id, bucket_hour, metric_id)` rows in the same
transaction. The whale holds 12.6% of traffic, so at 10× its hot rows are
contended by ~10× more concurrent flushes, all serialising on the same row
locks. Deterministic ordering prevents *deadlock*, not *waiting*.
*Fix:* append-only `rollup_delta` (no contention, no locks) plus a compactor
that merges deltas on a schedule; reads sum `rollup + unmerged deltas`. Trades
exactness-at-read for throughput — a deliberate, reversible trade, which is why
the exact version shipped first.

**2. The API process, not the database.**
Already true today: the system is request-bound at 2.6k–4.3k req/s. 10× means
horizontal API scaling. That is the easy part — the API is stateless apart from
its queue, and `make up` already runs 3 workers. The database is nowhere near
saturated.

**3. The idempotency table.**
Its size is `rate_with_keys × window`. At 765k events/s with broad key usage and
a 24 h window, that is billions of rows, and the TTL sweep cannot keep up.
*Fix:* shrink the window to minutes (duplicates arrive in seconds, not days), or
move dedup to a Redis TTL store and keep Postgres for facts only.

**4. Writes outgrowing a single primary.**
~765k events/s is beyond one Postgres instance. *Fix, in order of preference:*
read replicas first (the read load is trivially replicable and rollups are
small); then partition-by-tenant-range sharding, which is clean here because
every query is already tenant-scoped and the rollup is per-tenant — no
cross-shard aggregation; or move the fact table to a columnar/TSDB engine
(Timescale, ClickHouse) and keep Postgres for control-plane data.

**5. Index write amplification.**
Two composite B-trees already cost 92% of the heap size and must be maintained
on every insert. At 500M rows they are ~34 GB and no longer fit in RAM, so index
maintenance turns into random I/O.
*Fix:* drop `events_tenant_metric_time_idx` and serve metric-filtered reads from
the rollup, accepting slower raw metric lookups; or move to BRIN once queries
are reliably partition-pruned.

**6. Autovacuum on an append-only table.**
No dead tuples, but `VACUUM` must still run to set the visibility map or
index-only scans degrade into heap fetches and read latency silently doubles.
Already mitigated with `autovacuum_vacuum_insert_scale_factor = 0.02`; at 10×
the window to vacuum a day's partition before it goes cold shrinks.

**7. WAL volume.**
`0 timed / 3 requested` checkpoints during the seed means checkpoints were
triggered by WAL pressure, not by time. At 10× ingest that is continuous, and
full-page writes after each checkpoint become a measurable share of I/O.
*Fix:* larger `max_wal_size`, and `wal_compression=zstd` is already on.

### Next steps

- Replace the synchronous rollup with the delta + compactor design and measure
  the contention crossover point, rather than reasoning about it.
- Profile the ASGI path, since it is the measured bottleneck — the obvious
  suspects are JSON parsing and pydantic validation of 1000-event batches.
- Per-tenant rate limiting is modelled (`tenants.rate_limit_eps`) but not
  enforced; it needs a shared counter to be correct across workers.
- A continuous-aggregate style background materialiser for daily/monthly rollups
  so 90-day queries stop summing 2,160 hourly rows per tenant-metric.
- Tenant-level `pg_stat_statements` attribution, so a single tenant's expensive
  query pattern is identifiable without guessing.

---

## Layout

```
app/
  main.py            wiring, lifespan, error envelope, metrics middleware
  config.py          every tuning knob, typed and validated at startup
  db.py              two pools = two privilege levels; SET LOCAL tenant scoping
  auth.py            API key → tenant, TTL cache, scopes
  migrate.py         ordered SQL runner with checksum ledger + advisory lock
  ingest/
    validation.py    event-time acceptance window (the partition key is input)
    batching.py      pure: rollup pre-aggregation, intra-batch dedup
    writer.py        micro-batching flusher: claim keys → COPY → upsert rollups
    registry.py      metric name → smallint id, write-through cache
  query/
    planner.py       pure: rollup vs raw, the timezone rule, cost guardrails
    cursor.py        keyset cursors with exact integer microsecond math
    service.py       SQL for both paths
db/migrations/       0001 core · 0002 events · 0003 rollups · 0004 dedup · 0005 RLS
db/postgresql.conf   every non-default setting annotated with why
seed/seed.py         50M events: server-side generation, parallel index rebuild
bench/               k6 scripts, explain.sql, stats.sql, captured results
tests/               75 tests; integration ones attack the DB roles directly
docs/BENCHMARKS.md   every measured number, with the commands that produced it
docs/DESIGN.md       the decisions in longer form, including the rejected ones
```

Comments throughout explain *why*, not *what* — including where a tradeoff was
accepted and what it costs.
