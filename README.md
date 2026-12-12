# Usage Metering Service

Multi-tenant usage event ingestion and querying.
Python 3.12 · FastAPI · PostgreSQL 17.

---

## Requirements

- **Docker** with Compose v2
- **make**, **bash** and **curl** on the host — `make up` uses all three

Python, PostgreSQL and every application dependency run inside containers, so
none of those need to be installed.

> **Windows:** use WSL2 or Git Bash. The Makefile needs a POSIX shell, so
> PowerShell and `cmd` will not work. macOS and Linux work as written.

## Start it

```bash
git clone https://github.com/bhattji007/usage-metering-service.git
cd usage-metering-service
make up
```

`make up` starts PostgreSQL with a tuned config, waits for it to become healthy,
applies migrations in a one-shot container, then starts the API and waits for
readiness.

API docs: <http://localhost:8000/docs>

## Commands

| Command | What it does |
|---|---|
| `make up` | Start database + API (runs migrations first) |
| `make seed` | Seed 50M events across 500 tenants / 90 days (~5 min) |
| `make seed-small` | Seed 1M events (~10 s) |
| `make test` | Run the full test suite in Docker |
| `make bench` | k6 load tests: ingest, query, mixed |
| `make explain` | `EXPLAIN (ANALYZE, BUFFERS)` for every query shape |
| `make stats` | Storage, index sizes, tenant skew, rollup reconciliation |
| `make psql` | Open a psql shell |
| `make logs` | Tail API logs |
| `make down` | Stop everything, keep data |
| `make reset` | Stop everything and destroy the data volume |
| `make clean` | `make reset` plus removal of the images built by this project |

Run `make` with no arguments to list these.

## Try it

`make up` creates a demo tenant with two keys. These are local-only development
credentials that exist solely in a throwaway local database:

```bash
W=usk_demo_write_000000000000000000000000
R=usk_demo_read_0000000000000000000000000
```

Record an event:

```bash
curl -s localhost:8000/v1/events \
  -H "Authorization: Bearer $W" \
  -H 'Content-Type: application/json' \
  -d '{"metric":"call.duration","quantity":4200,"idempotency_key":"abc-1"}'
```

```json
{"accepted":1,"duplicates":0,"rejected":[],"durable":true}
```

Send the identical request again — `idempotency_key` makes the retry free:

```json
{"accepted":0,"duplicates":1,"rejected":[],"durable":true}
```

Query usage:

```bash
curl -s -G localhost:8000/v1/usage/summary \
  -H "Authorization: Bearer $R" \
  --data-urlencode "start=$(date -u -v-1d +%FT%TZ)" \
  --data-urlencode "end=$(date -u -v+1d +%FT%TZ)" \
  -d granularity=day -d group_by_metric=true
```

List the raw events behind that summary (`start` and `end` are required):

```bash
curl -s -G localhost:8000/v1/usage/events \
  -H "Authorization: Bearer $R" \
  --data-urlencode "start=$(date -u -v-1d +%FT%TZ)" \
  --data-urlencode "end=$(date -u -v+1d +%FT%TZ)" \
  -d limit=10
```

> On Linux, substitute `date -u -d '1 day ago' +%FT%TZ` and
> `date -u -d '1 day' +%FT%TZ`.

> **If you have already run `make seed` or `make seed-small`**, the demo tenant
> is also seed tenant #1 — the largest tenant in the generated dataset — so
> these queries return the seeded history alongside your own event. Narrow
> `start`/`end` to the last few minutes to see just what you wrote.

## Endpoints

| | |
|---|---|
| `POST /v1/events` | Record one event |
| `POST /v1/events/batch` | Record up to 1000 events in one transaction |
| `GET /v1/usage/summary` | Aggregated usage over a time range |
| `GET /v1/usage/events` | Raw events, newest first, keyset paginated. `start` and `end` are required |
| `GET /v1/usage/metrics` | Metric registry |
| `GET /health/live` | Liveness (no database access) |
| `GET /health/ready` | Readiness + ingest statistics |
| `GET /metrics` | Prometheus metrics |

Authentication uses an API key sent as a bearer token in the `Authorization`
header. The tenant is derived from the key; there is no tenant parameter
anywhere in the API.

## Key decisions

| Decision | Why |
|---|---|
| `events` is RANGE-partitioned **by day on `occurred_at`** | Retention becomes `DROP TABLE`, not a multi-hour `DELETE` + bloat. Measured pruning: `Subplans Removed: 96` of 104 partitions for a 7-day window. Partitioning by tenant would prune the tenant but still scan all of time |
| Exact **hourly rollups**, upserted in the same transaction as the event `COPY` | Makes query cost proportional to the *answer* size (buckets × metrics), not the *input* size. No watermark, no lag, and reads never union rollup + raw |
| The planner falls back to raw events for **non-whole-hour timezones** | `Asia/Kolkata` is UTC+05:30, so an IST day starts at 18:30 UTC — mid-bucket. Summing whole hourly buckets would produce a plausible, wrong invoice |
| Idempotency lives in a **bounded side table**, not a unique index on `events` | A unique index on a partitioned table must contain the partition key, so it would only enforce uniqueness *within* a partition — it would look like it works and quietly not |
| **Keyset pagination**, never `OFFSET` | Page cost is constant at any depth; `OFFSET` walks and discards every skipped row |
| **Two database roles + row-level security** | The write role has no `SELECT` on `events` at all, and the read path fails closed: no tenant scope set returns zero rows, not all rows |
| Narrow columns: `tenant_id int`, `metric_id smallint`, `quantity bigint` | Width is multiplied by 50M rows and by every index entry. Integer quantities also keep billing sums exact and order-independent |
| Plain SQL migrations with a **checksum ledger**, not Alembic | Partitioned DDL, RLS policies and grants do not autogenerate; the runner adds ordering, exactly-once, an advisory lock and drift detection |

Full reasoning, including the alternatives rejected and why:
**[`docs/DESIGN.md`](docs/DESIGN.md)**.

## Numbers measured

Against the seeded 50,000,040-event / 500-tenant / 90-day dataset:

| | Measured |
|---|---|
| Dashboard query (30 days, daily, by metric, largest tenant) | **9.3 ms** — vs **7278 ms** from raw events |
| Billing query (90 days, monthly, by metric) | **85.9 ms** |
| Read load, 50 concurrent VUs | **1,053 req/s**, p95 **60 ms**, 0 errors |
| Write load, 100 concurrent VUs | **76,568 durable events/s**, p95 **57 ms**, 0 errors |
| Mixed read + write | reads p95 **52 ms** while writing, 0 errors |
| Deep pagination (page ~5,000) | **0.77 ms** — vs **360 ms** with `OFFSET` |
| Seed 50M events from empty | **4 min 57 s** |
| Storage | **8.85 GB** (78.3 heap + 72.2 index bytes/event) |
| Tests | **75 passing** against a real PostgreSQL |

**How these were established.** `make explain` captures
`EXPLAIN (ANALYZE, BUFFERS)` for all nine query shapes — the rollup query reads
249 buffers against 2,090,805 for the raw equivalent, which is the real
difference rather than the wall clock. `make bench` runs k6 with tenant
selection Zipf-weighted to match the data skew, so load lands on the hot
keyspace instead of near-empty tenants. `make test` covers correctness under
concurrency. The seeder reconciles rollup totals against raw totals across all
50M rows and exits non-zero if they disagree.

**What breaks first at 10×.** The synchronous rollup upsert: concurrent flushes
serialise on hot `(tenant, hour, metric)` rows and the largest tenant is 12.6%
of traffic — the fix is an append-only delta table plus a compactor. After that
the API process, which is already the limiter at 2.6k–4.3k req/s while the
database is nowhere near saturated; then the idempotency ledger, single-primary
write capacity, and index write amplification.

Every number above, the full plans, the methodology, and an A/B test that
**disproved** one of my own design assumptions:
**[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)**.

## Configuration

Every value has a working default, so `make up` needs no configuration. To
override, copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

| Variable | Default | Purpose |
|---|---|---|
| `POSTGRES_HOST_PORT` | `55432` | Host port for PostgreSQL (change if taken) |
| `API_PORT` | `8000` | Host port for the API |
| `API_WORKERS` | `3` | uvicorn worker processes |
| `SEED_EVENTS` | `50000000` | Events created by `make seed` |
| `SEED_TENANTS` | `500` | Tenants created by `make seed` |
| `SEED_DAYS` | `90` | Days of history created by `make seed` |

## Running tests outside Docker

Requires Python 3.12 or newer on the host (`python3 --version` to check; many
systems ship an older `python3`, in which case install 3.12+ or just use
`make test`, which needs no local Python at all).

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt
make up                 # the tests need a running database
.venv/bin/pytest -q
```

## Documentation

| | |
|---|---|
| [`docs/DESIGN.md`](docs/DESIGN.md) | Design decisions and the alternatives rejected |
| [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) | Measured results and how they were produced |
