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
