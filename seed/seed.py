"""Seed a realistic multi-tenant dataset at scale.

TARGET: 50,000,000 events / 500 tenants / 90 days, loaded in minutes, not hours.

Four decisions do almost all of the work:

1. GENERATE THE ROWS INSIDE POSTGRES.
   `INSERT ... SELECT FROM generate_series(...)` never moves a byte over a
   socket. Generating 50M rows in Python and COPYing them would spend most of
   its time in serialisation and network, and would be ~5-10x slower for data
   that is random anyway.

2. LOAD WITHOUT THE BIG INDEXES, THEN BUILD THEM PER-PARTITION IN PARALLEL.
   Maintaining two composite B-trees while inserting 50M rows means random
   writes into ever-growing index pages. Bulk-building afterwards is a sort,
   which is dramatically faster and produces denser, less fragmented indexes.
   The rebuild uses the partition-attach trick (see `_rebuild_indexes`) so the
   90 per-partition builds can run concurrently instead of serially.

3. REALISTIC SKEW, NOT UNIFORM RANDOM.
   Uniform tenants would make every benchmark a lie: every tenant would hold
   1/500th of the data and every query would look fast. Real SaaS traffic is
   Zipfian -- here the largest tenant owns ~12% of all events. The benchmarks
   deliberately target that tenant, because the whale is the tenant whose
   queries actually hurt.

4. BUILD ROLLUPS BY AGGREGATION, THEN VERIFY THEM AGAINST THE RAW TABLE.
   The seeder recomputes what the ingest writer would have produced
   incrementally, and then asserts the two agree. That check is what turns
   "the rollup is exact" from a claim into a tested property at 50M rows.
"""

from __future__ import annotations

import logging
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta

import psycopg

from app.bootstrap import DEFAULT_METRICS, hash_api_key, key_prefix
from app.config import get_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger("seed")

# Skew exponents for `floor(N * power(random(), k))`.
# k = 1 is uniform; larger k concentrates mass on low ids. k = 3.0 over 500
# tenants puts ~12% of all events on tenant 1 and ~37% on the top 10, which is
# close to the shape of real usage-metering traffic.
TENANT_SKEW = 3.0
METRIC_SKEW = 1.6

# Rows per INSERT statement. Bounded so each transaction's WAL and the memory
# used by tuple routing stay predictable; unbounded single-statement inserts of
# tens of millions of rows produce multi-GB WAL spikes that stall everything else.
CHUNK_ROWS = 250_000

INDEXES = {
    "events_tenant_time_idx": "(tenant_id, occurred_at DESC, event_id DESC)",
    "events_tenant_metric_time_idx": "(tenant_id, metric_id, occurred_at DESC)",
}


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


# ---------------------------------------------------------------------------
# Row generation
# ---------------------------------------------------------------------------

# One SQL expression per column. Kept as a single statement so the whole chunk
# is generated, routed to its partition and written without leaving the server.
#
# occurred_at uses the average of two uniform draws, which gives a triangular
# distribution peaking at midday instead of a flat 24h spread. That matters:
# flat traffic would hide the hot-partition and hot-rollup-row contention that
# real diurnal traffic creates, which is exactly what the benchmarks need to see.
_INSERT_SQL = f"""
INSERT INTO events (tenant_id, metric_id, occurred_at, received_at, quantity, properties)
SELECT
    s.tenant_id,
    s.metric_id,
    s.occ,
    s.occ + (random() * interval '900 milliseconds')      AS received_at,
    CASE s.metric_id
        WHEN 4  THEN (5000 + random() * 1795000)::bigint   -- call.duration ms
        WHEN 5  THEN (3000 + random() * 1200000)::bigint   -- asr.audio ms
        WHEN 6  THEN (20 + random() * 4000)::bigint        -- tts.characters
        WHEN 7  THEN (50 + random() * 8000)::bigint        -- llm.input_tokens
        WHEN 8  THEN (20 + random() * 2000)::bigint        -- llm.output_tokens
        WHEN 9  THEN (6000 + random() * 1800000)::bigint   -- telephony ms
        WHEN 11 THEN (10000 + random() * 50000000)::bigint -- storage bytes
        ELSE 1                                             -- count metrics
    END                                                    AS quantity,
    CASE WHEN random() < 0.2
         THEN jsonb_build_object(
                  'region',
                  (ARRAY['ap-south-1','us-east-1','eu-west-1'])[1 + floor(random()*3)::int],
                  'channel',
                  (ARRAY['web','phone','sdk'])[1 + floor(random()*3)::int])
         ELSE NULL
    END                                                    AS properties
FROM (
    -- tenant_id and metric_id are drawn ONCE here and referenced by name
    -- outside. Inlining the draws into the quantity CASE would re-evaluate
    -- random() and give every row a quantity sampled for a *different* metric
    -- than the one stored -- plausible-looking data that is internally
    -- inconsistent, which is the worst kind of test data.
    SELECT 1 + floor({{n_tenants}} * power(random(), {TENANT_SKEW}))::int AS tenant_id,
           1 + floor({{n_metrics}} * power(random(), {METRIC_SKEW}))::int AS metric_id,
           %(day)s::timestamptz
               + ((random() + random()) / 2 * interval '24 hours')        AS occ
    FROM generate_series(1, %(rows)s)
) s
"""


def _load_chunk(dsn: str, day: datetime, rows: int, n_tenants: int, n_metrics: int) -> int:
    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            # Seed data is reproducible by re-running the seeder, so trading
            # crash durability for throughput is free here. This is the single
            # largest knob in the whole load: it removes an fsync per commit.
            # It is a SESSION setting on a seeding connection only -- the API's
            # connections keep synchronous_commit=on.
            cur.execute("SET synchronous_commit = off")
            cur.execute("SET maintenance_work_mem = '512MB'")
            cur.execute(
                _INSERT_SQL.format(n_tenants=n_tenants, n_metrics=n_metrics),
                {"day": day, "rows": rows},
            )
        conn.commit()
    return rows


# ---------------------------------------------------------------------------
# Index lifecycle
# ---------------------------------------------------------------------------


def _drop_indexes(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        for name in INDEXES:
            cur.execute(f"DROP INDEX IF EXISTS {name}")
    conn.commit()
    log.info("dropped %d indexes for bulk load", len(INDEXES))


def _partitions(conn: psycopg.Connection) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname
            FROM pg_class c
            JOIN pg_inherits i ON i.inhrelid = c.oid
            WHERE i.inhparent = 'events'::regclass AND c.relname ~ '^events_[0-9]{8}$'
            ORDER BY c.relname
            """
        )
        return [r[0] for r in cur.fetchall()]


def _rebuild_indexes(dsn: str, workers: int) -> None:
    """Rebuild the parent indexes via per-partition build + ATTACH.

    The naive `CREATE INDEX ON events (...)` on a partitioned table builds every
    partition's index SERIALLY while holding a lock on the parent for the whole
    duration. With 90 partitions that is 90 sequential builds.

    Instead:
      1. CREATE INDEX ON ONLY events ...   -> an "invalid" parent index, instant
      2. build each partition's index      -> these are independent, so N at once
      3. ALTER INDEX ... ATTACH PARTITION  -> parent flips to valid once all
                                              partitions are attached

    This is also the technique for adding an index to a large partitioned table
    in production without a long global lock (with CONCURRENTLY at step 2).
    """
    with psycopg.connect(dsn, autocommit=True) as conn:
        parts = _partitions(conn)
        with conn.cursor() as cur:
            for name, cols in INDEXES.items():
                cur.execute(f"CREATE INDEX IF NOT EXISTS {name} ON ONLY events {cols}")
    log.info("building %d partition indexes across %d workers", len(parts) * len(INDEXES), workers)

    def build(part: str) -> str:
        with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
            cur.execute("SET maintenance_work_mem = '768MB'")
            cur.execute("SET max_parallel_maintenance_workers = 2")
            for name, cols in INDEXES.items():
                child = f"{part}_{name.replace('events_', '')}"
                cur.execute(f"CREATE INDEX IF NOT EXISTS {child} ON {part} {cols}")
                cur.execute(f"ALTER INDEX {name} ATTACH PARTITION {child}")
        return part

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in as_completed([pool.submit(build, p) for p in parts]):
            fut.result()
    log.info("indexes rebuilt in %.1fs", time.perf_counter() - started)


# ---------------------------------------------------------------------------
# Tenants, keys, rollups, verification
# ---------------------------------------------------------------------------


def _seed_tenants(conn: psycopg.Connection, n_tenants: int) -> None:
    """Create tenants and one deterministic API key each.

    Keys are derived from the tenant id so benchmarks and the README can
    address any tenant without a lookup step. SEED-ONLY: these are predictable
    by construction and must never exist outside a throwaway local database.
    """
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO metrics (key, unit) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
            DEFAULT_METRICS,
        )
        # DO NOTHING, not DO UPDATE: tenant_id 1 already exists as the demo
        # tenant created at migration time. Overwriting its public_id renamed
        # "ten_demo" to "ten_seed_0001" and made the README's quickstart example
        # return a million seeded events instead of the one the reader just
        # wrote. Seeding should add tenants, not re-identify existing ones.
        rows = [
            (i, f"ten_seed_{i:04d}", f"Seed Tenant {i}", "enterprise" if i <= 10 else "standard")
            for i in range(1, n_tenants + 1)
        ]
        cur.executemany(
            """
            INSERT INTO tenants (tenant_id, public_id, name, plan)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (tenant_id) DO NOTHING
            """,
            rows,
        )
        # Keep the identity sequence ahead of the explicit ids we just inserted,
        # otherwise the next natural INSERT collides with an existing tenant_id.
        cur.execute(
            "SELECT setval(pg_get_serial_sequence('tenants','tenant_id'), %s)", (n_tenants,)
        )

        keys = []
        for i in range(1, n_tenants + 1):
            k = seed_api_key(i)
            keys.append((i, hash_api_key(k), key_prefix(k), ["read", "write"]))
        cur.executemany(
            """
            INSERT INTO api_keys (tenant_id, key_hash, key_prefix, scopes)
            VALUES (%s, %s, %s, %s) ON CONFLICT (key_hash) DO NOTHING
            """,
            keys,
        )
    conn.commit()
    log.info("seeded %d tenants with API keys", n_tenants)


def seed_api_key(tenant_id: int) -> str:
    """Deterministic, SEED-ONLY API key for a tenant."""
    return f"usk_seed_{tenant_id:04d}_{'0' * 20}"


def _build_rollups(dsn: str, days: list[datetime], workers: int) -> None:
    """Recompute hourly rollups from the loaded events, one day at a time."""
    sql = """
        INSERT INTO usage_rollup_hourly (tenant_id, bucket_hour, metric_id,
                                         event_count, quantity_sum)
        SELECT tenant_id,
               date_trunc('hour', occurred_at) AS bucket_hour,
               metric_id,
               count(*),
               sum(quantity)
        FROM events
        WHERE occurred_at >= %(day)s AND occurred_at < %(next)s
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3
        ON CONFLICT (tenant_id, bucket_hour, metric_id) DO UPDATE
           SET event_count  = usage_rollup_hourly.event_count  + EXCLUDED.event_count,
               quantity_sum = usage_rollup_hourly.quantity_sum + EXCLUDED.quantity_sum
    """

    def one(day: datetime) -> None:
        with psycopg.connect(dsn, autocommit=False) as conn, conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off")
            cur.execute("SET work_mem = '256MB'")
            cur.execute(sql, {"day": day, "next": day + timedelta(days=1)})
            conn.commit()

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in as_completed([pool.submit(one, d) for d in days]):
            fut.result()
    log.info("rollups built in %.1fs", time.perf_counter() - started)


def _verify(dsn: str) -> bool:
    """Prove the rollup agrees with the raw events it summarises.

    Without this, "the rollup is exact" is an assertion in a README. With it, it
    is a check that ran over 50M rows.
    """
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SET max_parallel_workers_per_gather = 4")
        cur.execute("SELECT count(*)::bigint, sum(quantity)::bigint FROM events")
        raw_count, raw_qty = cur.fetchone()
        cur.execute(
            "SELECT sum(event_count)::bigint, sum(quantity_sum)::bigint FROM usage_rollup_hourly"
        )
        roll_count, roll_qty = cur.fetchone()
        cur.execute("SELECT count(*) FROM ONLY events_default")
        default_rows = cur.fetchone()[0]

    ok = raw_count == roll_count and raw_qty == roll_qty and default_rows == 0
    log.info("events:  count=%s quantity=%s", f"{raw_count:,}", f"{raw_qty:,}")
    log.info("rollups: count=%s quantity=%s", f"{roll_count:,}", f"{roll_qty:,}")
    log.info("default partition rows: %d (must be 0)", default_rows)
    log.info("VERIFY: %s", "PASS - rollups are exact" if ok else "FAIL - rollup drift")
    return ok


def _report_sizes(dsn: str) -> None:
    """Report storage broken down the way the design decisions were made.

    `pg_total_relation_size('events')` returns ~0 for a partitioned table --
    the parent holds no data, so the number has to be summed over partitions.
    Quoting the parent's size is a common way to accidentally report that 50M
    rows take no space.
    """
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            WITH parts AS (
                SELECT i.inhparent::regclass::text AS parent, c.oid
                FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
                WHERE i.inhparent IN ('events'::regclass, 'usage_rollup_hourly'::regclass,
                                      'ingest_keys'::regclass)
            )
            SELECT parent || ' heap'    AS what, pg_size_pretty(sum(pg_relation_size(oid)))
            FROM parts GROUP BY parent
            UNION ALL
            SELECT parent || ' indexes', pg_size_pretty(sum(pg_indexes_size(oid)))
            FROM parts GROUP BY parent
            UNION ALL
            SELECT 'DATABASE TOTAL', pg_size_pretty(pg_database_size(current_database()))
            ORDER BY 1
            """
        )
        for what, size in cur.fetchall():
            log.info("  %-28s %s", what, size)

        # Per-index sizes, because "the second index costs 1.4 GB" is a claim
        # that should come from the database rather than from arithmetic.
        cur.execute(
            """
            SELECT parent_idx, pg_size_pretty(sum(pg_relation_size(idx))) AS size
            FROM (
                SELECT inhparent::regclass::text AS parent_idx, inhrelid AS idx
                FROM pg_inherits
                WHERE inhparent IN ('events_tenant_time_idx'::regclass,
                                    'events_tenant_metric_time_idx'::regclass)
            ) s GROUP BY parent_idx ORDER BY 1
            """
        )
        for name, size in cur.fetchall():
            log.info("  %-28s %s", name, size)


# ---------------------------------------------------------------------------


def main() -> int:
    settings = get_settings()
    dsn = settings.admin_dsn

    total = _env_int("SEED_EVENTS", 50_000_000)
    n_tenants = _env_int("SEED_TENANTS", 500)
    n_days = _env_int("SEED_DAYS", 90)
    workers = _env_int("SEED_WORKERS", 6)
    n_metrics = len(DEFAULT_METRICS)

    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    days = [today - timedelta(days=d) for d in range(n_days, 0, -1)]
    per_day = math.ceil(total / n_days)

    log.info(
        "seeding %s events / %d tenants / %d days (~%s per day) with %d workers",
        f"{total:,}", n_tenants, n_days, f"{per_day:,}", workers,
    )

    with psycopg.connect(dsn, autocommit=False) as conn:
        _seed_tenants(conn, n_tenants)
        _drop_indexes(conn)

    # Build the chunk list up front so progress is reportable and so the work
    # queue is balanced across workers rather than per-day (days are equal size
    # here, but a resumed/partial seed would not be).
    chunks: list[tuple[datetime, int]] = []
    for day in days:
        remaining = per_day
        while remaining > 0:
            n = min(CHUNK_ROWS, remaining)
            chunks.append((day, n))
            remaining -= n

    started = time.perf_counter()
    done_rows = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [
            pool.submit(_load_chunk, dsn, day, rows, n_tenants, n_metrics)
            for day, rows in chunks
        ]
        for i, fut in enumerate(as_completed(futures), start=1):
            done_rows += fut.result()
            if i % 20 == 0 or i == len(futures):
                elapsed = time.perf_counter() - started
                log.info(
                    "  %s/%s rows (%.0f%%) %.0f rows/s",
                    f"{done_rows:,}", f"{total:,}",
                    100 * done_rows / total, done_rows / max(elapsed, 1e-9),
                )

    load_s = time.perf_counter() - started
    log.info("data loaded: %s rows in %.1fs (%.0f rows/s)", f"{done_rows:,}", load_s,
             done_rows / load_s)

    _rebuild_indexes(dsn, workers)
    _build_rollups(dsn, days, workers)

    log.info("analyzing")
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SET max_parallel_maintenance_workers = 4")
        cur.execute("ANALYZE events")
        cur.execute("ANALYZE usage_rollup_hourly")

    _report_sizes(dsn)
    ok = _verify(dsn)
    log.info("total seed time: %.1fs", time.perf_counter() - started)
    log.info("benchmark keys: tenant 1 (whale) -> %s", seed_api_key(1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
