-- ===========================================================================
-- 0003: Pre-aggregated hourly rollups.
--
-- This table is the single biggest reason the read API is fast, and it is the
-- part of the design that actually scales with data volume rather than against
-- it.
--
-- The problem it solves:
--   Seeded traffic is Zipfian -- the largest tenant owns roughly 8-10% of all
--   events (~4-5M rows at the 50M seed). "Show me last quarter's usage" for
--   that tenant means aggregating millions of rows across 90 partitions. Even
--   with a perfect index that is hundreds of milliseconds to seconds, and it
--   gets linearly worse every day the product stays alive.
--
--   The rollup makes that query's cost proportional to the ANSWER size
--   (buckets x metrics), not to the INPUT size (events). A 90-day summary for
--   the biggest tenant reads ~26k rollup rows whether that tenant sent 5M
--   events or 5B.
--
-- How it stays correct:
--   The rollup delta is upserted in the SAME TRANSACTION as the COPY of the
--   events it summarises (see app/ingest/writer.py). There is no lag, no
--   watermark, no "eventually consistent" caveat: if an event is readable in
--   `events`, its contribution is already in the rollup, and if the transaction
--   aborts, neither exists. Reads never have to union raw + rollup.
--
-- What that costs, honestly:
--   Concurrent ingest batches touching the same (tenant, metric, hour) row
--   serialise on that row lock. That is the first thing to break at 10x -- see
--   "Breaking points" in README.md and the delta-table evolution sketched in
--   docs/DESIGN.md.
--
-- Why hourly and not daily:
--   Hourly is the finest granularity any API consumer asks for in aggregate
--   form, and daily/monthly are derived from it by summing 24 or ~720 rows --
--   trivially cheap. Storing daily instead would make hourly impossible;
--   storing minute-level would multiply rollup rows by 60 for a granularity
--   nobody bills on. Sub-hour questions fall through to raw events.
-- ===========================================================================

CREATE TABLE usage_rollup_hourly (
    tenant_id    integer     NOT NULL,
    bucket_hour  timestamptz NOT NULL,
    metric_id    smallint    NOT NULL,

    event_count  bigint      NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    quantity_sum bigint      NOT NULL DEFAULT 0 CHECK (quantity_sum >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now(),

    -- Column order is the access pattern, again:
    --   tenant_id   = equality (always known, from the API key)
    --   bucket_hour = range    (the time window)
    --   metric_id   = equality or absent
    -- so "tenant X between A and B" is one contiguous index range, and the rows
    -- come back already ordered by time -- no sort node in the plan.
    PRIMARY KEY (tenant_id, bucket_hour, metric_id)
) PARTITION BY RANGE (bucket_hour);

COMMENT ON TABLE usage_rollup_hourly IS
    'Exact (not approximate, not lagging) hourly pre-aggregation of events, '
    'maintained transactionally by the ingest writer.';

CREATE TABLE usage_rollup_hourly_default PARTITION OF usage_rollup_hourly DEFAULT;

-- Monthly partitions here, not daily. The rollup is ~3 orders of magnitude
-- smaller than events, so daily partitions would buy nothing but catalog bloat
-- and planning overhead; monthly still gives O(1) retention.
CREATE OR REPLACE FUNCTION ensure_rollup_partition(p_month date)
RETURNS text
LANGUAGE plpgsql
AS $$
DECLARE
    start_month date := date_trunc('month', p_month)::date;
    part_name   text := format('usage_rollup_hourly_%s', to_char(start_month, 'YYYYMM'));
BEGIN
    IF to_regclass(part_name) IS NOT NULL THEN
        RETURN part_name;
    END IF;

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF usage_rollup_hourly '
        'FOR VALUES FROM (%L) TO (%L)',
        part_name, start_month, start_month + interval '1 month'
    );

    -- Rollup rows are updated in place repeatedly (every ingest batch in that
    -- hour bumps the counters). fillfactor < 100 leaves free space on the page
    -- so those updates can be HOT updates: the new tuple version stays on the
    -- same page and the PRIMARY KEY index does not need a new entry. Without
    -- this, a hot hour's index bloats fast.
    EXECUTE format('ALTER TABLE %I SET (fillfactor = 70, '
                   'autovacuum_vacuum_scale_factor = 0.02)', part_name);

    RETURN part_name;
END;
$$;

CREATE OR REPLACE FUNCTION ensure_rollup_partitions(p_from date, p_to date)
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
    m date;
    n integer := 0;
BEGIN
    FOR m IN
        SELECT generate_series(date_trunc('month', p_from::timestamptz),
                               date_trunc('month', p_to::timestamptz),
                               interval '1 month')::date
    LOOP
        PERFORM ensure_rollup_partition(m);
        n := n + 1;
    END LOOP;
    RETURN n;
END;
$$;
