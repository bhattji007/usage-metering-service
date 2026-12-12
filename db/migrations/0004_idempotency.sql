-- ===========================================================================
-- 0004: Idempotency keys for at-most-once ingest.
--
-- The problem: clients retry. A POST /v1/events that times out after the
-- transaction committed will be retried, and without dedup the tenant is
-- billed twice. "Exactly once" over an unreliable network is not achievable;
-- "at least once delivery + idempotent write" is, and that is what this is.
--
-- WHY A SEPARATE TABLE INSTEAD OF A UNIQUE INDEX ON events
--   The obvious design is UNIQUE (tenant_id, idempotency_key) on events and
--   INSERT ... ON CONFLICT DO NOTHING. Three reasons that is the wrong call
--   here:
--
--   1. A unique index on a partitioned table MUST contain the partition key.
--      So it becomes UNIQUE (tenant_id, idem_key, occurred_at) -- which only
--      enforces uniqueness *within a partition*. The same retry arriving with a
--      different occurred_at, or after a partition boundary, is not caught.
--      The constraint would look like it works and quietly not.
--
--   2. It would add a ~50M-entry index (~2.5 GB measured) covering ALL history,
--      when duplicates can only arrive within seconds-to-hours of the original.
--      We would be paying 90 days of index to protect a 24-hour window.
--
--   3. ON CONFLICT is incompatible with COPY, and COPY is what makes ingest
--      fast (see docs/BENCHMARKS.md: ~7x over multi-row INSERT). Keeping dedup
--      out of the events write means the events write can stay a pure COPY.
--
-- THE DESIGN
--   A small, bounded side table holding only keys seen inside the dedup window
--   (default 24h, configurable). The ingest writer claims keys here first; only
--   keys that were actually claimed proceed into the COPY. Both steps run in
--   one transaction, so a crash between them cannot lose or double-count.
--
--   Dedup is OPT-IN per event: events without an idempotency_key skip this
--   table entirely. That keeps the table proportional to the number of clients
--   that actually care about retries, not to total ingest.
--
-- SIZING (the honest version)
--   rows = ingest_rate_with_keys x window_seconds.
--   At 5k eps with 100% key usage and a 24h window that is 432M rows -- which
--   does NOT fit this design. That is a real breaking point and it is listed as
--   such in the README; the fix is to shrink the window (minutes, not hours) or
--   move dedup to a TTL store like Redis. The default 24h window is sized for
--   the demo's throughput, not for 5k eps.
-- ===========================================================================

CREATE TABLE ingest_keys (
    tenant_id  integer     NOT NULL,

    -- BLAKE2b-128 digest of the client's idempotency key string.
    -- Fixed 16 bytes instead of up to 255 bytes of text: the index is dense and
    -- fixed-width, and comparisons are a memcmp rather than a collation-aware
    -- string compare. Collision risk at 128 bits is ~1e-15 even at 1e12 keys,
    -- which is far below the probability of the duplicate-billing event it
    -- protects against.
    idem_hash  bytea       NOT NULL,

    seen_at    timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (tenant_id, idem_hash)
) PARTITION BY HASH (tenant_id);

COMMENT ON TABLE ingest_keys IS
    'Bounded-window idempotency ledger. HASH partitioned by tenant_id so that '
    'uniqueness is still globally correct (tenant_id is in the key) while write '
    'contention and index depth are spread across partitions.';

-- HASH, not RANGE-on-time, and that is the subtle part:
-- range-partitioning this table by seen_at would place a retry that crosses a
-- partition boundary into a different partition from the original, where the
-- unique index cannot see it -- silently breaking dedup exactly at midnight.
-- Hashing on tenant_id keeps every key for a tenant in one partition, so
-- PRIMARY KEY (tenant_id, idem_hash) is a true global constraint.
-- 16 partitions spreads lock/page contention across the hot tenants.
DO $$
DECLARE i integer;
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE ingest_keys_p%s PARTITION OF ingest_keys '
            'FOR VALUES WITH (MODULUS 16, REMAINDER %s)', i, i
        );
        -- This table is delete-heavy by design (TTL sweep), so it accumulates
        -- dead tuples. Vacuum it far more aggressively than the default.
        EXECUTE format(
            'ALTER TABLE ingest_keys_p%s SET ('
            'autovacuum_vacuum_scale_factor = 0.01, '
            'autovacuum_vacuum_cost_delay = 0, '
            'fillfactor = 85)', i
        );
    END LOOP;
END;
$$;

-- Supports the TTL sweep. Partial/BRIN would be tempting, but the sweep deletes
-- by time across the whole table and a plain btree on seen_at is what makes
-- "delete the oldest N" a cheap ordered scan.
CREATE INDEX ingest_keys_seen_at_idx ON ingest_keys (seen_at);

-- Bounded, chunked TTL sweep.
-- Chunked on purpose: one unbounded DELETE of millions of rows holds a long
-- transaction, blocks vacuum from reclaiming anything else, and generates a WAL
-- spike that stalls ingest. Deleting in bounded batches keeps each transaction
-- short and lets autovacuum keep up.
CREATE OR REPLACE FUNCTION sweep_ingest_keys(p_older_than interval, p_limit integer DEFAULT 50000)
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
    deleted integer;
BEGIN
    WITH doomed AS (
        SELECT tenant_id, idem_hash
        FROM ingest_keys
        WHERE seen_at < now() - p_older_than
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED      -- never block a concurrent ingest claim
    )
    DELETE FROM ingest_keys k
    USING doomed d
    WHERE k.tenant_id = d.tenant_id AND k.idem_hash = d.idem_hash;

    GET DIAGNOSTICS deleted = ROW_COUNT;
    RETURN deleted;
END;
$$;
