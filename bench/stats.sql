-- ===========================================================================
-- Storage, index and query statistics.  Run with:  make stats
--
-- These are the numbers quoted in docs/BENCHMARKS.md. They come from the
-- database rather than from estimation, and re-running this file after any
-- change is how a claim in the README stays true.
-- ===========================================================================

\pset pager off

\echo '=== Row counts ==========================================='
SELECT 'events'              AS table, count(*) FROM events
UNION ALL SELECT 'rollup rows', count(*) FROM usage_rollup_hourly
UNION ALL SELECT 'tenants',     count(*) FROM tenants
UNION ALL SELECT 'metrics',     count(*) FROM metrics
UNION ALL SELECT 'ingest_keys', count(*) FROM ingest_keys;

\echo ''
\echo '=== Storage breakdown ===================================='
-- NOTE: pg_total_relation_size on a partitioned PARENT returns ~0 because the
-- parent holds no rows. Sizes must be summed over partitions or you will
-- cheerfully report that 50M events occupy no space.
WITH parts AS (
    SELECT i.inhparent::regclass::text AS parent, c.oid, c.relname
    FROM pg_class c
    JOIN pg_inherits i ON i.inhrelid = c.oid
    WHERE i.inhparent IN ('events'::regclass,
                          'usage_rollup_hourly'::regclass,
                          'ingest_keys'::regclass)
)
SELECT parent,
       count(*)                                        AS partitions,
       pg_size_pretty(sum(pg_relation_size(oid)))      AS heap,
       pg_size_pretty(sum(pg_indexes_size(oid)))       AS indexes,
       pg_size_pretty(sum(pg_total_relation_size(oid))) AS total
FROM parts
GROUP BY parent
ORDER BY sum(pg_total_relation_size(oid)) DESC;

\echo ''
\echo '=== Per-index cost ======================================='
-- Each index must justify its storage with a query shape that needs it.
SELECT inhparent::regclass::text                        AS index_name,
       count(*)                                         AS partition_indexes,
       pg_size_pretty(sum(pg_relation_size(inhrelid)))  AS size
FROM pg_inherits
WHERE inhparent IN ('events_tenant_time_idx'::regclass,
                    'events_tenant_metric_time_idx'::regclass)
GROUP BY 1
ORDER BY 1;

\echo ''
\echo '=== Bytes per row ========================================'
SELECT
    (SELECT count(*) FROM events) AS rows,
    pg_size_pretty((SELECT sum(pg_relation_size(c.oid))
                    FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
                    WHERE i.inhparent = 'events'::regclass)) AS heap,
    round((SELECT sum(pg_relation_size(c.oid))
           FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
           WHERE i.inhparent = 'events'::regclass)::numeric
          / NULLIF((SELECT count(*) FROM events), 0), 1) AS heap_bytes_per_row,
    round((SELECT sum(pg_indexes_size(c.oid))
           FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
           WHERE i.inhparent = 'events'::regclass)::numeric
          / NULLIF((SELECT count(*) FROM events), 0), 1) AS index_bytes_per_row;

\echo ''
\echo '=== Tenant skew (top 10) ================================='
-- Proof the dataset is Zipfian rather than uniform. A uniform dataset makes
-- every benchmark look good and tells you nothing about the whale tenant.
SELECT tenant_id,
       sum(event_count)                                             AS events,
       round(100.0 * sum(event_count) / sum(sum(event_count)) OVER (), 2) AS pct
FROM usage_rollup_hourly
GROUP BY tenant_id
ORDER BY events DESC
LIMIT 10;

\echo ''
\echo '=== Partition pruning sanity ============================='
SELECT count(*) AS event_partitions
FROM pg_inherits WHERE inhparent = 'events'::regclass;

SELECT count(*) AS rows_in_default_partition FROM ONLY events_default;

\echo ''
\echo '=== Rollup exactness ====================================='
-- The property the whole read path depends on.
SELECT (SELECT count(*)      FROM events)              AS raw_count,
       (SELECT sum(event_count)  FROM usage_rollup_hourly) AS rollup_count,
       (SELECT sum(quantity)::bigint FROM events)      AS raw_quantity,
       (SELECT sum(quantity_sum) FROM usage_rollup_hourly) AS rollup_quantity;

\echo ''
\echo '=== Top queries by total execution time =================='
SELECT round(total_exec_time)::bigint                   AS total_ms,
       calls,
       round(mean_exec_time::numeric, 3)                AS mean_ms,
       round((100 * shared_blks_hit::numeric
              / NULLIF(shared_blks_hit + shared_blks_read, 0)), 1) AS cache_hit_pct,
       left(regexp_replace(query, '\s+', ' ', 'g'), 100) AS query
FROM pg_stat_statements
WHERE query NOT ILIKE '%pg_stat_statements%'
ORDER BY total_exec_time DESC
LIMIT 15;

\echo ''
\echo '=== Cache hit ratio & checkpoint behaviour ==============='
SELECT round(100.0 * sum(heap_blks_hit)
             / NULLIF(sum(heap_blks_hit) + sum(heap_blks_read), 0), 2) AS heap_cache_hit_pct
FROM pg_statio_user_tables;

-- Checkpoints that are mostly 'requested' rather than 'timed' mean max_wal_size
-- is too small and the database is checkpointing under pressure, which shows up
-- as periodic ingest latency spikes.
SELECT num_timed, num_requested, write_time, sync_time, buffers_written
FROM pg_stat_checkpointer;
