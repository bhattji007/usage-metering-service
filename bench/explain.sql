-- ===========================================================================
-- EXPLAIN (ANALYZE, BUFFERS) for every query shape the API can produce.
--
-- Run with:  make explain
--
-- Latency numbers alone do not tell you *why* something is fast -- a query can
-- be fast because it is well-planned or because the data happened to be in
-- cache. These plans are the evidence behind the claims in docs/BENCHMARKS.md:
-- which index was used, how many partitions survived pruning, whether a sort
-- was needed, and how many buffers were actually touched.
--
-- Everything runs as the owner (no RLS filter) so the plans show the index
-- behaviour cleanly; the RLS predicate adds an equivalent, index-compatible
-- condition on the same column.
-- ===========================================================================

\timing on
\pset pager off

SET max_parallel_workers_per_gather = 4;
SET jit = off;

\echo '============================================================'
\echo 'Dataset shape'
\echo '============================================================'

SELECT count(*) AS total_events FROM events;

SELECT tenant_id,
       count(*) AS events,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct_of_total
FROM events
GROUP BY tenant_id
ORDER BY events DESC
LIMIT 10;

\echo ''
\echo '============================================================'
\echo 'Q1  Rollup: 30-day daily summary, grouped by metric (whale tenant)'
\echo '    The dashboard default. Cost should scale with BUCKETS, not events.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT date_trunc('day', bucket_hour, 'UTC') AS bucket,
       metric_id,
       sum(event_count)::bigint  AS event_count,
       sum(quantity_sum)::bigint AS quantity_sum
FROM usage_rollup_hourly
WHERE tenant_id = 1
  AND bucket_hour >= now() - interval '30 days'
  AND bucket_hour <  now()
GROUP BY 1, 2
ORDER BY 1, 2;

\echo ''
\echo '============================================================'
\echo 'Q2  SAME ANSWER FROM RAW EVENTS -- the rollup''s justification.'
\echo '    Compare total runtime and buffers read against Q1.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT date_trunc('day', occurred_at, 'UTC') AS bucket,
       metric_id,
       count(*)::bigint      AS event_count,
       sum(quantity)::bigint AS quantity_sum
FROM events
WHERE tenant_id = 1
  AND occurred_at >= now() - interval '30 days'
  AND occurred_at <  now()
GROUP BY 1, 2
ORDER BY 1, 2;

\echo ''
\echo '============================================================'
\echo 'Q3  Rollup: full 90-day quarter, monthly buckets (billing run)'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT date_trunc('month', bucket_hour, 'UTC') AS bucket,
       metric_id,
       sum(event_count)::bigint,
       sum(quantity_sum)::bigint
FROM usage_rollup_hourly
WHERE tenant_id = 1
  AND bucket_hour >= now() - interval '90 days'
  AND bucket_hour <  now()
GROUP BY 1, 2
ORDER BY 1, 2;

\echo ''
\echo '============================================================'
\echo 'Q4  Keyset page 1: raw events, newest first'
\echo '    Expect: Index Scan on events_tenant_time_idx, no Sort node,'
\echo '    and pruning to only the partitions inside the range.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT event_id, metric_id, occurred_at, received_at, quantity, properties
FROM events
WHERE tenant_id = 1
  AND occurred_at >= now() - interval '7 days'
  AND occurred_at <  now()
ORDER BY occurred_at DESC, event_id DESC
LIMIT 100;

\echo ''
\echo '============================================================'
\echo 'Q5  Keyset page DEEP (simulating page ~5000) -- same cost as page 1.'
\echo '    This is the claim OFFSET pagination cannot make.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT event_id, metric_id, occurred_at, quantity
FROM events
WHERE tenant_id = 1
  AND occurred_at >= now() - interval '7 days'
  AND occurred_at <  now()
  AND (occurred_at, event_id) < (now() - interval '3 days', 9223372036854775807)
ORDER BY occurred_at DESC, event_id DESC
LIMIT 100;

\echo ''
\echo '============================================================'
\echo 'Q6  OFFSET pagination at the same depth -- the anti-pattern, measured.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT event_id, metric_id, occurred_at, quantity
FROM events
WHERE tenant_id = 1
  AND occurred_at >= now() - interval '7 days'
  AND occurred_at <  now()
ORDER BY occurred_at DESC, event_id DESC
LIMIT 100 OFFSET 500000;

\echo ''
\echo '============================================================'
\echo 'Q7  Metric-filtered raw lookup -- justifies the SECOND index.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT event_id, occurred_at, quantity
FROM events
WHERE tenant_id = 1
  AND metric_id = 4
  AND occurred_at >= now() - interval '7 days'
  AND occurred_at <  now()
ORDER BY occurred_at DESC
LIMIT 100;

\echo ''
\echo '============================================================'
\echo 'Q8  Partition pruning proof: a 1-day window must touch 1-2 partitions'
\echo '    out of ~100, not all of them.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON, SUMMARY ON)
SELECT count(*)
FROM events
WHERE tenant_id = 1
  AND occurred_at >= date_trunc('day', now() - interval '3 days')
  AND occurred_at <  date_trunc('day', now() - interval '2 days');

\echo ''
\echo '============================================================'
\echo 'Q9  A small tenant: the same dashboard query on thin data.'
\echo '============================================================'

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)
SELECT date_trunc('day', bucket_hour, 'UTC') AS bucket,
       sum(event_count)::bigint
FROM usage_rollup_hourly
WHERE tenant_id = 450
  AND bucket_hour >= now() - interval '30 days'
  AND bucket_hour <  now()
GROUP BY 1
ORDER BY 1;
