-- ===========================================================================
-- 0005: Row-Level Security + role separation.
--
-- Tenant isolation in a multi-tenant system cannot rest on "every query
-- remembers to add WHERE tenant_id = ?". That is one forgotten clause away from
-- a cross-tenant data leak, and it is the single most common serious bug in
-- multi-tenant SaaS. So there are two independent layers here:
--
--   Layer 1 (application): every query is written with an explicit tenant
--                          predicate, derived from the API key, never from
--                          anything the caller can set.
--   Layer 2 (database):    RLS makes the database refuse to return another
--                          tenant's rows even if layer 1 has a bug.
--
-- The two roles exist because the two halves of the system genuinely need
-- different privileges:
--
--   usage_app     - the READ path. RLS enforced. Cannot see api_keys at all.
--                   Every statement runs inside a transaction that has done
--                   SET LOCAL app.tenant_id = '<id>' first.
--   usage_ingest  - the WRITE/auth path. BYPASSRLS, because a single COPY batch
--                   intentionally carries events for many tenants at once and
--                   because resolving an API key must happen *before* a tenant
--                   is known. It has no SELECT on events at all, so a bug here
--                   cannot read tenant data either.
--
-- Neither role owns the tables (the migration role does), so RLS applies to
-- both without needing FORCE ROW LEVEL SECURITY.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- The tenant resolver.
--
-- STABLE  -> the planner may evaluate it once per query and treat the result as
--            a constant for that execution, so `tenant_id = current_tenant_id()`
--            is usable as an index scan key rather than a per-row filter. A
--            VOLATILE function here would force a filter on every row and
--            quietly destroy the index strategy for the whole service.
-- PARALLEL SAFE -> lets RLS-filtered queries still use parallel workers.
--
-- The `true` second argument to current_setting makes a *missing* setting
-- return NULL instead of raising. Combined with the policies below (which
-- compare tenant_id = NULL => NULL => row filtered out), the system fails
-- CLOSED: a code path that forgets to set the tenant returns zero rows rather
-- than every row.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION current_tenant_id()
RETURNS integer
LANGUAGE sql
STABLE
PARALLEL SAFE
AS $$
    SELECT nullif(current_setting('app.tenant_id', true), '')::integer
$$;

COMMENT ON FUNCTION current_tenant_id() IS
    'Reads the per-transaction tenant scope set by SET LOCAL app.tenant_id. '
    'Returns NULL when unset so RLS policies fail closed.';


ALTER TABLE events               ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_rollup_hourly  ENABLE ROW LEVEL SECURITY;

-- Policies are defined on the partitioned parents; Postgres applies them to
-- every partition, including partitions created in the future. There is no way
-- to add a partition that accidentally ships without isolation.
CREATE POLICY events_tenant_read ON events
    FOR SELECT TO usage_app
    USING (tenant_id = current_tenant_id());

CREATE POLICY rollup_tenant_read ON usage_rollup_hourly
    FOR SELECT TO usage_app
    USING (tenant_id = current_tenant_id());


-- ---------------------------------------------------------------------------
-- Grants. Least privilege, stated explicitly rather than inherited from PUBLIC.
-- ---------------------------------------------------------------------------
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

GRANT USAGE ON SCHEMA public TO usage_app, usage_ingest;

-- READ role: select only, and only on the two tenant-scoped fact tables plus
-- the metric name lookup. Note the absence of api_keys and tenants.
GRANT SELECT ON events, usage_rollup_hourly, metrics TO usage_app;

-- WRITE role: writes facts, claims idempotency keys, maintains rollups,
-- resolves API keys.
--
-- Note what is absent: INSERT on events but NO SELECT. The ingest path never
-- reads tenant history, so a bug or injection on the write path cannot
-- exfiltrate events -- not because it is filtered, but because the privilege
-- does not exist.
GRANT INSERT                     ON events              TO usage_ingest;
GRANT INSERT, SELECT, UPDATE     ON usage_rollup_hourly TO usage_ingest;
GRANT INSERT, SELECT, DELETE     ON ingest_keys         TO usage_ingest;
GRANT SELECT, INSERT             ON metrics             TO usage_ingest;
GRANT SELECT                     ON tenants, api_keys   TO usage_ingest;

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO usage_ingest;

-- SELECT on usage_rollup_hourly is NOT redundant with UPDATE, and the reason is
-- easy to get wrong: the rollup upsert's SET clause is
--     event_count = r.event_count + EXCLUDED.event_count
-- which *reads* r.event_count. ON CONFLICT DO UPDATE therefore requires SELECT
-- on every column referenced in SET or WHERE, and without it the whole ingest
-- flush fails with "permission denied for table usage_rollup_hourly".
--
-- The rollup holds only aggregates, never per-event detail, so this grant is a
-- much smaller concession than SELECT on events would be.

GRANT EXECUTE ON FUNCTION ensure_events_partition(date)          TO usage_ingest;
GRANT EXECUTE ON FUNCTION ensure_events_partitions(date, date)   TO usage_ingest;
GRANT EXECUTE ON FUNCTION ensure_rollup_partition(date)          TO usage_ingest;
GRANT EXECUTE ON FUNCTION ensure_rollup_partitions(date, date)   TO usage_ingest;
GRANT EXECUTE ON FUNCTION sweep_ingest_keys(interval, integer)   TO usage_ingest;
GRANT EXECUTE ON FUNCTION current_tenant_id()                    TO usage_app, usage_ingest;

-- ---------------------------------------------------------------------------
-- Health probe for the default partition.
--
-- /health/ready must verify that events_default is empty (anything in it means
-- a write landed on a day with no partition). Doing that with a plain
-- `SELECT count(*) FROM events_default` would require granting the ingest role
-- SELECT on a partition of events -- and because privileges on a partition are
-- checked independently of the parent, that grant would also let the write path
-- read a day's worth of raw tenant events. For a health check. That is a bad
-- trade.
--
-- SECURITY DEFINER runs the count as the table owner and returns a single
-- integer, so the caller gains the answer and no new read access.
-- `search_path` is pinned because a SECURITY DEFINER function with a mutable
-- search_path is a textbook privilege-escalation vector: a caller who can
-- create objects could shadow `events_default` and have it executed as the
-- owner.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION default_partition_rows()
RETURNS bigint
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT count(*) FROM ONLY public.events_default
$$;

REVOKE EXECUTE ON FUNCTION default_partition_rows() FROM PUBLIC;
GRANT  EXECUTE ON FUNCTION default_partition_rows() TO usage_ingest;

-- Future partitions inherit grants from the parent automatically for
-- partitioned tables, so no DEFAULT PRIVILEGES juggling is required.
