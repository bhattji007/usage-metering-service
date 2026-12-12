"""Read path: usage summaries and raw event pages.

Every statement here is parameterised and carries an explicit
`tenant_id = %(tenant_id)s` predicate even though row-level security already
guarantees isolation. That redundancy is deliberate:

  * the explicit predicate is what lets the planner use
    (tenant_id, occurred_at DESC, event_id DESC) as an index *bound*;
  * RLS is the safety net if a future query forgets it.

Belt and braces, where the belt is also the fast path.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from app import observability as obs
from app.ingest.registry import MetricRegistry
from app.models import EventOut, EventPage, UsageBucket, UsageSummaryResponse
from app.query.cursor import Cursor, decode_cursor, encode_cursor
from app.query.planner import Granularity, QueryPlan, Source, plan_summary

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SummaryRequest:
    start: datetime
    end: datetime
    granularity: Granularity
    tz: ZoneInfo
    metrics: list[str] | None
    group_by_metric: bool


class QueryService:
    def __init__(self, db, registry: MetricRegistry, settings) -> None:
        self._db = db
        self._registry = registry
        self._settings = settings

    # -- summaries ---------------------------------------------------------

    async def summary(self, principal, req: SummaryRequest) -> UsageSummaryResponse:
        plan = plan_summary(
            start=req.start,
            end=req.end,
            granularity=req.granularity,
            tz=req.tz,
            # No property filters are exposed yet, but the planner already
            # models them so adding the feature cannot accidentally keep
            # routing to the rollup and returning wrong numbers.
            has_property_filter=False,
            max_range_days=self._settings.max_query_range_days,
        )

        metric_ids = (
            [self._registry.id_for_cached(m) for m in req.metrics] if req.metrics else None
        )
        if metric_ids is not None:
            # An unknown metric name is not an error -- it legitimately has zero
            # usage. Filtering it out here keeps the SQL simple; if every
            # requested metric is unknown the result is an empty series.
            metric_ids = [m for m in metric_ids if m is not None]
            if not metric_ids:
                return self._empty_summary(principal, req, plan)

        sql, params = (
            self._rollup_summary_sql(principal.tenant_id, req, metric_ids)
            if plan.source is Source.ROLLUP
            else self._raw_summary_sql(principal.tenant_id, req, metric_ids)
        )

        started = time.perf_counter()
        async with self._db.tenant_read(principal.tenant_id) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        elapsed = time.perf_counter() - started

        obs.query_latency.labels(endpoint="summary", source=plan.source.value).observe(elapsed)
        obs.query_source.labels(endpoint="summary", source=plan.source.value).inc()

        buckets = [
            UsageBucket(
                bucket=r["bucket"],
                metric=self._registry.name_for(r["metric_id"]) if req.group_by_metric else None,
                event_count=r["event_count"],
                quantity_sum=r["quantity_sum"] or 0,
            )
            for r in rows
        ]
        return UsageSummaryResponse(
            tenant=principal.tenant_public_id,
            start=req.start,
            end=req.end,
            granularity=req.granularity.value,
            timezone=req.tz.key,
            source=plan.source.value,
            source_reason=plan.reason,
            buckets=buckets,
        )

    def _empty_summary(self, principal, req: SummaryRequest, plan: QueryPlan):
        return UsageSummaryResponse(
            tenant=principal.tenant_public_id,
            start=req.start,
            end=req.end,
            granularity=req.granularity.value,
            timezone=req.tz.key,
            source=plan.source.value,
            source_reason="no known metrics matched the filter",
            buckets=[],
        )

    def _rollup_summary_sql(self, tenant_id: int, req: SummaryRequest, metric_ids):
        # GROUPing by a constant NULL when not grouping by metric keeps one SQL
        # shape for both cases, which means one prepared-statement plan in
        # pg_stat_statements instead of two near-identical entries.
        metric_select = "metric_id" if req.group_by_metric else "0::smallint AS metric_id"
        group_cols = "1, 2" if req.group_by_metric else "1"
        sql = f"""
            SELECT date_trunc(%(gran)s, bucket_hour, %(tz)s) AS bucket,
                   {metric_select},
                   sum(event_count)::bigint  AS event_count,
                   sum(quantity_sum)::bigint AS quantity_sum
            FROM usage_rollup_hourly
            WHERE tenant_id = %(tenant_id)s
              AND bucket_hour >= %(start)s
              AND bucket_hour <  %(end)s
              {"AND metric_id = ANY(%(metric_ids)s)" if metric_ids else ""}
            GROUP BY {group_cols}
            ORDER BY {group_cols}
        """
        return sql, {
            "gran": req.granularity.value,
            "tz": req.tz.key,
            "tenant_id": tenant_id,
            "start": req.start,
            "end": req.end,
            "metric_ids": metric_ids,
        }

    def _raw_summary_sql(self, tenant_id: int, req: SummaryRequest, metric_ids):
        metric_select = "metric_id" if req.group_by_metric else "0::smallint AS metric_id"
        group_cols = "1, 2" if req.group_by_metric else "1"
        sql = f"""
            SELECT date_trunc(%(gran)s, occurred_at, %(tz)s) AS bucket,
                   {metric_select},
                   count(*)::bigint      AS event_count,
                   sum(quantity)::bigint AS quantity_sum
            FROM events
            WHERE tenant_id = %(tenant_id)s
              AND occurred_at >= %(start)s
              AND occurred_at <  %(end)s
              {"AND metric_id = ANY(%(metric_ids)s)" if metric_ids else ""}
            GROUP BY {group_cols}
            ORDER BY {group_cols}
        """
        return sql, {
            "gran": req.granularity.value,
            "tz": req.tz.key,
            "tenant_id": tenant_id,
            "start": req.start,
            "end": req.end,
            "metric_ids": metric_ids,
        }

    # -- raw event pages ---------------------------------------------------

    async def events_page(
        self,
        principal,
        *,
        start: datetime,
        end: datetime,
        metric: str | None,
        limit: int,
        cursor_token: str | None,
    ) -> EventPage:
        cursor: Cursor | None = decode_cursor(cursor_token)
        metric_id = self._registry.id_for_cached(metric) if metric else None
        if metric and metric_id is None:
            return EventPage(events=[], next_cursor=None, has_more=False)

        where = [
            "tenant_id = %(tenant_id)s",
            "occurred_at >= %(start)s",
            "occurred_at <  %(end)s",
        ]
        params: dict = {
            "tenant_id": principal.tenant_id,
            "start": start,
            "end": end,
            # limit + 1 is how has_more is determined without a second COUNT(*)
            # query, which on a large tenant would cost more than the page.
            "limit": limit + 1,
        }
        if metric_id is not None:
            where.append("metric_id = %(metric_id)s")
            params["metric_id"] = metric_id
        if cursor is not None:
            # Row-value comparison, not "occurred_at < x OR (= x AND id < y)".
            # The tuple form maps directly onto the composite index's ordering,
            # so Postgres can use it as a starting bound for the scan. The OR
            # form cannot be used as a bound and degenerates into a filter.
            where.append("(occurred_at, event_id) < (%(cursor_ts)s, %(cursor_id)s)")
            params["cursor_ts"] = cursor.occurred_at
            params["cursor_id"] = cursor.event_id

        sql = f"""
            SELECT event_id, metric_id, occurred_at, received_at, quantity, properties
            FROM events
            WHERE {" AND ".join(where)}
            ORDER BY occurred_at DESC, event_id DESC
            LIMIT %(limit)s
        """

        started = time.perf_counter()
        async with self._db.tenant_read(principal.tenant_id) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        obs.query_latency.labels(endpoint="events", source="raw").observe(
            time.perf_counter() - started
        )
        obs.query_source.labels(endpoint="events", source="raw").inc()

        has_more = len(rows) > limit
        rows = rows[:limit]
        events = [
            EventOut(
                event_id=r["event_id"],
                metric=self._registry.name_for(r["metric_id"]),
                occurred_at=r["occurred_at"],
                received_at=r["received_at"],
                quantity=r["quantity"],
                properties=r["properties"],
            )
            for r in rows
        ]
        next_cursor = (
            encode_cursor(
                Cursor(occurred_at=rows[-1]["occurred_at"], event_id=rows[-1]["event_id"])
            )
            if has_more and rows
            else None
        )
        return EventPage(events=events, next_cursor=next_cursor, has_more=has_more)
