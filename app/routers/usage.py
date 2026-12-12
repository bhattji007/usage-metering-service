"""Read endpoints."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from app.auth import Principal, require_read
from app.models import ErrorResponse, EventPage, MetricOut, UsageSummaryResponse
from app.query.cursor import InvalidCursorError
from app.query.planner import Granularity, QueryRangeError
from app.query.service import SummaryRequest

router = APIRouter(prefix="/v1/usage", tags=["usage"])

_ERRORS = {422: {"model": ErrorResponse, "description": "Invalid range, cursor or timezone"}}


def _tz(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"unknown timezone {name!r}",
        ) from exc


@router.get(
    "/summary",
    response_model=UsageSummaryResponse,
    responses=_ERRORS,
    summary="Aggregated usage over a time range",
    description=(
        "Served from pre-aggregated hourly rollups when that is provably exact, "
        "and from raw events otherwise. The chosen source and the reason are "
        "returned in the response so the cost of a query is never a mystery.\n\n"
        "Ranges are half-open: [start, end)."
    ),
)
async def get_summary(
    request: Request,
    start: datetime = Query(description="Inclusive lower bound (ISO 8601)"),
    end: datetime = Query(description="Exclusive upper bound (ISO 8601)"),
    granularity: Granularity = Query(default=Granularity.DAY),
    timezone: str = Query(
        default="UTC",
        description=(
            "IANA zone for calendar bucketing. Zones with a non-whole-hour UTC "
            "offset (e.g. Asia/Kolkata) cannot be answered from hourly rollups "
            "and transparently fall through to raw events."
        ),
    ),
    metric: list[str] | None = Query(default=None, description="Repeatable metric filter"),
    group_by_metric: bool = Query(default=False),
    principal: Principal = Depends(require_read),
) -> UsageSummaryResponse:
    service = request.app.state.query_service
    try:
        return await service.summary(
            principal,
            SummaryRequest(
                start=start,
                end=end,
                granularity=granularity,
                tz=_tz(timezone),
                metrics=metric,
                group_by_metric=group_by_metric,
            ),
        )
    except QueryRangeError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc


@router.get(
    "/events",
    response_model=EventPage,
    responses=_ERRORS,
    summary="Raw events, newest first, keyset paginated",
    description=(
        "Pagination is keyset-based: pass the returned `next_cursor` back as "
        "`?cursor=`. Page cost is constant regardless of depth, unlike OFFSET."
    ),
)
async def get_events(
    request: Request,
    start: datetime = Query(),
    end: datetime = Query(),
    metric: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
    cursor: str | None = Query(default=None),
    principal: Principal = Depends(require_read),
) -> EventPage:
    if end <= start:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="end must be after start (the range is half-open [start, end))",
        )
    service = request.app.state.query_service
    try:
        return await service.events_page(
            principal, start=start, end=end, metric=metric, limit=limit, cursor_token=cursor
        )
    except InvalidCursorError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc


@router.get(
    "/metrics",
    response_model=list[MetricOut],
    summary="Metric registry",
    description="Metric names and their base units. Note: NOT the Prometheus "
    "endpoint, which is /metrics at the root.",
)
async def get_metric_registry(
    request: Request,
    principal: Principal = Depends(require_read),
) -> list[MetricOut]:
    registry = request.app.state.registry
    async with request.app.state.db.write() as conn, conn.cursor() as cur:
        await cur.execute("SELECT key, unit FROM metrics ORDER BY key")
        rows = await cur.fetchall()
    _ = registry
    return [MetricOut(key=r["key"], unit=r["unit"]) for r in rows]
