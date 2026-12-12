"""Liveness, readiness and Prometheus scrape endpoints.

Liveness and readiness are genuinely different signals and conflating them is a
classic way to cause an outage:

  /health/live   - "this process is not wedged". Must not touch the database.
                   If it did, a database blip would make the orchestrator kill
                   every healthy API pod at once, turning a recoverable
                   database incident into a total outage.

  /health/ready  - "this process can serve traffic right now". Does touch the
                   database, so an instance that lost its pool is pulled out of
                   the load balancer without being killed.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import observability as obs

log = logging.getLogger(__name__)
router = APIRouter(tags=["ops"])


@router.get("/health/live", summary="Process liveness (no I/O)")
async def live() -> dict:
    return {"status": "ok"}


@router.get("/health/ready", summary="Readiness: database reachable + writer running")
async def ready(request: Request, response: Response) -> dict:
    state = request.app.state
    db_ok = await state.db.healthy()

    # events_default must stay empty. A non-zero count means a write landed on a
    # day with no partition, which is silent data-placement corruption: the rows
    # are readable but retention and pruning will not see them correctly.
    # Answered by a SECURITY DEFINER function so the probe does not require
    # granting the write role SELECT on a partition of events.
    default_rows = None
    try:
        async with state.db.write() as conn, conn.cursor() as cur:
            await cur.execute("SELECT default_partition_rows() AS n")
            default_rows = (await cur.fetchone())["n"]
            obs.default_partition_rows.set(default_rows)
    except Exception:  # noqa: BLE001 - diagnostics must not break the probe
        log.exception("default partition probe failed")

    healthy = db_ok and default_rows == 0
    if not healthy:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "ok" if healthy else "degraded",
        "database": "ok" if db_ok else "unreachable",
        "default_partition_rows": default_rows,
        "ingest": state.writer.stats.as_dict(),
    }


@router.get("/metrics", summary="Prometheus metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
