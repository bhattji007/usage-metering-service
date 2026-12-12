"""Application wiring.

Everything that needs a connection pool, a background task or a warm cache is
created in `lifespan` and torn down in reverse order. Nothing is constructed at
import time, so the module can be imported by tests and tooling without opening
sockets.
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import ORJSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import observability as obs
from app.auth import ApiKeyAuthenticator
from app.config import get_settings
from app.db import Database
from app.ingest.registry import MetricRegistry
from app.ingest.service import IngestService
from app.ingest.writer import IngestWriter
from app.maintenance import MaintenanceRunner
from app.query.service import QueryService
from app.routers import events, health, usage

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    db = Database(settings)
    await db.open()

    registry = MetricRegistry(db)
    await registry.load()

    writer = IngestWriter(db, settings)
    await writer.start()

    maintenance = MaintenanceRunner(db, settings)
    # Run once synchronously before accepting traffic: a worker must never be
    # marked ready while today's partition might be missing.
    await maintenance.ensure_partitions_now()
    await maintenance.start()

    app.state.settings = settings
    app.state.db = db
    app.state.registry = registry
    app.state.writer = writer
    app.state.authenticator = ApiKeyAuthenticator(db)
    app.state.ingest_service = IngestService(writer, registry, settings)
    app.state.query_service = QueryService(db, registry, settings)
    app.state.maintenance = maintenance

    log.info("%s ready", settings.service_name)
    try:
        yield
    finally:
        # Reverse order, and the writer first: it must drain its queue while the
        # pools are still open, otherwise accepted-but-unflushed events are lost
        # on every deploy.
        await maintenance.stop()
        await writer.stop()
        await db.close()
        log.info("shutdown complete")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Usage Metering API",
        version="1.0.0",
        description=(
            "Multi-tenant usage event ingestion and querying.\n\n"
            "Authenticate with `Authorization: Bearer <api key>`. The tenant is "
            "always derived from the key; there is no tenant parameter anywhere "
            "in the API, by design."
        ),
        lifespan=lifespan,
        # orjson is ~2-4x faster than the stdlib encoder and handles datetimes
        # natively. On a summary response with thousands of buckets, JSON
        # encoding is a measurable share of the request.
        default_response_class=ORJSONResponse,
    )

    app.include_router(health.router)
    app.include_router(events.router)
    app.include_router(usage.router)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        started = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            # The *route template* is the label, never the raw path. Labelling
            # with the raw path would create a new Prometheus time series per
            # distinct URL and grow cardinality without bound until the scrape
            # itself becomes the outage. `request.scope["route"]` is only
            # populated after routing, so unmatched requests get a fixed label
            # rather than their (attacker-controlled) path.
            route = request.scope.get("route")
            label = getattr(route, "path", "unmatched")
            elapsed = time.perf_counter() - started
            obs.http_latency.labels(method=request.method, route=label).observe(elapsed)
            obs.http_requests.labels(
                method=request.method, route=label, status=str(status_code)
            ).inc()

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        return ORJSONResponse(
            status_code=exc.status_code,
            content={"error": _error_slug(exc.status_code), "detail": str(exc.detail)},
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request: Request, exc: RequestValidationError):
        # FastAPI's default 422 body is a bare `{"detail": [...]}` list, which
        # is a different shape from every other error this API returns. Clients
        # should not need two parsers for errors, so pydantic's structured
        # errors are flattened into the same {error, detail} envelope.
        problems = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'][1:])}: {e['msg']}" for e in exc.errors()
        )
        return ORJSONResponse(
            status_code=422,
            content={"error": "unprocessable_entity", "detail": problems or "invalid request"},
        )

    @app.exception_handler(Exception)
    async def unhandled_handler(request: Request, exc: Exception):
        # Log the detail, return none of it: internal exception text is an
        # information leak (table names, SQL fragments, file paths).
        log.exception("unhandled error on %s %s", request.method, request.url.path)
        return ORJSONResponse(
            status_code=500,
            content={"error": "internal_error", "detail": "an unexpected error occurred"},
        )

    return app


def _error_slug(status_code: int) -> str:
    return {
        400: "bad_request",
        401: "unauthorized",
        403: "forbidden",
        404: "not_found",
        422: "unprocessable_entity",
        429: "rate_limited",
        503: "service_unavailable",
    }.get(status_code, "error")


app = create_app()
