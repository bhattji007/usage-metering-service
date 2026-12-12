"""Write endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from app.auth import Principal, require_write
from app.ingest.writer import BackpressureError, IngestUnavailableError
from app.models import ErrorResponse, EventBatchIn, EventIn, IngestResponse

router = APIRouter(prefix="/v1", tags=["ingest"])

_RESPONSES = {
    429: {"model": ErrorResponse, "description": "Ingest queue full - retry with backoff"},
    503: {"model": ErrorResponse, "description": "Could not durably write - safe to retry"},
}


async def _ingest(
    request: Request, principal: Principal, events: list[EventIn], response: Response
):
    service = request.app.state.ingest_service
    try:
        return await service.ingest(principal, events)
    except BackpressureError as exc:
        # 429 with Retry-After, not 503: this is deliberate load shedding, and
        # the client should slow down rather than hammer a struggling service.
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=str(exc),
            headers={"Retry-After": "1"},
        ) from exc
    except IngestUnavailableError as exc:
        # 503 means "nothing was written, retry is safe and will not duplicate".
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc


@router.post(
    "/events",
    response_model=IngestResponse,
    status_code=status.HTTP_200_OK,
    responses=_RESPONSES,
    summary="Record a single usage event",
    description=(
        "Returns 200 only after the event is committed to disk. There is no "
        "window where the client believes the event is recorded and it is not. "
        "Supply `idempotency_key` to make retries safe."
    ),
)
async def post_event(
    request: Request,
    event: EventIn,
    response: Response,
    principal: Principal = Depends(require_write),
) -> IngestResponse:
    return await _ingest(request, principal, [event], response)


@router.post(
    "/events/batch",
    response_model=IngestResponse,
    status_code=status.HTTP_200_OK,
    responses=_RESPONSES,
    summary="Record up to 1000 usage events",
    description=(
        "The whole batch commits in one transaction. Events that fail "
        "validation are reported per-index in `rejected` and do not block the "
        "rest -- a single malformed timestamp does not cost the client 999 "
        "good events."
    ),
)
async def post_events_batch(
    request: Request,
    batch: EventBatchIn,
    response: Response,
    principal: Principal = Depends(require_write),
) -> IngestResponse:
    return await _ingest(request, principal, batch.events, response)
