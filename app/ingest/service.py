"""Turns validated API payloads into writer-ready events.

Sits between the HTTP layer and the writer so that the writer only ever deals
in fully-resolved integer ids and UTC timestamps -- no name lookups, no clock
reads, no partial failures inside the flush path.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

from app.auth import Principal
from app.ingest.batching import PreparedEvent
from app.ingest.registry import MetricRegistry
from app.ingest.validation import EventTimeOutOfRangeError, resolve_occurred_at
from app.ingest.writer import IngestWriter
from app.models import EventIn, IngestResponse, RejectedEvent
from app.observability import events_rejected


def hash_idempotency_key(key: str) -> bytes:
    """128-bit digest of a client idempotency key.

    BLAKE2b truncated to 16 bytes rather than sha256 truncated to 16: BLAKE2b
    supports a native digest_size, so there is no "truncate a bigger hash and
    hope" step, and it is faster than sha256 on the sizes involved.

    16 bytes is a deliberate storage decision -- the idempotency index is
    fixed-width and dense. Collision probability stays below 1e-15 even at a
    trillion keys, which is orders of magnitude less likely than the
    double-billing it prevents.
    """
    return hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()


class IngestService:
    def __init__(self, writer: IngestWriter, registry: MetricRegistry, settings) -> None:
        self._writer = writer
        self._registry = registry
        self._max_lateness = timedelta(hours=settings.max_event_lateness_hours)
        self._max_skew = timedelta(minutes=settings.max_event_skew_minutes)

    async def ingest(self, principal: Principal, events: list[EventIn]) -> IngestResponse:
        # One clock read for the whole batch. Reading per-event would let two
        # events submitted together land on opposite sides of the acceptance
        # window purely because of where they sat in the list.
        now = datetime.now(UTC)

        # Resolve every distinct metric name once, not once per event. A 1000-
        # event batch of a single metric costs one dictionary hit, not 1000.
        metric_ids = await self._registry.resolve_many({e.metric for e in events})

        prepared: list[PreparedEvent] = []
        rejected: list[RejectedEvent] = []

        for index, event in enumerate(events):
            try:
                occurred_at = resolve_occurred_at(
                    event.occurred_at,
                    now=now,
                    max_lateness=self._max_lateness,
                    max_skew=self._max_skew,
                )
            except EventTimeOutOfRangeError as exc:
                # Partial success: one bad timestamp does not fail the other 999
                # events. The client gets per-index reasons so it can fix and
                # resubmit exactly the offending rows.
                events_rejected.labels(reason="event_time_out_of_range").inc()
                rejected.append(RejectedEvent(index=index, reason=str(exc)))
                continue

            prepared.append(
                PreparedEvent(
                    tenant_id=principal.tenant_id,
                    metric_id=metric_ids[event.metric],
                    occurred_at=occurred_at,
                    quantity=event.quantity,
                    properties=event.properties,
                    idem_hash=(
                        hash_idempotency_key(event.idempotency_key)
                        if event.idempotency_key
                        else None
                    ),
                )
            )

        if not prepared:
            return IngestResponse(accepted=0, duplicates=0, rejected=rejected)

        outcome = await self._writer.submit(prepared)
        return IngestResponse(
            accepted=outcome.accepted,
            duplicates=outcome.duplicates,
            rejected=rejected,
        )
