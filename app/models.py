"""Request/response schemas.

Validation here is the first of three layers; the other two are
`app.ingest.validation` (domain rules that need injected context, like the
clock) and the database CHECK constraints (the last line of defence, which also
protects against writes that bypass the API entirely).
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Mirrors the CHECK constraint on metrics.key. Kept identical on purpose: the
# API rejects a bad name with a 422 and a useful message, and the database still
# refuses it if anything ever writes around the API.
METRIC_KEY_PATTERN = r"^[a-z0-9][a-z0-9._-]{0,63}$"

MetricKey = Annotated[str, Field(pattern=METRIC_KEY_PATTERN, examples=["call.duration"])]


class EventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")  # typo in a field name is a 422, not a silent drop

    metric: MetricKey
    quantity: int = Field(
        default=1,
        ge=0,
        le=2**62,
        description=(
            "Integer quantity in the metric's base unit. Integer, not float: "
            "billing totals must be exact and order-independent."
        ),
    )
    occurred_at: datetime | None = Field(
        default=None,
        description="When the usage happened. Defaults to server receipt time. "
        "Naive timestamps are interpreted as UTC.",
    )
    properties: dict[str, Any] | None = Field(
        default=None,
        description="Optional free-form dimensions. Not indexed; not available to "
        "rollup-backed aggregate queries.",
    )
    idempotency_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=255,
        description="Opt-in retry protection. Within the dedup window a repeated "
        "key is counted once.",
    )

    @field_validator("properties")
    @classmethod
    def _bound_property_size(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        # An unbounded jsonb per event is a storage and TOAST-decompression
        # hazard at 50M rows; 32 keys covers every legitimate dimension set.
        if v is not None and len(v) > 32:
            raise ValueError("properties may contain at most 32 keys")
        return v


class EventBatchIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # 1000 keeps the worst-case request body ~1 MB and keeps a single tenant
    # from monopolising a flush batch.
    events: list[EventIn] = Field(min_length=1, max_length=1000)


class RejectedEvent(BaseModel):
    index: int = Field(description="Position in the submitted batch")
    reason: str


class IngestResponse(BaseModel):
    """Returned only after the events are committed.

    `accepted + duplicates + len(rejected) == len(submitted)` always holds, so a
    client can reconcile without guessing.
    """

    accepted: int
    duplicates: int = Field(description="Suppressed by idempotency_key within the dedup window")
    rejected: list[RejectedEvent] = Field(default_factory=list)
    durable: Literal[True] = Field(
        default=True,
        description="Always true: the response is not sent until the transaction commits.",
    )


# --- read models -----------------------------------------------------------


class UsageBucket(BaseModel):
    bucket: datetime
    metric: str | None = Field(default=None, description="Null when not grouped by metric")
    event_count: int
    quantity_sum: int


class UsageSummaryResponse(BaseModel):
    tenant: str
    start: datetime
    end: datetime
    granularity: str
    timezone: str
    # Exposed deliberately. A caller seeing 'raw' knows the query was more
    # expensive and why, and it makes the planner's decisions auditable in
    # production instead of being invisible internal behaviour.
    source: str
    source_reason: str
    buckets: list[UsageBucket]


class EventOut(BaseModel):
    event_id: int
    metric: str
    occurred_at: datetime
    received_at: datetime
    quantity: int
    properties: dict[str, Any] | None = None


class EventPage(BaseModel):
    events: list[EventOut]
    next_cursor: str | None = Field(
        default=None, description="Pass as ?cursor= for the next page. Null when exhausted."
    )
    has_more: bool


class MetricOut(BaseModel):
    key: str
    unit: str


class ErrorResponse(BaseModel):
    error: str
    detail: str
