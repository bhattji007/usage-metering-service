"""Query planner.

Answers one question before any SQL is built:

    Can this summary be served from the pre-aggregated hourly rollup,
    or must it read raw events?

Getting this wrong in the "use the rollup" direction produces *wrong numbers*
(the timezone case below), which in a usage-metering product means wrong
invoices. Getting it wrong in the "use raw" direction merely produces a slow
query. So the planner is conservative: it routes to the rollup only when it can
prove the rollup is exact for that request.

It is deliberately a pure function -- no database, no I/O, no clock -- so that
the routing rules can be tested exhaustively and cheaply.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from zoneinfo import ZoneInfo


class Granularity(str, Enum):
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"
    MONTH = "month"

    @property
    def is_sub_hourly(self) -> bool:
        return self is Granularity.MINUTE

    @property
    def approx_seconds(self) -> int:
        return {
            Granularity.MINUTE: 60,
            Granularity.HOUR: 3600,
            Granularity.DAY: 86_400,
            Granularity.WEEK: 604_800,
            Granularity.MONTH: 2_629_746,  # mean Gregorian month
        }[self]


class Source(str, Enum):
    ROLLUP = "rollup"
    RAW = "raw"


class QueryRangeError(ValueError):
    """Raised when the requested range is malformed or too expensive."""


@dataclass(frozen=True, slots=True)
class QueryPlan:
    source: Source
    reason: str
    granularity: Granularity
    start: datetime
    end: datetime
    tz: ZoneInfo
    estimated_buckets: int


def _has_sub_hour_offset(tz: ZoneInfo, start: datetime, end: datetime) -> bool:
    """True if `tz`'s UTC offset is ever a non-whole number of hours in [start, end].

    Why this matters, in one sentence: the rollup's atom is a UTC hour, so any
    calendar boundary that does not fall on a UTC hour boundary cannot be
    reconstructed by summing rollup rows.

    Concretely, Asia/Kolkata is UTC+05:30, so an IST day starts at 18:30 UTC --
    halfway through the 18:00 UTC rollup bucket. Summing whole buckets would
    push half an hour of usage into the neighbouring day. The number would look
    plausible and be wrong, which is the worst kind of wrong for billing.

    The range is sampled daily rather than only at its endpoints because some
    zones change their *sub-hour* component at a DST transition
    (Australia/Lord_Howe alternates between +10:30 and +11:00). A range that
    starts and ends whole-hour can still contain a half-hour period in the
    middle. tzdata contains no sub-hour offset period shorter than a day, so
    daily sampling is exhaustive in practice, and 400 samples is microseconds.
    """
    probe = start
    step = timedelta(days=1)
    while probe < end:
        offset = probe.astimezone(tz).utcoffset()
        if offset is None or offset.total_seconds() % 3600 != 0:
            return True
        probe += step

    offset = end.astimezone(tz).utcoffset()
    return offset is None or offset.total_seconds() % 3600 != 0


def plan_summary(
    *,
    start: datetime,
    end: datetime,
    granularity: Granularity,
    tz: ZoneInfo,
    has_property_filter: bool,
    max_range_days: int,
) -> QueryPlan:
    """Validate a summary request and choose its data source.

    Range semantics are half-open [start, end): the same instant is never
    counted in two adjacent pages or two adjacent buckets.
    """
    if start.tzinfo is None or end.tzinfo is None:
        raise QueryRangeError("start and end must be timezone-aware")
    if end <= start:
        raise QueryRangeError("end must be after start (the range is half-open [start, end))")

    span = end - start
    if span > timedelta(days=max_range_days):
        raise QueryRangeError(
            f"requested range of {span.days} days exceeds the {max_range_days}-day limit"
        )

    estimated_buckets = max(1, int(span.total_seconds() // granularity.approx_seconds))

    # Ordered from cheapest/most decisive check to most expensive.
    if granularity.is_sub_hourly:
        reason = "sub-hour granularity is finer than the rollup's hourly bucket"
        source = Source.RAW
    elif has_property_filter:
        reason = "property filters need per-event dimensions the rollup aggregates away"
        source = Source.RAW
    elif _has_sub_hour_offset(tz, start, end):
        reason = (
            f"timezone {tz.key} has a non-whole-hour UTC offset in this range, so calendar "
            "boundaries do not align with hourly rollup buckets"
        )
        source = Source.RAW
    else:
        reason = "aggregate over whole-hour-aligned buckets: served from usage_rollup_hourly"
        source = Source.ROLLUP

    return QueryPlan(
        source=source,
        reason=reason,
        granularity=granularity,
        start=start,
        end=end,
        tz=tz,
        estimated_buckets=estimated_buckets,
    )
