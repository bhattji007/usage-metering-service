"""Query planner: decides whether a summary can be served from the hourly
rollup or must fall through to raw events, and enforces cost guardrails.

This is the single most important piece of logic in the read path, so it is
pure, synchronous and exhaustively tested with no database involved.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.query.planner import (
    Granularity,
    QueryRangeError,
    Source,
    plan_summary,
)

FROM = datetime(2026, 3, 1, tzinfo=UTC)
TO = datetime(2026, 3, 31, tzinfo=UTC)


def _plan(**kw):
    params = {
        "start": FROM,
        "end": TO,
        "granularity": Granularity.DAY,
        "tz": ZoneInfo("UTC"),
        "has_property_filter": False,
        "max_range_days": 400,
    }
    params.update(kw)
    return plan_summary(**params)


# --- routing ---------------------------------------------------------------

def test_hourly_and_coarser_buckets_in_utc_use_the_rollup():
    for gran in (Granularity.HOUR, Granularity.DAY, Granularity.WEEK, Granularity.MONTH):
        assert _plan(granularity=gran).source is Source.ROLLUP


def test_minute_granularity_falls_through_to_raw_events():
    # The rollup's finest bucket is an hour; it physically cannot answer this.
    plan = _plan(granularity=Granularity.MINUTE)
    assert plan.source is Source.RAW
    assert "sub-hour" in plan.reason


def test_property_filter_forces_raw_events():
    # Rollup rows are aggregated over properties, so the dimension is gone.
    plan = _plan(has_property_filter=True)
    assert plan.source is Source.RAW
    assert "propert" in plan.reason


# --- the timezone trap -----------------------------------------------------

def test_whole_hour_offset_timezone_still_uses_the_rollup():
    assert _plan(tz=ZoneInfo("America/New_York")).source is Source.ROLLUP


def test_half_hour_offset_timezone_cannot_use_hourly_rollups():
    # Asia/Kolkata is UTC+05:30, so an IST calendar day begins at 18:30 UTC --
    # in the MIDDLE of a rollup bucket. Summing whole hourly buckets would
    # attribute half an hour of usage to the wrong day and silently produce a
    # wrong invoice. Falling back to raw events is the only correct answer.
    plan = _plan(tz=ZoneInfo("Asia/Kolkata"))
    assert plan.source is Source.RAW
    assert "offset" in plan.reason


def test_quarter_hour_offset_timezone_cannot_use_hourly_rollups():
    assert _plan(tz=ZoneInfo("Asia/Kathmandu")).source is Source.RAW  # UTC+05:45


def test_hourly_granularity_in_a_half_hour_zone_is_also_misaligned():
    # Not just days: an IST *hour* starts at :30 past the UTC hour too.
    assert _plan(granularity=Granularity.HOUR, tz=ZoneInfo("Asia/Kolkata")).source is Source.RAW


def test_dst_transition_inside_the_range_is_detected():
    # Australia/Lord_Howe is UTC+10:30 in winter and UTC+11:00 in summer: it is
    # whole-hour for part of the year only. Sampling just the endpoints of a
    # range that spans the transition would get this wrong.
    lhi = ZoneInfo("Australia/Lord_Howe")
    spans_transition = plan_summary(
        start=datetime(2026, 3, 1, tzinfo=UTC),
        end=datetime(2026, 5, 1, tzinfo=UTC),
        granularity=Granularity.DAY,
        tz=lhi,
        has_property_filter=False,
        max_range_days=400,
    )
    assert spans_transition.source is Source.RAW

    whole_hour_period = plan_summary(
        start=datetime(2026, 1, 5, tzinfo=UTC),   # inside +11:00 (summer)
        end=datetime(2026, 2, 5, tzinfo=UTC),
        granularity=Granularity.DAY,
        tz=lhi,
        has_property_filter=False,
        max_range_days=400,
    )
    assert whole_hour_period.source is Source.ROLLUP


# --- guardrails ------------------------------------------------------------

def test_end_before_start_is_rejected():
    with pytest.raises(QueryRangeError, match="end must be after start"):
        _plan(start=TO, end=FROM)


def test_zero_length_range_is_rejected():
    with pytest.raises(QueryRangeError):
        _plan(start=FROM, end=FROM)


def test_range_longer_than_the_cap_is_rejected():
    # Unbounded ranges are how one tenant takes down the database for everyone.
    with pytest.raises(QueryRangeError, match="exceeds"):
        _plan(start=FROM, end=FROM + timedelta(days=401), max_range_days=400)


def test_naive_bounds_are_rejected():
    with pytest.raises(QueryRangeError, match="timezone-aware"):
        _plan(start=datetime(2026, 3, 1), end=TO)


def test_plan_reports_the_estimated_bucket_count():
    # The caller uses this to set a response-size expectation and to decide
    # whether to warn; it also makes the planner's reasoning observable.
    plan = _plan(granularity=Granularity.DAY)
    assert plan.estimated_buckets == 30
