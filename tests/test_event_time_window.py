"""Event-time acceptance window.

The partition key is `occurred_at`, which the *client* supplies. That makes it
untrusted input with a storage-layout consequence, so it gets its own module
and its own tests rather than living inline in a request handler.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from app.ingest.validation import EventTimeOutOfRangeError, resolve_occurred_at

NOW = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
LATENESS = timedelta(days=7)
SKEW = timedelta(hours=1)


def _resolve(raw):
    return resolve_occurred_at(raw, now=NOW, max_lateness=LATENESS, max_skew=SKEW)


def test_missing_timestamp_defaults_to_server_now():
    assert _resolve(None) == NOW


def test_naive_timestamp_is_interpreted_as_utc():
    # Clients that forget the offset are the common case, not the exception.
    # Guessing the server's local zone would silently shift usage into the wrong
    # billing hour, so UTC is assumed and documented.
    assert _resolve(datetime(2026, 6, 15, 11, 0, 0)) == datetime(2026, 6, 15, 11, 0, tzinfo=UTC)


def test_timestamp_in_another_offset_is_normalised_to_utc():
    ist = datetime(2026, 6, 15, 17, 30, 0, tzinfo=timezone_ist())
    resolved = _resolve(ist)
    assert resolved == datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    assert resolved.tzinfo == UTC


def test_recent_past_is_accepted_unchanged():
    assert _resolve(NOW - timedelta(hours=3)) == NOW - timedelta(hours=3)


def test_event_older_than_lateness_window_is_rejected():
    with pytest.raises(EventTimeOutOfRangeError) as exc:
        _resolve(NOW - LATENESS - timedelta(seconds=1))
    assert "too old" in str(exc.value)


def test_event_further_ahead_than_skew_window_is_rejected():
    with pytest.raises(EventTimeOutOfRangeError) as exc:
        _resolve(NOW + SKEW + timedelta(seconds=1))
    assert "future" in str(exc.value)


@pytest.mark.parametrize(
    "raw",
    [NOW - LATENESS, NOW + SKEW],
    ids=["oldest-allowed", "furthest-ahead-allowed"],
)
def test_window_boundaries_are_inclusive(raw):
    # Inclusive on purpose: a client retrying at exactly the boundary should
    # succeed, not flap between 202 and 422 depending on microsecond timing.
    assert _resolve(raw) == raw


def timezone_ist():
    from datetime import timezone

    return timezone(timedelta(hours=5, minutes=30))
