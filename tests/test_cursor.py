"""Keyset pagination cursor.

OFFSET pagination is wrong for this dataset: `OFFSET 100000` makes Postgres
walk and discard 100k index entries, so page N costs O(N). On a tenant with
millions of events, deep pages time out. The cursor encodes the last row's
sort key instead, making every page cost the same.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from app.query.cursor import Cursor, InvalidCursorError, decode_cursor, encode_cursor


def test_roundtrip_preserves_timestamp_and_id_exactly():
    original = Cursor(
        occurred_at=datetime(2026, 3, 1, 7, 45, 12, 345678, tzinfo=UTC), event_id=98765
    )
    assert decode_cursor(encode_cursor(original)) == original


def test_microsecond_precision_survives_the_roundtrip():
    # Postgres timestamptz has microsecond resolution. Losing it would make two
    # events in the same millisecond collapse to the same cursor position and
    # silently skip or repeat rows across a page boundary.
    original = Cursor(occurred_at=datetime(2026, 3, 1, 7, 45, 12, 1, tzinfo=UTC), event_id=1)
    assert decode_cursor(encode_cursor(original)).occurred_at.microsecond == 1


@pytest.mark.parametrize("micro", [0, 1, 7, 499999, 500000, 999998, 999999])
def test_every_microsecond_value_roundtrips_exactly(micro):
    # Guards against the obvious-but-wrong implementation
    # `int(dt.timestamp() * 1_000_000)`: a float64 holding ~1.8e9 seconds has
    # ~4.8e-7 s of resolution, which is coarser than a microsecond, so that
    # version drifts by +/-1us for some inputs and skips or repeats a row.
    original = Cursor(occurred_at=datetime(2026, 3, 1, 7, 45, 12, micro, tzinfo=UTC), event_id=42)
    assert decode_cursor(encode_cursor(original)) == original


def test_encoded_cursor_is_url_safe():
    token = encode_cursor(Cursor(occurred_at=datetime.now(UTC), event_id=2**62))
    assert set(token) <= set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


def test_absent_cursor_decodes_to_none():
    assert decode_cursor(None) is None
    assert decode_cursor("") is None


@pytest.mark.parametrize(
    "token",
    ["not-base64!!", "YWJj", "", "=="],
    ids=["illegal-chars", "valid-b64-wrong-payload", "empty-after-strip", "padding-only"],
)
def test_malformed_cursor_is_rejected_not_ignored(token):
    # Silently ignoring a bad cursor would restart pagination from the top and
    # make a client loop forever over page 1 without ever noticing.
    if token == "":
        pytest.skip("empty is the documented 'no cursor' case, covered above")
    with pytest.raises(InvalidCursorError):
        decode_cursor(token)


def test_cursor_from_a_future_format_version_is_rejected():
    import base64

    forged = base64.urlsafe_b64encode(b"v9:1700000000000000:5").decode().rstrip("=")
    with pytest.raises(InvalidCursorError):
        decode_cursor(forged)


def test_naive_timestamps_are_refused_at_construction():
    # A naive datetime here would compare against a timestamptz column with an
    # implicit zone conversion and quietly shift the page boundary.
    with pytest.raises(ValueError, match="timezone-aware"):
        encode_cursor(Cursor(occurred_at=datetime(2026, 3, 1, 7, 45), event_id=1))
