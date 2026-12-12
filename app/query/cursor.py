"""Opaque keyset-pagination cursors.

WHY NOT OFFSET
    `ORDER BY occurred_at DESC, event_id DESC LIMIT 100 OFFSET 500000` forces
    Postgres to walk 500,100 index entries and throw 500,000 away. Page cost
    grows linearly with page number, so deep pagination on a large tenant goes
    from milliseconds to seconds to statement_timeout.

    Keyset pagination turns "the next page" into a range predicate on the same
    composite index the ORDER BY already uses:

        WHERE tenant_id = :t AND (occurred_at, event_id) < (:ts, :id)
        ORDER BY occurred_at DESC, event_id DESC LIMIT :n

    With index (tenant_id, occurred_at DESC, event_id DESC) that is a single
    descent plus a sequential read of :n entries. Every page costs the same,
    whether it is page 1 or page 50,000.

WHY THE TIEBREAKER
    occurred_at alone is not unique -- a busy tenant emits thousands of events
    in the same microsecond. Paginating on a non-unique key either repeats or
    skips rows at page boundaries. event_id makes the sort key total.

WHY NO SIGNATURE
    The cursor carries no authority: the tenant is always derived from the API
    key, never from the cursor. Tampering with it can only move the reader to a
    different position *within their own data*, which they could reach anyway by
    changing the `from`/`to` parameters. Adding an HMAC would cost CPU on every
    page and protect nothing. It is base64-wrapped purely so clients treat it as
    opaque and we stay free to change the encoding.
"""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

_VERSION = "v1"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_ONE_MICROSECOND = timedelta(microseconds=1)


class InvalidCursorError(ValueError):
    """Raised when a cursor cannot be decoded. Never silently ignored."""


@dataclass(frozen=True, slots=True)
class Cursor:
    """The sort key of the last row of the previous page."""

    occurred_at: datetime
    event_id: int


def encode_cursor(cursor: Cursor) -> str:
    if cursor.occurred_at.tzinfo is None:
        raise ValueError("cursor occurred_at must be timezone-aware")

    # Microseconds since the epoch as an integer: exact, compact, and the same
    # resolution Postgres timestamptz stores. Formatting as ISO text would be
    # larger and would invite timezone ambiguity on the way back in.
    #
    # Computed with timedelta floor-division, NOT `int(dt.timestamp() * 1e6)`.
    # `timestamp()` returns a float64; at ~1.8e9 seconds its ulp is ~4.8e-7 s,
    # coarser than the microsecond we need, so the float version silently
    # drifts by a microsecond for some inputs -- which at a page boundary means
    # a duplicated or skipped event. Integer arithmetic has no such failure mode.
    micros = (cursor.occurred_at.astimezone(UTC) - _EPOCH) // _ONE_MICROSECOND
    raw = f"{_VERSION}:{micros}:{cursor.event_id}".encode()
    # Padding stripped so the token is clean in a query string.
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(token: str | None) -> Cursor | None:
    """Decode a cursor. Returns None for an absent cursor; raises for a bad one.

    The distinction matters: treating a corrupt cursor as "start from the
    beginning" would make a paginating client silently loop over page 1 forever.
    """
    if not token:
        return None

    padded = token + "=" * (-len(token) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise InvalidCursorError("cursor is not valid base64url") from exc

    parts = raw.split(":")
    if len(parts) != 3:
        raise InvalidCursorError("cursor has an unexpected shape")

    version, micros_s, event_id_s = parts
    if version != _VERSION:
        # Explicit version check so the encoding can be changed later without
        # old cursors being misread as new ones.
        raise InvalidCursorError(f"unsupported cursor version {version!r}")

    try:
        micros = int(micros_s)
        event_id = int(event_id_s)
    except ValueError as exc:
        raise InvalidCursorError("cursor fields are not integers") from exc

    try:
        occurred_at = _EPOCH + micros * _ONE_MICROSECOND
    except (OverflowError, ValueError) as exc:
        raise InvalidCursorError("cursor timestamp is out of range") from exc

    return Cursor(occurred_at=occurred_at, event_id=event_id)
