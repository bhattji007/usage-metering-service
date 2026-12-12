"""Validation for untrusted event input.

Separated from the pydantic schema on purpose: `occurred_at` is not merely a
field to type-check, it is the *partition key*. Accepting an arbitrary
client-supplied timestamp would let a caller scatter writes across unbounded
partitions, resurrect data into a range retention already dropped, or create
partitions years into the future. So the acceptance window is domain logic with
its own tests, not a pydantic annotation.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta


class EventTimeOutOfRangeError(ValueError):
    """Raised when occurred_at falls outside the accepted ingest window."""


def resolve_occurred_at(
    raw: datetime | None,
    *,
    now: datetime,
    max_lateness: timedelta,
    max_skew: timedelta,
) -> datetime:
    """Normalise and bounds-check a client-supplied event timestamp.

    Returns a timezone-aware UTC datetime.

    `now` is injected rather than read from the clock so the behaviour is
    deterministic under test and so a whole batch is validated against one
    consistent instant (otherwise events at the edge of the window could be
    accepted or rejected depending on where in the batch they sat).
    """
    if raw is None:
        return now

    # A naive datetime is interpreted as UTC, never as server-local time.
    # Server-local would make the same payload mean different instants on
    # different hosts, which silently moves usage between billing hours.
    occurred_at = raw.replace(tzinfo=UTC) if raw.tzinfo is None else raw.astimezone(UTC)

    oldest = now - max_lateness
    newest = now + max_skew

    # Bounds are inclusive: a client retrying exactly at the boundary must get a
    # stable answer, not a coin flip decided by microseconds.
    if occurred_at < oldest:
        raise EventTimeOutOfRangeError(
            f"occurred_at {occurred_at.isoformat()} is too old; "
            f"events older than {oldest.isoformat()} are not accepted"
        )
    if occurred_at > newest:
        raise EventTimeOutOfRangeError(
            f"occurred_at {occurred_at.isoformat()} is in the future; "
            f"events after {newest.isoformat()} are not accepted"
        )
    return occurred_at
