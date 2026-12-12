"""Pure batch-shaping logic for the ingest flush.

Kept free of I/O so the two rules that are easy to get wrong -- and expensive to
debug inside a failing transaction -- can be tested directly:

  1. A single INSERT ... ON CONFLICT DO UPDATE may not touch the same target row
     twice. Postgres raises
         "ON CONFLICT DO UPDATE command cannot affect row a second time"
     and aborts the whole batch. So rollup deltas must be pre-aggregated in the
     application, not just handed to the database.

  2. Concurrent transactions that take the same row locks in different orders
     deadlock, and Postgres resolves that by killing one of them. Emitting rows
     in a deterministic global order makes deadlock structurally impossible
     rather than merely unlikely.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass(slots=True)
class PreparedEvent:
    """A validated event with all names already resolved to ids."""

    tenant_id: int
    metric_id: int
    occurred_at: datetime
    quantity: int
    properties: dict[str, Any] | None
    idem_hash: bytes | None


@dataclass(frozen=True, slots=True)
class RollupDelta:
    tenant_id: int
    bucket_hour: datetime
    metric_id: int
    event_count: int
    quantity_sum: int


def rollup_deltas(events: Iterable[PreparedEvent]) -> list[RollupDelta]:
    """Aggregate a batch into one delta per (tenant, hour, metric), sorted.

    Sort order matches the rollup table's PRIMARY KEY (tenant_id, bucket_hour,
    metric_id) -- the same order Postgres will take the row locks in.
    """
    acc: dict[tuple[int, datetime, int], list[int]] = {}

    for e in events:
        # Normalise to UTC *before* truncating. Truncating a +05:30 timestamp in
        # its own offset would produce a bucket at :30 past the UTC hour, which
        # does not exist in the rollup table's grid.
        bucket = e.occurred_at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        key = (e.tenant_id, bucket, e.metric_id)
        slot = acc.get(key)
        if slot is None:
            acc[key] = [1, e.quantity]
        else:
            slot[0] += 1
            slot[1] += e.quantity

    return [
        RollupDelta(tenant_id=t, bucket_hour=b, metric_id=m, event_count=c, quantity_sum=q)
        for (t, b, m), (c, q) in sorted(acc.items())
    ]


@dataclass(slots=True)
class IdempotencyPlan:
    """What to ask the database to claim, and who asked for each claim."""

    # Sorted, de-duplicated (tenant_id, idem_hash) pairs to INSERT.
    claims: list[tuple[int, bytes]] = field(default_factory=list)
    # key -> index of the FIRST event in the batch carrying it. Every later
    # occurrence is an intra-batch duplicate.
    first_occurrence: dict[tuple[int, bytes], int] = field(default_factory=dict)


def plan_idempotency(events: Sequence[PreparedEvent]) -> IdempotencyPlan:
    plan = IdempotencyPlan()
    for idx, e in enumerate(events):
        if e.idem_hash is None:
            continue
        key = (e.tenant_id, e.idem_hash)
        if key not in plan.first_occurrence:
            plan.first_occurrence[key] = idx
    plan.claims = sorted(plan.first_occurrence)
    return plan


def apply_claims(
    events: Sequence[PreparedEvent],
    plan: IdempotencyPlan,
    claimed: set[tuple[int, bytes]],
) -> tuple[list[int], list[int]]:
    """Split the batch into (accepted indices, duplicate indices).

    An event is accepted when either it carries no idempotency key, or its key
    was freshly claimed by this transaction AND this is the key's first
    appearance in the batch. The second condition matters: the database returns
    one claim for a key, so without it every extra copy inside the same flush
    would also look accepted and be billed.
    """
    accepted: list[int] = []
    duplicates: list[int] = []

    for idx, e in enumerate(events):
        if e.idem_hash is None:
            accepted.append(idx)
            continue
        key = (e.tenant_id, e.idem_hash)
        if key in claimed and plan.first_occurrence.get(key) == idx:
            accepted.append(idx)
        else:
            duplicates.append(idx)

    return accepted, duplicates
