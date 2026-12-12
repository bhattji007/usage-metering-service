"""Pure batching logic used by the ingest flush.

These two functions exist as pure, separately-tested units because each of them
prevents a specific production failure that is hard to reproduce once it is
buried inside a database transaction:

  * rollup_deltas  -> duplicate conflict targets crash the whole batch, and
                      unsorted lock acquisition deadlocks concurrent batches
  * plan_idempotency -> intra-batch duplicates would be double-counted
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from app.ingest.batching import PreparedEvent, apply_claims, plan_idempotency, rollup_deltas

T0 = datetime(2026, 5, 4, 10, 17, 33, tzinfo=UTC)


def ev(tenant=1, metric=7, at=T0, qty=1, idem=None):
    return PreparedEvent(
        tenant_id=tenant, metric_id=metric, occurred_at=at, quantity=qty,
        properties=None, idem_hash=idem,
    )


# --- rollup deltas ---------------------------------------------------------

def test_events_in_the_same_hour_collapse_into_one_delta():
    deltas = rollup_deltas([ev(qty=5), ev(qty=7, at=T0 + timedelta(minutes=20))])
    assert len(deltas) == 1
    d = deltas[0]
    assert (d.tenant_id, d.metric_id, d.event_count, d.quantity_sum) == (1, 7, 2, 12)


def test_bucket_is_the_utc_hour_floor():
    assert rollup_deltas([ev()])[0].bucket_hour == datetime(2026, 5, 4, 10, 0, tzinfo=UTC)


def test_non_utc_input_is_bucketed_by_its_utc_hour():
    ist = ev(at=datetime(2026, 5, 4, 15, 47, 33, tzinfo=_tz(5, 30)))
    assert rollup_deltas([ist])[0].bucket_hour == datetime(2026, 5, 4, 10, 0, tzinfo=UTC)


def test_different_hours_metrics_and_tenants_stay_separate():
    deltas = rollup_deltas([
        ev(tenant=1, metric=7),
        ev(tenant=1, metric=8),
        ev(tenant=2, metric=7),
        ev(tenant=1, metric=7, at=T0 + timedelta(hours=1)),
    ])
    assert len(deltas) == 4


def test_output_has_no_duplicate_conflict_targets():
    # Postgres raises "ON CONFLICT DO UPDATE command cannot affect row a second
    # time" if one statement tries to update the same target row twice. That
    # aborts the entire batch, so pre-aggregation is a correctness requirement,
    # not an optimisation.
    deltas = rollup_deltas([ev() for _ in range(50)])
    keys = [(d.tenant_id, d.bucket_hour, d.metric_id) for d in deltas]
    assert len(keys) == len(set(keys)) == 1


def test_output_is_sorted_by_primary_key():
    # Concurrent flushes take row locks in the order rows are supplied. If two
    # batches supply overlapping rows in different orders they deadlock; one
    # transaction is then killed at random. A deterministic global order makes
    # that structurally impossible.
    deltas = rollup_deltas([
        ev(tenant=3, metric=2, at=T0 + timedelta(hours=2)),
        ev(tenant=1, metric=9),
        ev(tenant=1, metric=2),
        ev(tenant=3, metric=2),
    ])
    keys = [(d.tenant_id, d.bucket_hour, d.metric_id) for d in deltas]
    assert keys == sorted(keys)


def test_no_events_means_no_deltas():
    assert rollup_deltas([]) == []


# --- idempotency -----------------------------------------------------------

def test_events_without_keys_need_no_claims_and_are_all_accepted():
    events = [ev(), ev(), ev()]
    plan = plan_idempotency(events)
    assert plan.claims == []
    accepted, dupes = apply_claims(events, plan, claimed=set())
    assert accepted == [0, 1, 2]
    assert dupes == []


def test_a_key_the_database_refused_to_claim_is_a_duplicate():
    events = [ev(idem=b"a" * 16)]
    plan = plan_idempotency(events)
    assert plan.claims == [(1, b"a" * 16)]
    accepted, dupes = apply_claims(events, plan, claimed=set())
    assert accepted == []
    assert dupes == [0]


def test_a_key_the_database_claimed_is_accepted():
    events = [ev(idem=b"a" * 16)]
    plan = plan_idempotency(events)
    accepted, dupes = apply_claims(events, plan, claimed={(1, b"a" * 16)})
    assert accepted == [0] and dupes == []


def test_the_same_key_twice_in_one_batch_is_claimed_once_and_counted_once():
    # The database sees a single claim, so without this the second copy would
    # look accepted and the tenant would be billed twice for one retry that
    # happened to land in the same flush window.
    key = b"k" * 16
    events = [ev(idem=key), ev(idem=key), ev(idem=key)]
    plan = plan_idempotency(events)
    assert plan.claims == [(1, key)]
    accepted, dupes = apply_claims(events, plan, claimed={(1, key)})
    assert accepted == [0]
    assert dupes == [1, 2]


def test_identical_keys_from_different_tenants_do_not_collide():
    key = b"k" * 16
    events = [ev(tenant=1, idem=key), ev(tenant=2, idem=key)]
    plan = plan_idempotency(events)
    assert len(plan.claims) == 2
    accepted, _ = apply_claims(events, plan, claimed={(1, key), (2, key)})
    assert accepted == [0, 1]


def test_keyed_and_unkeyed_events_mix_correctly():
    key = b"z" * 16
    events = [ev(), ev(idem=key), ev(), ev(idem=key)]
    plan = plan_idempotency(events)
    accepted, dupes = apply_claims(events, plan, claimed={(1, key)})
    assert accepted == [0, 1, 2]
    assert dupes == [3]


def test_claims_are_sorted_for_deterministic_lock_ordering():
    events = [
        ev(tenant=2, idem=b"b" * 16),
        ev(tenant=1, idem=b"c" * 16),
        ev(tenant=1, idem=b"a" * 16),
    ]
    assert plan_idempotency(events).claims == sorted(plan_idempotency(events).claims)


def _tz(h, m=0):
    from datetime import timezone

    return timezone(timedelta(hours=h, minutes=m))
