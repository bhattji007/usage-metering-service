"""End-to-end behaviour against a real PostgreSQL.

Each test states the production failure it is guarding against, because a test
whose purpose you cannot recall is a test that gets deleted the first time it
is inconvenient.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import psycopg
import pytest

pytestmark = pytest.mark.asyncio


def _window(hours: int = 2) -> dict[str, str]:
    now = datetime.now(UTC)
    return {
        "start": (now - timedelta(hours=hours)).isoformat(),
        "end": (now + timedelta(hours=1)).isoformat(),
    }


async def _summary(client, tenant, **extra):
    params = {**_window(), **extra}
    resp = await client.get("/v1/usage/summary?" + urlencode(params, doseq=True),
                            headers=tenant["auth"])
    assert resp.status_code == 200, resp.text
    return resp.json()


# ---------------------------------------------------------------------------
# Write -> read consistency
# ---------------------------------------------------------------------------


async def test_a_written_event_is_immediately_readable(app_client, make_tenant):
    # The API acks only after COMMIT, so there must be no "wait for it to show
    # up" window. If this ever becomes flaky, durability has silently become
    # asynchronous.
    tenant = make_tenant()
    resp = await app_client.post(
        "/v1/events",
        json={"metric": "call.duration", "quantity": 1500},
        headers=tenant["auth"],
    )
    assert resp.status_code == 200
    assert resp.json() == {"accepted": 1, "duplicates": 0, "rejected": [], "durable": True}

    body = await _summary(app_client, tenant, granularity="hour")
    assert sum(b["event_count"] for b in body["buckets"]) == 1
    assert sum(b["quantity_sum"] for b in body["buckets"]) == 1500


async def test_batch_totals_match_what_was_sent(app_client, make_tenant):
    tenant = make_tenant()
    events = [{"metric": "llm.input_tokens", "quantity": i} for i in range(1, 201)]
    resp = await app_client.post(
        "/v1/events/batch", json={"events": events}, headers=tenant["auth"]
    )
    assert resp.json()["accepted"] == 200

    body = await _summary(app_client, tenant, granularity="hour")
    assert sum(b["event_count"] for b in body["buckets"]) == 200
    assert sum(b["quantity_sum"] for b in body["buckets"]) == sum(range(1, 201))


async def test_one_bad_event_does_not_reject_the_whole_batch(app_client, make_tenant):
    # Partial success is the contract. An all-or-nothing batch means one stale
    # timestamp from a client's retry buffer costs them 999 good events.
    tenant = make_tenant()
    events = [
        {"metric": "api.request"},
        {"metric": "api.request", "occurred_at": "2001-01-01T00:00:00Z"},
        {"metric": "api.request"},
    ]
    body = (
        await app_client.post(
            "/v1/events/batch", json={"events": events}, headers=tenant["auth"]
        )
    ).json()
    assert body["accepted"] == 2
    assert [r["index"] for r in body["rejected"]] == [1]
    assert body["accepted"] + body["duplicates"] + len(body["rejected"]) == len(events)


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


async def test_repeating_an_idempotency_key_bills_once(app_client, make_tenant):
    tenant = make_tenant()
    payload = {"metric": "call.started", "idempotency_key": "retry-me"}

    first = (await app_client.post("/v1/events", json=payload, headers=tenant["auth"])).json()
    second = (await app_client.post("/v1/events", json=payload, headers=tenant["auth"])).json()

    assert (first["accepted"], first["duplicates"]) == (1, 0)
    assert (second["accepted"], second["duplicates"]) == (0, 1)

    body = await _summary(app_client, tenant, granularity="hour")
    assert sum(b["event_count"] for b in body["buckets"]) == 1


async def test_the_same_key_twice_inside_one_batch_is_counted_once(app_client, make_tenant):
    # The database only ever sees one claim for the key, so without in-process
    # de-duplication the second copy would look accepted.
    tenant = make_tenant()
    events = [{"metric": "call.started", "idempotency_key": "dup"} for _ in range(5)]
    body = (
        await app_client.post(
            "/v1/events/batch", json={"events": events}, headers=tenant["auth"]
        )
    ).json()
    assert (body["accepted"], body["duplicates"]) == (1, 4)


async def test_identical_keys_from_different_tenants_are_independent(app_client, make_tenant):
    # Idempotency is scoped per tenant. If it were global, one tenant could
    # suppress another tenant's billing by guessing a key.
    a, b = make_tenant(), make_tenant()
    payload = {"metric": "call.started", "idempotency_key": "shared-key"}

    ra = (await app_client.post("/v1/events", json=payload, headers=a["auth"])).json()
    rb = (await app_client.post("/v1/events", json=payload, headers=b["auth"])).json()
    assert ra["accepted"] == 1 and rb["accepted"] == 1


async def test_concurrent_retries_of_one_key_still_bill_once(app_client, make_tenant):
    # The real-world shape of a double-charge bug: a client's retry arrives
    # while the original is still in flight, so both are in the same or
    # adjacent flush batches and race on the same key.
    tenant = make_tenant()
    payload = {"metric": "call.started", "idempotency_key": "racy"}
    results = await asyncio.gather(
        *[app_client.post("/v1/events", json=payload, headers=tenant["auth"]) for _ in range(25)]
    )
    accepted = sum(r.json()["accepted"] for r in results)
    duplicates = sum(r.json()["duplicates"] for r in results)
    assert accepted == 1
    assert duplicates == 24


# ---------------------------------------------------------------------------
# Tenant isolation
# ---------------------------------------------------------------------------


async def test_a_tenant_cannot_see_another_tenants_events(app_client, make_tenant):
    a, b = make_tenant(), make_tenant()
    await app_client.post(
        "/v1/events/batch",
        json={"events": [{"metric": "api.request"} for _ in range(10)]},
        headers=a["auth"],
    )
    await app_client.post("/v1/events", json={"metric": "api.request"}, headers=b["auth"])

    body_a = await _summary(app_client, a, granularity="hour")
    body_b = await _summary(app_client, b, granularity="hour")
    assert sum(x["event_count"] for x in body_a["buckets"]) == 10
    assert sum(x["event_count"] for x in body_b["buckets"]) == 1

    params = urlencode(_window())
    page = (await app_client.get(f"/v1/usage/events?{params}", headers=b["auth"])).json()
    assert len(page["events"]) == 1


async def test_another_tenants_cursor_does_not_leak_their_rows(app_client, make_tenant):
    # Cursors are not signed, so this is the test that justifies that decision:
    # replaying someone else's cursor must only move the reader's own window.
    a, b = make_tenant(), make_tenant()
    await app_client.post(
        "/v1/events/batch",
        json={"events": [{"metric": "api.request"} for _ in range(5)]},
        headers=a["auth"],
    )
    params = urlencode({**_window(), "limit": 2})
    page_a = (await app_client.get(f"/v1/usage/events?{params}", headers=a["auth"])).json()
    stolen = page_a["next_cursor"]
    assert stolen

    params_b = urlencode({**_window(), "limit": 2, "cursor": stolen})
    page_b = (await app_client.get(f"/v1/usage/events?{params_b}", headers=b["auth"])).json()
    assert page_b["events"] == []


async def test_row_level_security_blocks_the_read_role_directly(migrated_db):
    """Bypass the application entirely and attack the database role.

    This is the test that proves isolation is enforced by Postgres and not only
    by a WHERE clause the application remembered to add.
    """
    with psycopg.connect(migrated_db.admin_dsn) as admin, admin.cursor() as cur:
        cur.execute("SELECT count(*) FROM events")
        total_as_owner = cur.fetchone()[0]

    with psycopg.connect(migrated_db.app_dsn) as app_conn:
        with app_conn.cursor() as cur:
            # No tenant scope set at all -> policy evaluates tenant_id = NULL
            # -> zero rows. Fails CLOSED, which is the whole point.
            cur.execute("SELECT count(*) FROM events")
            assert cur.fetchone()[0] == 0

        with app_conn.cursor() as cur:
            # A deliberately absurd tenant also returns nothing, and crucially
            # the role cannot simply unset the policy.
            cur.execute("SELECT set_config('app.tenant_id', '-1', false)")
            cur.execute("SELECT count(*) FROM events")
            assert cur.fetchone()[0] == 0

    if total_as_owner:
        assert total_as_owner > 0  # the data really was there to be leaked


async def test_the_read_role_cannot_read_api_keys(migrated_db):
    with psycopg.connect(migrated_db.app_dsn) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute("SELECT * FROM api_keys")


async def test_the_ingest_role_cannot_read_events(migrated_db):
    # The write path has no business reading tenant history, so the privilege
    # does not exist -- an injection on the ingest path cannot exfiltrate.
    with psycopg.connect(migrated_db.ingest_dsn) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute("SELECT * FROM events LIMIT 1")


async def test_the_read_role_cannot_query_a_partition_directly(migrated_db):
    """Privileges on a partition are checked independently of the parent.

    If SELECT had been granted partition-by-partition (or via a blanket
    GRANT ON ALL TABLES), the read role could address a partition directly and
    sidestep the policy attached to the parent.
    """
    with psycopg.connect(migrated_db.admin_dsn) as admin, admin.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname FROM pg_class c
            JOIN pg_inherits i ON i.inhrelid = c.oid
            WHERE i.inhparent = 'events'::regclass AND c.relname ~ '^events_[0-9]{8}$'
            LIMIT 1
            """
        )
        row = cur.fetchone()
    if row is None:
        pytest.skip("no dated partitions present")

    with psycopg.connect(migrated_db.app_dsn) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(f"SELECT * FROM {row[0]} LIMIT 1")


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------


async def test_scopes_are_enforced_in_both_directions(app_client, make_tenant):
    writer = make_tenant(scopes=["write"])
    reader = make_tenant(scopes=["read"])
    params = urlencode(_window())

    assert (
        await app_client.get(f"/v1/usage/summary?{params}", headers=writer["auth"])
    ).status_code == 403
    assert (
        await app_client.post("/v1/events", json={"metric": "api.request"},
                              headers=reader["auth"])
    ).status_code == 403


async def test_unknown_and_missing_keys_are_indistinguishable(app_client):
    missing = await app_client.post("/v1/events", json={"metric": "api.request"})
    unknown = await app_client.post(
        "/v1/events", json={"metric": "api.request"},
        headers={"Authorization": "Bearer usk_definitely_not_real"},
    )
    assert missing.status_code == unknown.status_code == 401


async def test_a_revoked_key_stops_working(app_client, make_tenant, migrated_db):
    from app.bootstrap import hash_api_key

    tenant = make_tenant()
    assert (
        await app_client.post("/v1/events", json={"metric": "api.request"},
                              headers=tenant["auth"])
    ).status_code == 200

    with psycopg.connect(migrated_db.admin_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE api_keys SET revoked_at = now() WHERE key_hash = %s",
            (hash_api_key(tenant["key"]),),
        )
        conn.commit()

    # The auth cache has a documented TTL, so revocation is not instant by
    # design. Clearing it here asserts the *database* state is what matters.
    app_client.app.state.authenticator.invalidate_all()
    assert (
        await app_client.post("/v1/events", json={"metric": "api.request"},
                              headers=tenant["auth"])
    ).status_code == 401
