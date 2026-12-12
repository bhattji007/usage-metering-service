"""Concurrency and consistency properties under real parallel load.

These are the tests that justify the design's most load-bearing claims:
  * the rollup is EXACT, not eventually consistent
  * concurrent flushes do not lose, double-count or deadlock
  * keyset pagination enumerates every row exactly once
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import psycopg
import pytest

pytestmark = pytest.mark.asyncio


def _window(hours: int = 3) -> dict[str, str]:
    now = datetime.now(UTC)
    return {
        "start": (now - timedelta(hours=hours)).isoformat(),
        "end": (now + timedelta(hours=1)).isoformat(),
    }


async def _post_batch(client, tenant, n, metric="api.request", quantity=1):
    return await client.post(
        "/v1/events/batch",
        json={"events": [{"metric": metric, "quantity": quantity} for _ in range(n)]},
        headers=tenant["auth"],
    )


# ---------------------------------------------------------------------------
# Concurrent writes
# ---------------------------------------------------------------------------


async def test_concurrent_batches_lose_no_events(app_client, make_tenant):
    tenant = make_tenant()
    concurrency, per_batch = 40, 25

    responses = await asyncio.gather(
        *[_post_batch(app_client, tenant, per_batch) for _ in range(concurrency)]
    )
    assert all(r.status_code == 200 for r in responses)
    assert sum(r.json()["accepted"] for r in responses) == concurrency * per_batch

    params = urlencode({**_window(), "granularity": "hour"})
    body = (await app_client.get(f"/v1/usage/summary?{params}", headers=tenant["auth"])).json()
    assert sum(b["event_count"] for b in body["buckets"]) == concurrency * per_batch


async def test_concurrent_writers_across_tenants_do_not_cross_contaminate(
    app_client, make_tenant
):
    tenants = [make_tenant() for _ in range(5)]
    # Distinct, prime-ish counts so a mix-up cannot coincidentally balance out.
    counts = [11, 23, 37, 51, 67]

    await asyncio.gather(
        *[
            _post_batch(app_client, t, n)
            for t, n in zip(tenants, counts, strict=True)
            for _ in range(4)
        ]
    )

    params = urlencode({**_window(), "granularity": "hour"})
    for tenant, n in zip(tenants, counts, strict=True):
        body = (
            await app_client.get(f"/v1/usage/summary?{params}", headers=tenant["auth"])
        ).json()
        assert sum(b["event_count"] for b in body["buckets"]) == n * 4


async def test_concurrent_writes_to_one_hot_rollup_row_do_not_deadlock(app_client, make_tenant):
    """The contention case the design explicitly accepts.

    Every one of these batches updates the SAME (tenant, hour, metric) rollup
    row. Without deterministic ordering inside the flush, concurrent
    transactions would take row locks in different orders and Postgres would
    kill one of them. This asserts they serialise cleanly instead.
    """
    tenant = make_tenant()
    responses = await asyncio.gather(
        *[_post_batch(app_client, tenant, 20, metric="call.duration", quantity=7)
          for _ in range(60)]
    )
    assert all(r.status_code == 200 for r in responses)

    params = urlencode({**_window(), "granularity": "hour", "metric": "call.duration"})
    body = (await app_client.get(f"/v1/usage/summary?{params}", headers=tenant["auth"])).json()
    assert sum(b["event_count"] for b in body["buckets"]) == 60 * 20
    assert sum(b["quantity_sum"] for b in body["buckets"]) == 60 * 20 * 7


# ---------------------------------------------------------------------------
# Rollup exactness
# ---------------------------------------------------------------------------


async def test_rollup_and_raw_events_agree_exactly(app_client, make_tenant, migrated_db):
    """The property the entire read path is built on.

    The rollup is maintained in the same transaction as the COPY, so there is
    no lag to wait out. If this ever needs a sleep() to pass, the design has
    silently become eventually consistent and the API is returning numbers that
    are wrong for an unbounded window.
    """
    tenant = make_tenant()
    await asyncio.gather(
        *[_post_batch(app_client, tenant, 30, metric=m, quantity=q)
          for m, q in [("api.request", 1), ("call.duration", 950), ("llm.input_tokens", 42)]
          for _ in range(5)]
    )

    with psycopg.connect(migrated_db.admin_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*), coalesce(sum(quantity), 0) FROM events WHERE tenant_id = %s",
            (tenant["tenant_id"],),
        )
        raw_count, raw_qty = cur.fetchone()
        cur.execute(
            "SELECT coalesce(sum(event_count), 0), coalesce(sum(quantity_sum), 0) "
            "FROM usage_rollup_hourly WHERE tenant_id = %s",
            (tenant["tenant_id"],),
        )
        roll_count, roll_qty = cur.fetchone()

    assert raw_count == roll_count == 450
    assert raw_qty == roll_qty == 5 * 30 * (1 + 950 + 42)


async def test_rollup_backed_and_raw_backed_summaries_return_the_same_totals(
    app_client, make_tenant
):
    """Route the same question down both paths and compare.

    `granularity=hour` is served from the rollup; `granularity=minute` is
    served from raw events. Their totals must match, because they are summaries
    of the same facts. This is what catches a bucketing or timezone bug in
    either path.
    """
    tenant = make_tenant()
    await _post_batch(app_client, tenant, 120, metric="tts.characters", quantity=13)

    params = _window()
    via_rollup = (
        await app_client.get(
            "/v1/usage/summary?" + urlencode({**params, "granularity": "hour"}),
            headers=tenant["auth"],
        )
    ).json()
    via_raw = (
        await app_client.get(
            "/v1/usage/summary?" + urlencode({**params, "granularity": "minute"}),
            headers=tenant["auth"],
        )
    ).json()

    assert via_rollup["source"] == "rollup"
    assert via_raw["source"] == "raw"
    assert sum(b["event_count"] for b in via_rollup["buckets"]) == sum(
        b["event_count"] for b in via_raw["buckets"]
    ) == 120
    assert sum(b["quantity_sum"] for b in via_rollup["buckets"]) == sum(
        b["quantity_sum"] for b in via_raw["buckets"]
    ) == 120 * 13


async def test_half_hour_offset_timezone_returns_the_same_total_via_raw(
    app_client, make_tenant
):
    # IST cannot use the rollup, but it must not change the answer -- only
    # where the day boundaries fall.
    tenant = make_tenant()
    await _post_batch(app_client, tenant, 77, quantity=3)

    params = _window()
    utc = (
        await app_client.get(
            "/v1/usage/summary?" + urlencode({**params, "granularity": "day"}),
            headers=tenant["auth"],
        )
    ).json()
    ist = (
        await app_client.get(
            "/v1/usage/summary?"
            + urlencode({**params, "granularity": "day", "timezone": "Asia/Kolkata"}),
            headers=tenant["auth"],
        )
    ).json()

    assert utc["source"] == "rollup"
    assert ist["source"] == "raw"
    assert sum(b["quantity_sum"] for b in utc["buckets"]) == sum(
        b["quantity_sum"] for b in ist["buckets"]
    ) == 77 * 3


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


async def test_keyset_pagination_visits_every_event_exactly_once(app_client, make_tenant):
    """The hard part of pagination is the boundary, not the pages.

    All 250 events are written in a handful of batches, so many share the same
    occurred_at microsecond. Without event_id as a tiebreaker in both the
    ORDER BY and the cursor, rows at a page boundary are skipped or repeated --
    and the bug only appears under exactly this condition.
    """
    tenant = make_tenant()
    total = 250
    for _ in range(5):
        await _post_batch(app_client, tenant, total // 5)

    seen: list[int] = []
    cursor = None
    base = _window()
    for _ in range(40):  # generous bound; detects a non-terminating loop
        params = {**base, "limit": 17}
        if cursor:
            params["cursor"] = cursor
        page = (
            await app_client.get("/v1/usage/events?" + urlencode(params), headers=tenant["auth"])
        ).json()
        seen.extend(e["event_id"] for e in page["events"])
        cursor = page["next_cursor"]
        if not cursor:
            break

    assert cursor is None, "pagination did not terminate"
    assert len(seen) == total
    assert len(set(seen)) == total, "an event was returned on two different pages"
    assert seen == sorted(seen, reverse=True), "pages were not globally ordered"


async def test_pagination_is_stable_when_new_events_arrive_mid_scan(app_client, make_tenant):
    """Keyset pagination reads a moving table without duplicating rows.

    New events arrive *after* the cursor's position in DESC order, so they
    appear on page 1 of a future scan rather than being injected into the
    middle of this one. OFFSET pagination shifts every subsequent row and
    duplicates them.
    """
    tenant = make_tenant()
    await _post_batch(app_client, tenant, 60)

    base = _window()
    page1 = (
        await app_client.get(
            "/v1/usage/events?" + urlencode({**base, "limit": 20}), headers=tenant["auth"]
        )
    ).json()

    await _post_batch(app_client, tenant, 30)  # writes land while we paginate

    seen = [e["event_id"] for e in page1["events"]]
    cursor = page1["next_cursor"]
    while cursor:
        page = (
            await app_client.get(
                "/v1/usage/events?" + urlencode({**base, "limit": 20, "cursor": cursor}),
                headers=tenant["auth"],
            )
        ).json()
        seen.extend(e["event_id"] for e in page["events"])
        cursor = page["next_cursor"]

    assert len(set(seen)) == len(seen), "concurrent writes caused duplicate rows"
    assert len(seen) == 60, "the scan should cover the snapshot it started on"
