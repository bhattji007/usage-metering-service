"""Background maintenance: partition pre-creation and idempotency-key TTL.

LEADER ELECTION
    The API runs with several uvicorn worker *processes*. Each would otherwise
    run its own copy of these loops, so partition DDL would be attempted N times
    concurrently (taking ACCESS EXCLUSIVE locks on the parent table N times) and
    the TTL sweep would run N times over.

    A Postgres session-level advisory lock elects exactly one leader with no
    extra infrastructure -- no Redis, no ZooKeeper, no cron container. The lock
    is tied to the session, so if the leader process dies the lock is released
    by the server and another worker picks it up on its next attempt.

WHY THIS IS NOT ON THE WRITE PATH
    Creating a partition takes ACCESS EXCLUSIVE on the parent, which blocks
    every concurrent reader and writer of `events` for its duration. Doing it
    lazily when an event arrives for an uncovered day would mean a latency
    cliff at midnight, every night. Here it happens hours ahead, off the
    request path.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime, timedelta

from app import observability as obs

log = logging.getLogger(__name__)

PARTITION_LOCK_ID = 0x1F5E_2A02
SWEEP_LOCK_ID = 0x1F5E_2A03


class MaintenanceRunner:
    def __init__(self, db, settings) -> None:
        self._db = db
        self._settings = settings
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._partition_loop(), name="maint-partitions"),
            asyncio.create_task(self._sweep_loop(), name="maint-dedup-sweep"),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks = []

    async def _with_leadership(self, lock_id: int, work) -> None:
        """Run `work(conn)` only if this process can take the advisory lock."""
        async with self._db.write() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT pg_try_advisory_lock(%s) AS got", (lock_id,))
                row = await cur.fetchone()
            if not row or not row["got"]:
                return  # another worker is the leader this round
            try:
                await work(conn)
            finally:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT pg_advisory_unlock(%s)", (lock_id,))

    # -- partitions --------------------------------------------------------

    async def ensure_partitions_now(self) -> None:
        async def work(conn):
            today = datetime.now(UTC).date()
            end = today + timedelta(days=self._settings.partition_lookahead_days)
            async with conn.transaction(), conn.cursor() as cur:
                # Start from today, not from the retention horizon: past
                # partitions already exist, and re-walking 95 days of
                # to_regclass lookups every hour is pointless work.
                await cur.execute("SELECT ensure_events_partitions(%s, %s) AS n", (today, end))
                n = (await cur.fetchone())["n"]
                await cur.execute("SELECT ensure_rollup_partitions(%s, %s) AS n", (today, end))
                m = (await cur.fetchone())["n"]
            obs.partitions_created.labels(table="events").inc(0)  # register the series
            log.debug("partition maintenance: %d event days, %d rollup months checked", n, m)

        await self._with_leadership(PARTITION_LOCK_ID, work)

    async def _partition_loop(self) -> None:
        while True:
            try:
                await self.ensure_partitions_now()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - a maintenance failure must not kill the loop
                log.exception("partition maintenance failed")
            await asyncio.sleep(self._settings.partition_maintenance_interval_s)

    # -- idempotency TTL ---------------------------------------------------

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self._settings.dedup_sweep_interval_s)
            try:
                await self._sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("dedup sweep failed")

    async def _sweep_once(self) -> None:
        window = timedelta(hours=self._settings.dedup_window_hours)

        async def work(conn):
            total = 0
            # Loop in bounded chunks rather than one giant DELETE. A single
            # unbounded delete holds a long transaction, pins the vacuum
            # horizon for the whole database, and produces a WAL spike that
            # shows up as ingest latency. Capped at 20 chunks so one sweep can
            # never monopolise the connection.
            for _ in range(20):
                async with conn.cursor() as cur:
                    await cur.execute(
                        "SELECT sweep_ingest_keys(%s, %s) AS n",
                        (window, self._settings.dedup_sweep_batch),
                    )
                    deleted = (await cur.fetchone())["n"]
                total += deleted
                if deleted < self._settings.dedup_sweep_batch:
                    break
            if total:
                obs.dedup_keys_swept.inc(total)
                log.info("swept %d expired idempotency keys", total)

        await self._with_leadership(SWEEP_LOCK_ID, work)
