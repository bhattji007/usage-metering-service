"""The ingest writer: adaptive micro-batching onto a single COPY.

WHAT WAS MEASURED (and it is not what I expected -- see docs/BENCHMARKS.md)
    Cross-request coalescing was A/B tested on this hardware and made
    essentially NO difference: ~131k events/s with it on vs ~127k with it off
    at 50 events per request, and ~4.0k vs ~4.3k at 1 event per request.

    The reason is visible in the numbers: requests/second sits at 2.6k-4.3k
    regardless of how many events each request carries, so the limiter here is
    per-request HTTP/ASGI cost, not per-transaction database cost. The
    client-side batch size is what actually moves throughput -- 50 events per
    request is ~32x the events/s of 1 event per request.

    The mechanism is kept because it is the right shape for the environments
    where commit cost is NOT free: networked storage (EBS-class fsync ~1ms
    rather than the near-free fsync of a local SSD in a VM), more API workers
    per database, or synchronous replication. It costs nothing when it does not
    help, and the bounded queue it provides is independently necessary for
    backpressure.

THE MECHANISM: ADAPTIVE (SELF-CLOCKING) BATCHING
    Requests hand their events to an in-memory queue and wait. A single flusher
    task takes everything queued *right now*, commits it in one transaction, and
    then takes whatever accumulated while that commit was running.

    This is self-tuning, which is the point:
      * idle         -> the queue holds one request's events, so the batch is
                        size 1 and adds zero latency
      * under load   -> a flush takes a few ms, so a few ms of arrivals batch
                        together naturally, with no configured delay to tune
      * overload     -> the queue hits its bound and the API sheds load with 429

    A fixed linger (Kafka's `linger.ms`) adds that delay to *every* request
    including the idle case. Self-clocking gets the throughput of batching
    without paying latency when there is nothing to batch. `INGEST_BATCH_MAX_WAIT_MS`
    is available as an optional extra linger for throughput-over-latency
    deployments and defaults to 0.

DURABILITY
    The caller's future resolves only after COMMIT. A 200 therefore means the
    event is on disk, not "we'll get to it". There is no window in which the
    client believes an event is recorded and it is not.

    The cost is that an API process crash loses in-flight (un-acked) events --
    which is correct: the client never got a success and will retry, and the
    idempotency key makes that retry safe.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import deque
from dataclasses import dataclass, field

import psycopg
from psycopg.types.json import Jsonb

from app import observability as obs
from app.ingest.batching import (
    PreparedEvent,
    RollupDelta,
    apply_claims,
    plan_idempotency,
    rollup_deltas,
)

log = logging.getLogger(__name__)


class BackpressureError(RuntimeError):
    """In-memory queue is full. Maps to HTTP 429."""


class IngestUnavailableError(RuntimeError):
    """The flush transaction failed. Maps to HTTP 503."""


@dataclass(frozen=True, slots=True)
class IngestOutcome:
    accepted: int
    duplicates: int


@dataclass(slots=True)
class _Job:
    events: list[PreparedEvent]
    future: asyncio.Future


_COPY_SQL = (
    "COPY events (tenant_id, metric_id, occurred_at, quantity, properties) "
    "FROM STDIN (FORMAT BINARY)"
)
# received_at is intentionally omitted so the column default (now()) applies:
# one less value on the wire per row, and the value is the commit-time clock
# rather than an application clock that may have drifted.

_COPY_TYPES = ["int4", "int2", "timestamptz", "int8", "jsonb"]

_CLAIM_SQL = """
INSERT INTO ingest_keys (tenant_id, idem_hash)
SELECT u.t, u.h
FROM unnest(%s::int[], %s::bytea[]) AS u(t, h)
ORDER BY 1, 2
ON CONFLICT (tenant_id, idem_hash) DO NOTHING
RETURNING tenant_id, idem_hash
"""

_ROLLUP_SQL = """
INSERT INTO usage_rollup_hourly AS r
    (tenant_id, bucket_hour, metric_id, event_count, quantity_sum)
SELECT u.t, u.b, u.m, u.c, u.q
FROM unnest(%s::int[], %s::timestamptz[], %s::smallint[], %s::bigint[], %s::bigint[])
     AS u(t, b, m, c, q)
ORDER BY 1, 2, 3
ON CONFLICT (tenant_id, bucket_hour, metric_id) DO UPDATE
   SET event_count  = r.event_count  + EXCLUDED.event_count,
       quantity_sum = r.quantity_sum + EXCLUDED.quantity_sum,
       updated_at   = now()
"""
# The explicit ORDER BY is not cosmetic. Row locks are taken in the order rows
# are produced; a deterministic order means two concurrent flushes touching the
# same hot (tenant, hour, metric) rows can never deadlock. unnest already
# preserves array order in practice, but relying on an unguaranteed planner
# behaviour for a correctness property is how rare production deadlocks happen.


class IngestWriter:
    def __init__(self, db, settings) -> None:
        self._db = db
        self._settings = settings
        # deque, not list: _take() pops from the head on every flush, and
        # list.pop(0) is O(n), so a backlog of queued jobs would make draining
        # quadratic exactly when the service is already under pressure.
        self._pending: deque[_Job] = deque()
        self._pending_rows = 0
        self._wake = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._stats = _Stats()

    # -- lifecycle ---------------------------------------------------------

    async def start(self) -> None:
        self._stopping = False
        self._task = asyncio.create_task(self._run(), name="ingest-flusher")

    async def stop(self) -> None:
        """Drain before exiting so in-flight events are not silently dropped."""
        self._stopping = True
        self._wake.set()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(self._task, timeout=15)
            self._task = None

    @property
    def stats(self) -> _Stats:
        return self._stats

    # -- producer side -----------------------------------------------------

    async def submit(self, events: list[PreparedEvent]) -> IngestOutcome:
        if self._stopping:
            raise IngestUnavailableError("writer is shutting down")

        # Bounded queue. Without this bound the service answers 200 to traffic
        # it cannot durably absorb, grows the heap until the OOM killer takes
        # the process, and loses every queued event. Shedding with 429 is the
        # strictly better failure: the client knows, and can retry.
        if self._pending_rows + len(events) > self._settings.ingest_queue_max_rows:
            obs.backpressure_rejections.inc()
            raise BackpressureError(
                f"ingest queue full ({self._pending_rows} rows in flight)"
            )

        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending.append(_Job(events=events, future=future))
        self._pending_rows += len(events)
        obs.ingest_queue_rows.set(self._pending_rows)
        self._wake.set()
        return await future

    # -- flusher -----------------------------------------------------------

    async def _run(self) -> None:
        linger_s = self._settings.ingest_batch_max_wait_ms / 1000.0
        while True:
            if not self._pending:
                if self._stopping:
                    return
                await self._wake.wait()
                self._wake.clear()
                if linger_s > 0:
                    # Optional: trade latency for larger batches.
                    await asyncio.sleep(linger_s)

            jobs = self._take()
            if not jobs:
                continue
            try:
                await self._flush(jobs)
            except Exception as exc:  # noqa: BLE001 - must never kill the flusher
                log.exception("flush failed")
                for job in jobs:
                    if not job.future.done():
                        job.future.set_exception(
                            IngestUnavailableError(f"ingest flush failed: {exc}")
                        )

    def _take(self) -> list[_Job]:
        """Remove up to max_rows worth of jobs from the queue.

        Jobs are never split: a request's events all land in the same
        transaction, so a batch request is all-or-nothing rather than partly
        committed.
        """
        limit = self._settings.ingest_batch_max_rows
        taken: list[_Job] = []
        rows = 0
        while self._pending and (rows == 0 or rows + len(self._pending[0].events) <= limit):
            job = self._pending.popleft()
            taken.append(job)
            rows += len(job.events)
        self._pending_rows -= rows
        obs.ingest_queue_rows.set(self._pending_rows)
        return taken

    async def _flush(self, jobs: list[_Job]) -> None:
        started = time.perf_counter()
        events: list[PreparedEvent] = []
        bounds: list[tuple[int, int]] = []  # (start, end) index range owned by each job
        for job in jobs:
            start = len(events)
            events.extend(job.events)
            bounds.append((start, len(events)))

        plan = plan_idempotency(events)

        attempts = 2  # one retry; see the deadlock note below
        for attempt in range(1, attempts + 1):
            try:
                async with self._db.write() as conn, conn.transaction():
                    # Fixed statement order across every flusher: ingest_keys,
                    # then events, then rollups. Combined with the per-statement
                    # ORDER BY this gives a total lock order.
                    claimed = await self._claim(conn, plan.claims)
                    accepted_idx, duplicate_idx = apply_claims(events, plan, claimed)
                    accepted = [events[i] for i in accepted_idx]
                    if accepted:
                        await self._copy_events(conn, accepted)
                        await self._upsert_rollups(conn, rollup_deltas(accepted))
                break
            except (psycopg.errors.DeadlockDetected, psycopg.errors.SerializationFailure):
                # Should be unreachable given the ordering above, but a retry is
                # cheap and a lost batch is not. Surface it loudly so an actual
                # occurrence is investigated rather than silently absorbed.
                obs.flush_errors.labels(kind="deadlock").inc()
                log.warning("flush deadlock on attempt %d/%d", attempt, attempts)
                if attempt == attempts:
                    raise
                await asyncio.sleep(0.01 * attempt)
            except psycopg.Error:
                obs.flush_errors.labels(kind="db").inc()
                raise

        accepted_set = set(accepted_idx)
        duplicate_set = set(duplicate_idx)
        for job, (lo, hi) in zip(jobs, bounds, strict=True):
            a = sum(1 for i in range(lo, hi) if i in accepted_set)
            d = sum(1 for i in range(lo, hi) if i in duplicate_set)
            if not job.future.done():
                job.future.set_result(IngestOutcome(accepted=a, duplicates=d))

        elapsed = time.perf_counter() - started
        obs.flush_latency.observe(elapsed)
        obs.flush_batch_rows.observe(len(events))
        obs.events_accepted.inc(len(accepted_idx))
        obs.events_duplicate.inc(len(duplicate_idx))
        self._stats.record(len(events), len(accepted_idx), len(duplicate_idx), elapsed)

    # -- statements --------------------------------------------------------

    async def _claim(
        self, conn: psycopg.AsyncConnection, claims: list[tuple[int, bytes]]
    ) -> set[tuple[int, bytes]]:
        if not claims:
            return set()
        tenant_ids = [c[0] for c in claims]
        hashes = [c[1] for c in claims]
        async with conn.cursor() as cur:
            await cur.execute(_CLAIM_SQL, (tenant_ids, hashes))
            rows = await cur.fetchall()
        # RETURNING yields only rows that were actually inserted: anything
        # suppressed by ON CONFLICT is absent, which is exactly the duplicate
        # set. One statement decides it; no read-then-write race is possible.
        return {(r["tenant_id"], bytes(r["idem_hash"])) for r in rows}

    async def _copy_events(
        self, conn: psycopg.AsyncConnection, events: list[PreparedEvent]
    ) -> None:
        async with conn.cursor() as cur, cur.copy(_COPY_SQL) as copy:
            copy.set_types(_COPY_TYPES)
            for e in events:
                await copy.write_row(
                    (
                        e.tenant_id,
                        e.metric_id,
                        e.occurred_at,
                        e.quantity,
                        Jsonb(e.properties) if e.properties is not None else None,
                    )
                )

    async def _upsert_rollups(
        self, conn: psycopg.AsyncConnection, deltas: list[RollupDelta]
    ) -> None:
        if not deltas:
            return
        async with conn.cursor() as cur:
            await cur.execute(
                _ROLLUP_SQL,
                (
                    [d.tenant_id for d in deltas],
                    [d.bucket_hour for d in deltas],
                    [d.metric_id for d in deltas],
                    [d.event_count for d in deltas],
                    [d.quantity_sum for d in deltas],
                ),
            )


@dataclass
class _Stats:
    """Cheap in-process counters, exposed on /health/ready for quick triage."""

    batches: int = 0
    rows: int = 0
    accepted: int = 0
    duplicates: int = 0
    total_flush_s: float = 0.0
    max_flush_s: float = 0.0
    recent_batch_sizes: list[int] = field(default_factory=list)

    def record(self, rows: int, accepted: int, duplicates: int, elapsed: float) -> None:
        self.batches += 1
        self.rows += rows
        self.accepted += accepted
        self.duplicates += duplicates
        self.total_flush_s += elapsed
        self.max_flush_s = max(self.max_flush_s, elapsed)
        self.recent_batch_sizes.append(rows)
        if len(self.recent_batch_sizes) > 100:
            del self.recent_batch_sizes[:-100]

    def as_dict(self) -> dict:
        avg_batch = self.rows / self.batches if self.batches else 0
        return {
            "batches": self.batches,
            "rows": self.rows,
            "accepted": self.accepted,
            "duplicates": self.duplicates,
            "avg_batch_rows": round(avg_batch, 1),
            "avg_flush_ms": round(1000 * self.total_flush_s / self.batches, 3)
            if self.batches
            else 0,
            "max_flush_ms": round(1000 * self.max_flush_s, 3),
        }
