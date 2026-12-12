"""Metric-name registry with an in-process cache.

Events store `metric_id smallint`, but the API speaks metric *names*. Something
has to translate, on every ingested event, without a database round trip --
otherwise the translation costs more than the write.

The registry is a write-through cache. It is correct under concurrency because
the database, not the cache, owns uniqueness: two workers registering the same
new metric simultaneously both end up with the same id, because the insert is
ON CONFLICT DO NOTHING followed by a read of whatever won.
"""

from __future__ import annotations

import asyncio
import logging

log = logging.getLogger(__name__)


class UnknownMetricError(KeyError):
    pass


class MetricRegistry:
    def __init__(self, db, auto_register: bool = True) -> None:
        self._db = db
        self._auto_register = auto_register
        self._by_key: dict[str, int] = {}
        self._by_id: dict[int, str] = {}
        # Serialises *registration*, not lookup. Lookups are plain dict reads on
        # the event loop thread and need no synchronisation at all.
        self._register_lock = asyncio.Lock()

    async def load(self) -> None:
        """Warm the cache at startup. The registry is tens of rows."""
        async with self._db.write() as conn, conn.cursor() as cur:
            await cur.execute("SELECT metric_id, key FROM metrics")
            rows = await cur.fetchall()
        self._by_key = {r["key"]: r["metric_id"] for r in rows}
        self._by_id = {r["metric_id"]: r["key"] for r in rows}
        log.info("metric registry loaded: %d metrics", len(self._by_key))

    def id_for_cached(self, key: str) -> int | None:
        return self._by_key.get(key)

    def name_for(self, metric_id: int) -> str:
        return self._by_id.get(metric_id, f"metric:{metric_id}")

    def known_metrics(self) -> dict[str, int]:
        return dict(self._by_key)

    async def resolve(self, key: str) -> int:
        """Return the metric_id for `key`, registering it if allowed."""
        cached = self._by_key.get(key)
        if cached is not None:
            return cached

        if not self._auto_register:
            raise UnknownMetricError(key)

        async with self._register_lock:
            # Re-check: another coroutine may have registered it while we waited.
            cached = self._by_key.get(key)
            if cached is not None:
                return cached

            async with self._db.write() as conn, conn.cursor() as cur:
                # DO NOTHING + a separate SELECT, rather than DO UPDATE ...
                # RETURNING. DO UPDATE would bump the row version on every
                # concurrent registration attempt, creating pointless bloat and
                # lock contention on a table that should be effectively static.
                await cur.execute(
                    "INSERT INTO metrics (key) VALUES (%s) ON CONFLICT (key) DO NOTHING",
                    (key,),
                )
                await cur.execute("SELECT metric_id FROM metrics WHERE key = %s", (key,))
                row = await cur.fetchone()

            if row is None:  # pragma: no cover - would mean the insert vanished
                raise UnknownMetricError(key)

            metric_id = row["metric_id"]
            self._by_key[key] = metric_id
            self._by_id[metric_id] = key
            log.info("registered metric %s -> %d", key, metric_id)
            return metric_id

    async def resolve_many(self, keys: set[str]) -> dict[str, int]:
        """Resolve a batch, touching the database only for genuine misses."""
        out = {k: self._by_key[k] for k in keys if k in self._by_key}
        for key in keys - out.keys():
            out[key] = await self.resolve(key)
        return out
