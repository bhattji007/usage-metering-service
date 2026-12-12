"""Connection pooling and the tenant-scoping primitive.

Two pools, not one. The split is a security boundary, not an optimisation:

  read_pool   -> role `usage_app`,    RLS enforced, SELECT only
  write_pool  -> role `usage_ingest`, BYPASSRLS, INSERT/UPDATE only

A bug in query construction cannot leak across tenants because the read role is
physically incapable of returning another tenant's rows. A bug in the ingest
path cannot leak data because the write role has no SELECT on events at all.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import psycopg
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import Settings

log = logging.getLogger(__name__)


class Database:
    """Owns both pools and their lifecycle."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self.read_pool: AsyncConnectionPool | None = None
        self.write_pool: AsyncConnectionPool | None = None

    async def open(self) -> None:
        s = self._settings

        # `open=False` then an explicit `await open(wait=...)` is deliberate:
        # it makes connection failures surface at startup (and fail the
        # container healthcheck) instead of as a 500 on the first request.
        self.read_pool = AsyncConnectionPool(
            conninfo=s.app_dsn,
            min_size=s.read_pool_min,
            max_size=s.read_pool_max,
            timeout=s.pool_timeout_s,
            max_idle=300,
            open=False,
            kwargs={
                "autocommit": False,  # reads run in explicit txns: SET LOCAL needs one
                "row_factory": dict_row,
                # Statement timeout is set on the *connection*, so a pathological
                # query cannot pin a backend forever. Guardrails in the query
                # layer are the first defence; this is the backstop.
                "options": f"-c statement_timeout={s.query_statement_timeout_ms}",
            },
            name="read",
        )
        self.write_pool = AsyncConnectionPool(
            conninfo=s.ingest_dsn,
            min_size=s.write_pool_min,
            max_size=s.write_pool_max,
            timeout=s.pool_timeout_s,
            max_idle=300,
            open=False,
            kwargs={
                "autocommit": True,  # writer opens its own explicit transactions
                "row_factory": dict_row,
            },
            name="write",
        )

        await self.read_pool.open(wait=True, timeout=30)
        await self.write_pool.open(wait=True, timeout=30)
        log.info(
            "pools open read=%d/%d write=%d/%d",
            s.read_pool_min, s.read_pool_max, s.write_pool_min, s.write_pool_max,
        )

    async def close(self) -> None:
        for pool in (self.read_pool, self.write_pool):
            if pool is not None:
                await pool.close()

    # -- read path -----------------------------------------------------------

    @asynccontextmanager
    async def tenant_read(self, tenant_id: int) -> AsyncIterator[psycopg.AsyncCursor]:
        """Yield a cursor scoped to exactly one tenant by RLS.

        `SET LOCAL` -- not `SET` -- is the critical detail. On a *pooled*
        connection a session-level SET would survive past this request and leak
        the previous caller's tenant scope into the next one. SET LOCAL is
        reverted on COMMIT/ROLLBACK, so the scope cannot outlive the
        transaction. That is also why reads are not autocommit: SET LOCAL
        outside a transaction block is a no-op *with only a warning*, which
        would silently disable isolation.
        """
        if self.read_pool is None:  # pragma: no cover - programming error
            raise RuntimeError("database not opened")

        async with self.read_pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    # set_config(..., is_local => true) is the function form of
                    # SET LOCAL and, unlike SET LOCAL, accepts a bound parameter
                    # -- so the tenant id can never be string-interpolated into
                    # SQL even in principle.
                    await cur.execute(
                        "SELECT set_config('app.tenant_id', %s, true)",
                        (str(tenant_id),),
                    )
                    yield cur

    # -- write / auth path ----------------------------------------------------

    @asynccontextmanager
    async def write(self) -> AsyncIterator[AsyncConnection]:
        if self.write_pool is None:  # pragma: no cover - programming error
            raise RuntimeError("database not opened")
        async with self.write_pool.connection() as conn:
            yield conn

    async def healthy(self) -> bool:
        try:
            async with self.write() as conn, conn.cursor() as cur:
                await cur.execute("SELECT 1")
                return (await cur.fetchone()) is not None
        except Exception:  # noqa: BLE001 - health check must never raise
            log.exception("health check failed")
            return False
