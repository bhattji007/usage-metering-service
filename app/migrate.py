"""Migration runner.

Deliberately ~150 lines instead of Alembic. The schema here is partitioned DDL
plus role/grant management; Alembic's autogenerate cannot model partitions,
policies or grants, so it would be hand-written SQL inside Alembic wrappers
either way. A plain ordered-SQL runner with a checksum ledger gives the same
safety (ordering, exactly-once, drift detection) with no hidden behaviour.

Guarantees:
  * exactly once   - applied files are recorded in schema_migrations
  * ordered        - lexicographic by filename (0001_, 0002_, ...)
  * atomic per file- each file runs in its own transaction
  * drift-detected - a sha256 mismatch on an applied file is a hard error
  * concurrency-safe - a session advisory lock means N api replicas starting at
                       once cannot interleave migrations
"""

from __future__ import annotations

import hashlib
import logging
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
from psycopg import sql

from app.config import get_settings

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
log = logging.getLogger("migrate")

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "db" / "migrations"

# Arbitrary but fixed; any other process taking this lock is another migrator.
MIGRATION_LOCK_ID = 0x1F5E_2A01


def _ensure_database(settings) -> None:
    """CREATE DATABASE if absent. Must run outside a transaction."""
    with psycopg.connect(settings.maintenance_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (settings.postgres_db,))
        if cur.fetchone():
            return
        log.info("creating database %s", settings.postgres_db)
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(settings.postgres_db)))


def _ensure_roles(conn: psycopg.Connection, settings) -> None:
    """Create/refresh the two runtime roles.

    Roles are cluster-global, so this is idempotent across databases. Passwords
    are re-applied on every run so rotating the env var is enough to rotate the
    credential.

    `usage_ingest` gets BYPASSRLS because a single COPY batch intentionally
    carries rows for many tenants and because API-key resolution happens before
    a tenant is known. `usage_app` explicitly does not.
    """
    roles = [
        (settings.app_db_user, settings.app_db_password, False),
        (settings.ingest_db_user, settings.ingest_db_password, True),
    ]
    with conn.cursor() as cur:
        for name, password, bypass_rls in roles:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,))
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                        sql.Identifier(name), sql.Literal(password)
                    )
                )
                log.info("created role %s", name)
            else:
                cur.execute(
                    sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                        sql.Identifier(name), sql.Literal(password)
                    )
                )
            cur.execute(
                sql.SQL("ALTER ROLE {} WITH {}").format(
                    sql.Identifier(name),
                    sql.SQL("BYPASSRLS" if bypass_rls else "NOBYPASSRLS"),
                )
            )
            cur.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    sql.Identifier(settings.postgres_db), sql.Identifier(name)
                )
            )


def _ensure_ledger(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                filename    text        PRIMARY KEY,
                checksum    text        NOT NULL,
                applied_at  timestamptz NOT NULL DEFAULT now(),
                duration_ms integer     NOT NULL
            )
            """
        )


def _apply_migrations(conn: psycopg.Connection) -> int:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not files:
        raise RuntimeError(f"no migrations found in {MIGRATIONS_DIR}")

    with conn.cursor() as cur:
        cur.execute("SELECT filename, checksum FROM schema_migrations")
        applied = {r[0]: r[1] for r in cur.fetchall()}

    count = 0
    for path in files:
        body = path.read_text()
        checksum = hashlib.sha256(body.encode()).hexdigest()

        if path.name in applied:
            if applied[path.name] != checksum:
                raise RuntimeError(
                    f"migration {path.name} changed after being applied "
                    f"(recorded {applied[path.name][:12]}, now {checksum[:12]}). "
                    "Migrations are immutable -- add a new file instead."
                )
            continue

        log.info("applying %s", path.name)
        started = datetime.now(UTC)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(body)
                cur.execute(
                    "INSERT INTO schema_migrations (filename, checksum, duration_ms) "
                    "VALUES (%s, %s, %s)",
                    (
                        path.name,
                        checksum,
                        int((datetime.now(UTC) - started).total_seconds() * 1000),
                    ),
                )
        count += 1
    return count


def _ensure_partitions(conn: psycopg.Connection, settings) -> None:
    """Pre-create partitions so the write path never has to run DDL.

    Creating a partition takes an ACCESS EXCLUSIVE lock on the parent. Doing
    that lazily, from an ingest request, would stall every concurrent writer
    mid-burst. So it happens here at startup and on a background timer.
    """
    today = datetime.now(UTC).date()
    start = today - timedelta(days=settings.partition_backfill_days)
    end = today + timedelta(days=settings.partition_lookahead_days)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT ensure_events_partitions(%s, %s)", (start, end))
        events_n = cur.fetchone()[0]
        cur.execute("SELECT ensure_rollup_partitions(%s, %s)", (start, end))
        rollup_n = cur.fetchone()[0]
    log.info("partitions ensured: %d daily event, %d monthly rollup", events_n, rollup_n)


def main() -> int:
    settings = get_settings()
    _ensure_database(settings)

    with psycopg.connect(settings.admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            # Blocks (does not fail) if another migrator holds it.
            cur.execute("SELECT pg_advisory_lock(%s)", (MIGRATION_LOCK_ID,))
        try:
            _ensure_roles(conn, settings)
            _ensure_ledger(conn)
            applied = _apply_migrations(conn)
            _ensure_partitions(conn, settings)
            log.info("migrations complete (%d newly applied)", applied)
        finally:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (MIGRATION_LOCK_ID,))

    if os.getenv("BOOTSTRAP_DEMO", "1") == "1":
        from app.bootstrap import bootstrap_demo

        bootstrap_demo(settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
