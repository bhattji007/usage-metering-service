"""Integration test harness.

These tests run against a real PostgreSQL, not a mock or SQLite. That is not
dogma: almost everything worth testing in this service *is* database behaviour
-- partition routing, RLS, ON CONFLICT semantics, COPY, row locking. A fake
would assert that the fake works.

The app is driven in-process through ASGI rather than over HTTP so a failing
test gives a real traceback into application code instead of a status code.
"""

from __future__ import annotations

import os
import secrets
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

TEST_DB = os.getenv("TEST_POSTGRES_DB", "usage_test")


def _test_env() -> dict[str, str]:
    return {
        **os.environ,
        "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "localhost"),
        "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "55432"),
        "POSTGRES_DB": TEST_DB,
        "BOOTSTRAP_DEMO": "1",
        # A 1-second dedup window keeps the idempotency-expiry test fast.
        "DEDUP_WINDOW_HOURS": "1",
    }


@pytest.fixture(scope="session")
def migrated_db():
    """Create and migrate a dedicated test database once per session.

    Run as a subprocess so the migration runner is exercised exactly as it runs
    in production -- including the CREATE DATABASE path, role creation and the
    advisory lock -- rather than being bypassed by importing its internals.
    """
    env = _test_env()
    result = subprocess.run(
        [sys.executable, "-m", "app.migrate"],
        cwd=ROOT, env=env, capture_output=True, text=True,
    )
    if result.returncode != 0:
        pytest.skip(
            "could not reach PostgreSQL for integration tests "
            f"({env['POSTGRES_HOST']}:{env['POSTGRES_PORT']}/{TEST_DB}).\n"
            f"Start it with `make up`.\n{result.stderr[-1500:]}"
        )
    for key, value in env.items():
        os.environ[key] = value

    from app.config import get_settings

    get_settings.cache_clear()
    return get_settings()


@pytest.fixture(scope="session")
def admin_dsn(migrated_db) -> str:
    return migrated_db.admin_dsn


@pytest_asyncio.fixture
async def app_client(migrated_db):
    """A client bound to a fully started app (lifespan included)."""
    from app.main import create_app

    app = create_app()
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            client.app = app  # tests occasionally need app.state
            yield client


@pytest.fixture
def make_tenant(admin_dsn):
    """Create an isolated tenant with its own keys, cleaned up afterwards.

    Every test gets fresh tenants so tests never see each other's events and can
    run in any order.
    """
    from app.bootstrap import upsert_api_key, upsert_tenant

    created: list[int] = []

    def _make(scopes: list[str] | None = None) -> dict:
        suffix = secrets.token_hex(6)
        key = f"usk_test_{suffix}"
        with psycopg.connect(admin_dsn) as conn:
            tenant_id = upsert_tenant(conn, f"ten_test_{suffix}", f"Test {suffix}")
            upsert_api_key(conn, tenant_id, key, scopes or ["read", "write"])
            conn.commit()
        created.append(tenant_id)
        return {
            "tenant_id": tenant_id,
            "public_id": f"ten_test_{suffix}",
            "key": key,
            "auth": {"Authorization": f"Bearer {key}"},
        }

    yield _make

    with psycopg.connect(admin_dsn, autocommit=True) as conn, conn.cursor() as cur:
        for tenant_id in created:
            cur.execute("DELETE FROM events WHERE tenant_id = %s", (tenant_id,))
            cur.execute("DELETE FROM usage_rollup_hourly WHERE tenant_id = %s", (tenant_id,))
            cur.execute("DELETE FROM ingest_keys WHERE tenant_id = %s", (tenant_id,))
            cur.execute("DELETE FROM tenants WHERE tenant_id = %s", (tenant_id,))
