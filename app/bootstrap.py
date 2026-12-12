"""API-key hashing and the demo-data bootstrap.

Key format:  usk_<32 url-safe base64 chars>
             ^^^ a fixed, greppable prefix so a leaked key is recognisable in
             logs and so secret scanners can be configured for it.

Only sha256(key) is persisted. There is no "decrypt the key" path by design --
a database dump does not yield working credentials.

Why sha256 and not bcrypt/argon2: an API key is a 192-bit random value, not a
human-chosen password. There is no dictionary to attack, so the slow-hash
property that makes bcrypt valuable for passwords buys nothing here, while
costing ~100ms of CPU on every single authenticated request. Fast hash + high
entropy is the correct tradeoff for machine credentials.
"""

from __future__ import annotations

import hashlib
import logging
import secrets

import psycopg

log = logging.getLogger("bootstrap")

KEY_PREFIX = "usk_"
_PREFIX_VISIBLE_CHARS = 12  # "usk_" + 8 chars, enough to identify, useless to replay


def generate_api_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(24)


def hash_api_key(key: str) -> bytes:
    """Hash a key for storage/lookup.

    Returns raw 32 bytes (bytea), not hex: half the storage and half the index
    size, and comparison is a memcmp either way.
    """
    return hashlib.sha256(key.encode("utf-8")).digest()


def key_prefix(key: str) -> str:
    return key[:_PREFIX_VISIBLE_CHARS]


# Metric registry seeded at bootstrap. Chosen to look like a real voice-AI
# usage product: a mix of call-count metrics and duration/volume metrics, so
# that quantity means something other than 1 for some of them.
DEFAULT_METRICS: list[tuple[str, str]] = [
    ("api.request", "count"),
    ("call.started", "count"),
    ("call.completed", "count"),
    ("call.duration", "millisecond"),
    ("asr.audio", "millisecond"),
    ("tts.characters", "character"),
    ("llm.input_tokens", "token"),
    ("llm.output_tokens", "token"),
    ("telephony.minutes", "millisecond"),
    ("webhook.delivered", "count"),
    ("storage.recording", "byte"),
    ("transcript.generated", "count"),
]

# Deterministic LOCAL-ONLY credentials so the README, the test suite and the k6
# scripts can all refer to the same keys without a copy/paste step. These are
# not secrets: they only ever exist in a throwaway local database created by
# `make up`. Production keys come from generate_api_key().
DEMO_TENANT_PUBLIC_ID = "ten_demo"
DEMO_WRITE_KEY = "usk_demo_write_000000000000000000000000"
DEMO_READ_KEY = "usk_demo_read_0000000000000000000000000"


def upsert_metrics(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO metrics (key, unit) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
            DEFAULT_METRICS,
        )


def upsert_tenant(
    conn: psycopg.Connection, public_id: str, name: str, plan: str = "standard"
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO tenants (public_id, name, plan) VALUES (%s, %s, %s)
            ON CONFLICT (public_id) DO UPDATE SET name = EXCLUDED.name
            RETURNING tenant_id
            """,
            (public_id, name, plan),
        )
        return cur.fetchone()[0]


def upsert_api_key(conn: psycopg.Connection, tenant_id: int, key: str, scopes: list[str]) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO api_keys (tenant_id, key_hash, key_prefix, scopes)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (key_hash) DO UPDATE
                SET scopes = EXCLUDED.scopes, revoked_at = NULL
            """,
            (tenant_id, hash_api_key(key), key_prefix(key), scopes),
        )


def bootstrap_demo(settings) -> None:
    """Idempotently create the metric registry and one demo tenant + keys."""
    with psycopg.connect(settings.admin_dsn) as conn:
        upsert_metrics(conn)
        tenant_id = upsert_tenant(conn, DEMO_TENANT_PUBLIC_ID, "Demo Tenant", "enterprise")
        upsert_api_key(conn, tenant_id, DEMO_WRITE_KEY, ["write"])
        upsert_api_key(conn, tenant_id, DEMO_READ_KEY, ["read"])
        conn.commit()

    log.info("demo tenant %s (id=%d) ready", DEMO_TENANT_PUBLIC_ID, tenant_id)
    log.info("  write key: %s", DEMO_WRITE_KEY)
    log.info("  read  key: %s", DEMO_READ_KEY)
