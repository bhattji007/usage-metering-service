"""API-key authentication and tenant resolution.

Every request's tenant comes from here and from nowhere else. There is no
`tenant_id` path parameter, query parameter or header anywhere in the API --
not as a convenience, not for admin tooling. If the tenant were ever an input,
tenant isolation would reduce to "did we remember to check it", which is the
bug class this entire design is built to make impossible.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.bootstrap import hash_api_key

log = logging.getLogger(__name__)

_bearer = HTTPBearer(auto_error=False, description="API key: Authorization: Bearer usk_...")


@dataclass(frozen=True, slots=True)
class Principal:
    tenant_id: int
    tenant_public_id: str
    scopes: frozenset[str]
    rate_limit_eps: int


@dataclass
class _CacheEntry:
    principal: Principal | None       # None == a known-bad key (negative cache)
    expires_at: float = field(default=0.0)


class ApiKeyAuthenticator:
    """Resolves bearer tokens to tenants, with a small in-process TTL cache.

    WHY CACHE
        Without it every request -- including every event in a write-heavy
        workload -- costs an extra round trip and an index lookup purely to
        learn something that changes approximately never.

    WHY A SHORT TTL AND NOT INVALIDATION
        Correct invalidation across N API worker processes needs a pub/sub
        channel (LISTEN/NOTIFY or Redis). A 60s TTL gets a bounded, explainable
        staleness window for zero moving parts. The tradeoff is stated plainly:
        a revoked key keeps working for up to 60 seconds. For an incident where
        that is unacceptable, restarting the API clears the cache immediately.

    WHY NEGATIVE CACHING
        Without it, a client looping with a wrong key turns every retry into a
        database query -- an unauthenticated caller should not be able to
        generate database load.
    """

    def __init__(self, db, ttl_s: float = 60.0, negative_ttl_s: float = 10.0) -> None:
        self._db = db
        self._ttl = ttl_s
        self._negative_ttl = negative_ttl_s
        self._cache: dict[bytes, _CacheEntry] = {}

    def _evict_expired(self, now: float) -> None:
        # The key space is bounded by the number of distinct keys actually used,
        # but a hostile client can enumerate garbage keys, so expired entries
        # are swept rather than left to grow.
        if len(self._cache) < 10_000:
            return
        for k in [k for k, v in self._cache.items() if v.expires_at <= now]:
            self._cache.pop(k, None)

    async def resolve(self, token: str) -> Principal | None:
        key_hash = hash_api_key(token)
        now = time.monotonic()

        cached = self._cache.get(key_hash)
        if cached is not None and cached.expires_at > now:
            return cached.principal

        self._evict_expired(now)

        async with self._db.write() as conn, conn.cursor() as cur:
            # Joined and filtered in SQL rather than fetched-then-checked so an
            # inactive tenant or revoked key simply produces no row.
            await cur.execute(
                """
                SELECT k.tenant_id, k.scopes, t.public_id, t.rate_limit_eps
                FROM api_keys k
                JOIN tenants t ON t.tenant_id = k.tenant_id
                WHERE k.key_hash = %s
                  AND k.revoked_at IS NULL
                  AND t.is_active
                """,
                (key_hash,),
            )
            row = await cur.fetchone()

        principal = (
            Principal(
                tenant_id=row["tenant_id"],
                tenant_public_id=row["public_id"],
                scopes=frozenset(row["scopes"]),
                rate_limit_eps=row["rate_limit_eps"],
            )
            if row
            else None
        )
        ttl = self._ttl if principal else self._negative_ttl
        self._cache[key_hash] = _CacheEntry(principal=principal, expires_at=now + ttl)
        return principal

    def invalidate_all(self) -> None:
        self._cache.clear()


async def get_principal(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> Principal:
    if credentials is None or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    principal = await request.app.state.authenticator.resolve(credentials.credentials)
    if principal is None:
        # Identical response for "no such key", "revoked key" and "inactive
        # tenant": distinguishing them would let a caller probe which keys exist.
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid or revoked API key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return principal


def require_scope(scope: str):
    """Dependency factory enforcing a single scope.

    Separate read and write scopes mean an analytics dashboard's key cannot be
    used to forge usage, and an SDK's ingest key cannot be used to read a
    tenant's full history.
    """

    async def _dependency(principal: Principal = Depends(get_principal)) -> Principal:
        if scope not in principal.scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"API key lacks required scope '{scope}'",
            )
        return principal

    return _dependency


require_write = require_scope("write")
require_read = require_scope("read")
