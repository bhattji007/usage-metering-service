"""Configuration.

All runtime knobs live here as a single typed object so that (a) they are
discoverable, (b) they are validated at startup rather than at first use, and
(c) the tuning parameters that the benchmarks sweep are named constants instead
of magic numbers scattered through the code.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- Postgres connection -------------------------------------------------
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "usage"

    # Owns the schema, runs migrations, creates roles. Never used to serve
    # requests.
    postgres_admin_user: str = "postgres"
    postgres_admin_password: str = "postgres"

    # The two least-privilege runtime roles. See db/migrations/0005_rls.sql for
    # why there are exactly two and what each may do.
    app_db_user: str = "usage_app"
    app_db_password: str = "app_pw_local"
    ingest_db_user: str = "usage_ingest"
    ingest_db_password: str = "ingest_pw_local"

    # --- Connection pools ----------------------------------------------------
    # Sized against Postgres max_connections (200) divided by API workers (3),
    # with headroom for the seeder and benchmark clients. Postgres backends are
    # processes: more connections than cores does not increase throughput, it
    # increases context switching and lock contention. These numbers assume a
    # 6-core database.
    read_pool_min: int = 2
    read_pool_max: int = Field(default=16, ge=1, le=100)
    write_pool_min: int = 2
    write_pool_max: int = Field(default=8, ge=1, le=100)
    pool_timeout_s: float = 5.0

    # --- Ingest micro-batching ----------------------------------------------
    # The ingest path accumulates events in memory and flushes them with a
    # single COPY. These two bounds define the latency/throughput tradeoff:
    # a request waits at most `max_wait_ms` before its batch is flushed, and a
    # batch never exceeds `max_rows`.
    ingest_batch_max_rows: int = Field(default=5000, ge=1)
    # 0 = pure self-clocking batching (the default, and the right choice for
    # latency). Raise it to add a fixed linger that trades p50 for batch size.
    ingest_batch_max_wait_ms: int = Field(default=0, ge=0)

    # Hard bound on in-flight, not-yet-durable events per API worker. When this
    # is hit the service returns 429 instead of growing memory without limit --
    # shedding load is a feature, an OOM kill is not.
    ingest_queue_max_rows: int = Field(default=50_000, ge=1)

    # --- Event-time acceptance window ---------------------------------------
    # Bounds how far a client may backdate or postdate an event. This is what
    # keeps writes from fanning out across arbitrarily many partitions (and from
    # landing in a partition that retention already dropped).
    max_event_lateness_hours: int = Field(default=168, ge=1)   # 7 days back
    max_event_skew_minutes: int = Field(default=60, ge=1)      # 1 hour forward

    # --- Idempotency ---------------------------------------------------------
    dedup_window_hours: int = Field(default=24, ge=1)
    dedup_sweep_interval_s: int = Field(default=300, ge=10)
    dedup_sweep_batch: int = Field(default=50_000, ge=1000)

    # --- Partition management ------------------------------------------------
    # Partitions are created ahead of need, never on the write path.
    partition_backfill_days: int = 95   # covers the 90-day seed out of the box
    partition_lookahead_days: int = 7
    partition_maintenance_interval_s: int = 3600

    # --- Query guardrails ----------------------------------------------------
    # A tenant must not be able to ask a question whose cost is unbounded.
    max_query_range_days: int = 400
    max_page_size: int = 1000
    default_page_size: int = 100
    query_statement_timeout_ms: int = 10_000

    # --- Service -------------------------------------------------------------
    service_name: str = "usage-metering"
    log_level: str = "info"
    enable_metrics: bool = True
    test_mode: bool = False

    def _dsn(self, user: str, password: str, dbname: str | None = None) -> str:
        db = dbname or self.postgres_db
        return (
            f"postgresql://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{db}"
        )

    @computed_field  # type: ignore[prop-decorator]
    @property
    def admin_dsn(self) -> str:
        return self._dsn(self.postgres_admin_user, self.postgres_admin_password)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def maintenance_dsn(self) -> str:
        """Connection to the `postgres` database, used only to CREATE DATABASE."""
        return self._dsn(self.postgres_admin_user, self.postgres_admin_password, "postgres")

    @computed_field  # type: ignore[prop-decorator]
    @property
    def app_dsn(self) -> str:
        """Read path. RLS enforced; cannot see api_keys."""
        return self._dsn(self.app_db_user, self.app_db_password)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def ingest_dsn(self) -> str:
        """Write + auth path. BYPASSRLS; cannot read events."""
        return self._dsn(self.ingest_db_user, self.ingest_db_password)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
