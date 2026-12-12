#!/usr/bin/env bash
# Destroy and rebuild the local stack from scratch. Dev convenience only.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> tearing down (including volumes)"
# --remove-orphans matters: containers left behind by `docker compose run`
# keep the pgdata volume referenced, so a plain `down -v` silently leaves the
# old database in place and the next migration run fails with a checksum drift
# error that looks like a code bug but is really a stale volume.
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker volume rm -f usage-metering_pgdata >/dev/null 2>&1 || true

echo "==> starting database"
docker compose up -d --build db >/dev/null
until docker compose exec -T db pg_isready -U "${POSTGRES_USER:-postgres}" >/dev/null 2>&1; do
  sleep 1
done

echo "==> migrating"
docker compose run --rm migrate 2>&1 | grep -E '^(INFO|ERROR)' || true

echo "==> starting api"
docker compose up -d --build api >/dev/null
until curl -sf "http://localhost:${API_PORT:-8000}/health/live" >/dev/null 2>&1; do
  sleep 1
done

echo "==> ready: http://localhost:${API_PORT:-8000}/docs"
