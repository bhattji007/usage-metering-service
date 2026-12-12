"""Prometheus instrumentation.

Chosen so that the three questions you actually ask during an incident are
answerable without attaching a debugger:

  1. Is the service slow, or is the database slow?      -> http vs flush latency
  2. Are we shedding load, and since when?              -> queue depth, 429s
  3. Are reads hitting the rollup or falling through?   -> query_source label

Histogram buckets are hand-picked for this workload rather than left at the
client-library defaults, which top out at 10s and have almost no resolution
below 100ms -- useless for an API whose p99 target is single-digit
milliseconds.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

_LATENCY_BUCKETS = (
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
)

http_requests = Counter(
    "usage_http_requests_total",
    "HTTP requests by route and status class.",
    ["method", "route", "status"],
)

http_latency = Histogram(
    "usage_http_request_seconds",
    "End-to-end HTTP request latency.",
    ["method", "route"],
    buckets=_LATENCY_BUCKETS,
)

# --- ingest ---------------------------------------------------------------

events_accepted = Counter(
    "usage_events_accepted_total", "Events durably committed."
)
events_duplicate = Counter(
    "usage_events_duplicate_total", "Events suppressed by idempotency key."
)
events_rejected = Counter(
    "usage_events_rejected_total", "Events rejected by validation.", ["reason"]
)

flush_latency = Histogram(
    "usage_ingest_flush_seconds",
    "Time to commit one micro-batch (key claim + COPY + rollup upsert).",
    buckets=_LATENCY_BUCKETS,
)

flush_batch_rows = Histogram(
    "usage_ingest_flush_rows",
    "Rows per flushed micro-batch. If this sits at 1, batching is not working "
    "and throughput will be ~7x lower than it should be.",
    buckets=(1, 10, 50, 100, 500, 1000, 2500, 5000, 10000),
)

flush_errors = Counter(
    "usage_ingest_flush_errors_total", "Failed flush transactions.", ["kind"]
)

ingest_queue_rows = Gauge(
    "usage_ingest_queue_rows",
    "Events accepted by the API but not yet committed. Sustained growth here is "
    "the earliest warning that the database is the bottleneck.",
)

backpressure_rejections = Counter(
    "usage_ingest_backpressure_total",
    "Requests rejected with 429 because the in-memory queue was full.",
)

# --- query ----------------------------------------------------------------

query_latency = Histogram(
    "usage_query_seconds",
    "Read query latency, labelled by which storage answered it.",
    ["endpoint", "source"],
    buckets=_LATENCY_BUCKETS,
)

query_source = Counter(
    "usage_query_source_total",
    "Planner routing decisions. A rising 'raw' share means queries are getting "
    "more expensive and the rollup is no longer covering the workload.",
    ["endpoint", "source"],
)

# --- housekeeping ---------------------------------------------------------

dedup_keys_swept = Counter(
    "usage_dedup_keys_swept_total", "Expired idempotency keys deleted by the TTL sweep."
)

partitions_created = Counter(
    "usage_partitions_created_total", "Partitions created by maintenance.", ["table"]
)

default_partition_rows = Gauge(
    "usage_default_partition_rows",
    "Rows in events_default. MUST be zero: anything here means a partition was "
    "missing when a write landed.",
)
