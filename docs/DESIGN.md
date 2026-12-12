# Design notes

The README covers what was built. This covers **what was considered and
rejected**, because for most of these decisions the rejected option is the one
a reviewer would reach for first.

---

## 1. Partitioning

### Rejected: no partitioning

A single 50M-row heap works. At 500M it does not, and the failure modes arrive
together:

- Retention becomes `DELETE FROM events WHERE occurred_at < ...` — hours of
  work, massive WAL, and bloat that autovacuum then has to chase.
- Index height grows with total row count, so every lookup pays for history
  nobody queries.
- `ANALYZE` and `VACUUM` rescan cold data forever.

Partitioning converts retention from an O(n) `DELETE` into an O(1) `DROP TABLE`.
That alone justifies it.

### Rejected: HASH partitioning by `tenant_id`

Tempting because the workload is tenant-scoped. It fails on the dominant query:
"my usage between A and B" would prune to one tenant's partition and then scan
**all of time** inside it. Range-on-time prunes to the days in the window
regardless of tenant count — measured at `Subplans Removed: 96` of 104.

It also makes retention impossible by `DROP` (every partition holds all time
periods), and a Zipfian tenant distribution guarantees unbalanced partitions:
tenant 1 holds 12.6% of all events, so its hash partition would be ~60× the
median.

### Rejected: composite — RANGE by time, HASH subpartition by tenant

Genuinely attractive: time pruning *and* write spread across subpartitions.
Rejected for this scope because 90 days × 16 hash buckets = 1,440 partitions,
and partition count has real costs — planning time, per-partition statistics,
lock acquisition during `ATTACH`/`DETACH`, and `max_locks_per_transaction`
pressure on queries that touch many of them. Writes are not currently
partition-bound (they are HTTP-bound), so it would be complexity bought for a
problem not yet present. It is the right next step when single-partition write
contention actually appears.

### Rejected: partition by `received_at`

Better write locality — all writes land in today's partition, never scattered.
But pruning only helps when the pruning column is the one users filter on, and
users ask about *when usage happened*. With `received_at` as the key, "last
Tuesday" must scan every partition because a late-arriving Tuesday event could
be anywhere.

Chose `occurred_at` and bounded the scatter instead, by clamping accepted event
times to `[now − 7d, now + 1h]`. The clamp is what makes the choice safe: without
it, a client could create partitions years out or target a range retention
already dropped.

### Rejected: monthly partitions

~16.7M rows per partition, 3 partitions for the whole dataset. Fewer objects,
but retention granularity drops to a month and per-partition indexes stop fitting
in cache. Daily gives ~555k rows per partition and makes "drop one day" possible.

The cost — a 90-day query touching 90 partitions — is the exact cost the rollup
table exists to avoid.

---

## 2. Pre-aggregation

### Rejected: no rollup, index-only aggregation

Measured: 7,278 ms and a 69 MB disk spill for one dashboard query on the whale
tenant. At 10× data it is 70 seconds. The read path cannot be built on this.

### Rejected: materialized view with periodic REFRESH

`REFRESH MATERIALIZED VIEW CONCURRENTLY` rebuilds the *entire* view. At 9.7M
rollup rows that is minutes of work to incorporate seconds of new data, and the
data is stale between refreshes by construction. Incremental maintenance is the
only shape that works here.

### Rejected: triggers on `events`

A row-level trigger fires 50M times during a seed. A statement-level trigger
with transition tables would work, but it is invisible control flow: the
rollup update would not appear anywhere in the application code, and debugging
a wrong total means discovering the trigger first. Explicit beats magic for
something that produces invoices.

### Rejected: asynchronous materializer with a watermark

A background worker aggregating `WHERE ingest_seq > watermark` is the standard
pattern and it has a subtle, well-known bug: sequence values are assigned before
commit and commit out of order, so a worker that advances its watermark past a
value whose transaction has not yet committed **permanently loses** those
events. Correct versions need a commit-time-ordered watermark with a safety lag
— meaning the rollup is stale by that lag, and the API must union rollup + raw
for the recent window.

Chose synchronous same-transaction upsert: exact, no lag, no union, and reads
never have to reason about freshness. The accepted cost is row-lock contention
on hot `(tenant, hour, metric)` rows, which is documented as the first thing to
break at 10× and has a known fix (append-only delta table + compactor).

### Rejected: TimescaleDB continuous aggregates

This is exactly what Timescale does, and better. Rejected because the brief
specifies PostgreSQL and an extension that may not be available on a managed
instance is a deployment constraint, not a design win. The hand-rolled version
also makes the mechanics inspectable, which matters more here.

### Why hourly, not daily or minute

Hourly is the finest granularity anyone aggregates for billing. Daily buckets
make hourly queries impossible; minute buckets multiply rollup rows by 60 for a
granularity nobody bills on. Daily and monthly are derived by summing 24 or
~720 hourly rows — trivial. Sub-hour questions fall through to raw events, which
are fast for short ranges anyway.

---

## 3. Idempotency

### Rejected: `UNIQUE (tenant_id, idempotency_key)` on `events`

Covered in the README. The decisive point is the one that is easy to miss: a
unique index on a partitioned table **must include the partition key**, so it
silently degrades to per-partition uniqueness. The constraint would appear to
work in testing and fail in production at partition boundaries.

### Rejected: Redis for dedup

Right answer at high scale, and named as the fix in the 10× section. Rejected
*now* because it adds a second stateful system to the deployment for a
correctness property that Postgres can hold transactionally. Dedup in Redis and
the write in Postgres means a crash between them either double-counts or drops —
the exact bug being prevented. Keeping both in one transaction removes the
failure mode entirely, at the cost of a size ceiling.

### Rejected: storing the raw key text

A 128-bit BLAKE2b digest is fixed-width, so the index is dense and comparisons
are `memcmp` rather than collation-aware string comparison. Collision
probability at 10¹² keys is ~10⁻¹⁵, which is orders of magnitude below the
probability of the double-billing event being prevented. Stated explicitly
because "we hash and accept a collision risk" should be a conscious decision.

---

## 4. Ingest path

### Rejected: `INSERT ... VALUES` per request

The naive path. Would be fine — the measurement showed the database is not the
bottleneck at this scale. Kept `COPY` anyway because it is the cheapest bulk
path Postgres offers and costs nothing to use, and because the bounded queue in
front of it is independently necessary for backpressure.

### Rejected: fire-and-forget (202 Accepted)

Would make writes look dramatically faster by moving the durability cost out of
the response. It is a lie to the client: a 202 followed by a process crash loses
events the client believes are recorded, and a usage-metering product cannot
silently under-bill.

### Rejected: a durable queue (Kafka/SQS) in front of Postgres

The correct architecture at high volume, and the honest reason it is not here is
scope: the brief asks for a service and a database, and adding a broker means
the submission is partly about operating a broker. The design does not preclude
it — `IngestWriter` is the seam where a broker consumer would attach.

### Rejected: fixed linger (Kafka's `linger.ms`)

Adds its delay to *every* request, including when the system is idle and there
is nothing to batch with. Self-clocking batching — flush what is queued, then
flush whatever arrived during that flush — gets the same coalescing under load
with zero added latency when idle. `INGEST_BATCH_MAX_WAIT_MS` exists for
deployments that want the trade and defaults to 0.

*(Postscript: the A/B showed cross-request coalescing is worth ~3% on this
hardware. See BENCHMARKS § 5. The mechanism is retained for environments with
real commit latency, and for its queue.)*

### Rejected: unbounded in-memory queue

Answers 200 to traffic it cannot absorb, grows the heap, and loses everything
when the OOM killer arrives. A bounded queue that returns 429 with `Retry-After`
is a strictly better failure: the client knows, and backs off.

---

## 5. Tenant isolation

### Rejected: application-level `WHERE tenant_id = ?` only

One forgotten clause from a cross-tenant leak, and the forgotten clause is
usually in the query someone added in a hurry. RLS makes the database refuse,
independently of application correctness.

### Rejected: schema-per-tenant

Strong isolation, and it does not scale to 500+ tenants: 500 schemas × every
table × every index is tens of thousands of objects, migrations become a loop
that can partially fail, and connection pooling has to be per-schema. It is the
right model at ~10 large tenants, not at 500 or 50,000.

### Rejected: database-per-tenant

Same reasoning, more extreme. Also makes cross-tenant operational queries
("which tenants are hot?") impossible without federation.

### Rejected: one role with RLS for everything

The ingest path genuinely needs to write for many tenants in one transaction and
to resolve an API key *before* a tenant is known — neither is expressible under
a single-tenant RLS scope. Two roles make the privilege boundary match the
actual access pattern, and give the stronger property that the write role has
**no `SELECT` on `events` at all**.

### A subtlety worth recording

Privileges on a partition are checked **independently of the parent**. Granting
`SELECT ON ALL TABLES IN SCHEMA public` would let the read role address
`events_20261212` directly and bypass the policy attached to `events`. Grants
here are explicit and parent-only, and there is a test that confirms a partition
cannot be read directly.

The same applies to `SECURITY DEFINER`: `default_partition_rows()` pins
`search_path`, because a `SECURITY DEFINER` function with a mutable search_path
is a textbook privilege-escalation vector.

---

## 6. Consistency model, stated plainly

| Property | Guarantee |
|---|---|
| Event durability | Committed before the response. A 200 means on disk. |
| Delivery | At-least-once from the client; idempotency key makes it effectively-once within the dedup window |
| Rollup vs raw | **Exactly consistent** — same transaction, no lag |
| Read isolation | Read Committed; each request sees a consistent snapshot |
| Cross-request ordering | None promised. Events are timestamped, not sequenced |
| Dedup window | Bounded (default 24 h). Beyond it, a duplicate is accepted |
| Auth cache | Up to 60 s stale on revocation. Documented, bounded, and clearable by restart |

The two places this is weaker than "perfect" — the dedup window and the auth
TTL — are bounded, documented, and were chosen over unbounded storage and a
pub/sub invalidation channel respectively.

---

## 7. Things deliberately not built

| Not built | Why |
|---|---|
| Per-tenant rate limiting | Modelled (`tenants.rate_limit_eps`) but enforcing it correctly across N worker processes needs a shared counter; a per-worker limiter would silently multiply the limit by N and be worse than nothing |
| Event deletion / GDPR erasure | Real requirement for this product class; needs a tombstone + rollup-adjustment design, not a `DELETE` |
| Usage alerts / quota enforcement | Product surface, not infrastructure |
| GIN index on `properties` | No query needs it today. ~3 GB at 50M rows and it slows every insert. Add when a query demands it, not before |
| Read replicas | Trivially addable (reads are already on a separate pool and role) but untestable in a single-container submission |
| gRPC / protobuf ingest | Would address the measured HTTP bottleneck; a different submission |

---

## 8. If this were going to production tomorrow

In order:

1. **Enforce rate limits** with a shared counter. A single tenant can currently
   consume the whole ingest budget.
2. **Replace the synchronous rollup upsert** with delta + compactor, and measure
   where the crossover actually is.
3. **Alert on `events_default` being non-empty** — already exposed on
   `/health/ready` and as a Prometheus gauge, but needs an actual alert. A
   non-zero value is silent data-placement corruption.
4. **Alert on the `raw` share of `usage_query_source_total`.** A rise means
   queries stopped hitting the rollup and the read path is degrading.
5. **Retention job.** `drop_events_partitions_before()` exists and is tested but
   nothing calls it on a schedule.
6. **Key rotation runbook.** Hashing and revocation work; there is no documented
   rotation procedure.
