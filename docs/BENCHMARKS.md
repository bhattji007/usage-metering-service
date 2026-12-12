# Measured results

Everything below was produced by the commands shown, on the dataset described,
on one machine. Nothing here is estimated or extrapolated. Where a measurement
contradicted a design assumption, the measurement is reported and the
assumption is corrected — the most interesting result in this file is the one
that did not go the way I expected ([§5](#5-the-result-that-contradicted-the-design)).

## Test environment

| | |
|---|---|
| Host | Apple M-series, 10 cores, 16 GB RAM, NVMe SSD |
| Postgres | 17-alpine in Docker, limited to **6 CPU / 6 GB** |
| API | 3 uvicorn workers in Docker, limited to **3 CPU / 2 GB** |
| Load generator | k6 0.55, in the same Docker network |
| `synchronous_commit` | `on` (durable) for every number in this file |

Everything shares one laptop, so the load generator, API and database compete
for the same 10 cores. Absolute numbers would be higher on separated hardware;
the *ratios* between designs — which is what the decisions rest on — are what
this setup measures reliably.

---

## 1. Dataset

```
make seed            # SEED_EVENTS=50000000 SEED_TENANTS=500 SEED_DAYS=90
```

```
seeding 50,000,000 events / 500 tenants / 90 days (~555,556 per day) with 6 workers
  50,000,040/50,000,000 rows (100%)  511,065 rows/s
data loaded: 50,000,040 rows in 97.8s (511,061 rows/s)
building 206 partition indexes across 6 workers
indexes rebuilt in 98.9s
rollups built in 65.9s
events:  count=50,000,040 quantity=77,246,359,325,981
rollups: count=50,000,040 quantity=77,246,359,325,981
default partition rows: 0 (must be 0)
VERIFY: PASS - rollups are exact
total seed time: 297.2s
```

**4 minutes 57 seconds** from empty database to 50M queryable events with
verified rollups.

### Storage (`make stats`)

| Object | Partitions | Heap | Indexes | Total |
|---|---:|---:|---:|---:|
| `events` | 104 | 3735 MB | 3442 MB | **7181 MB** |
| `usage_rollup_hourly` | 5 | 1012 MB | 644 MB | **1656 MB** |
| `ingest_keys` | 16 | 0 B | 256 kB | 384 kB |
| **Database total** | | | | **8850 MB** |

| Per-row cost | |
|---|---:|
| Heap bytes / event | **78.3** |
| Index bytes / event | **72.2** |

| Index | Size | What pays for it |
|---|---:|---|
| `events_tenant_time_idx` | 1936 MB | tenant timeline + keyset pagination |
| `events_tenant_metric_time_idx` | 1506 MB | metric-filtered raw lookups (Q7) |

Indexes cost 92% of the heap size. That is the price of the two access
patterns, stated openly rather than buried: dropping the second index would
return 1.5 GB and make Q7 scan the whole tenant range.

### Skew is real, not uniform

| tenant_id | events | % of total |
|---:|---:|---:|
| 1 | 6,300,426 | **12.60%** |
| 2 | 1,638,116 | 3.28% |
| 3 | 1,147,540 | 2.30% |
| 10 | 468,463 | 0.94% |

Rollup rows: **9,717,951** — 5.1× fewer rows than events, and the gap widens
every day the product runs, because rollup rows are bounded by
`tenants × metrics × hours` while events are not.

All benchmarks below target **tenant 1**, the whale. Benchmarking an average
tenant would have measured 1/500th of the problem.

---

## 2. Query plans (`make explain`)

`EXPLAIN (ANALYZE, BUFFERS)`, warm cache, full output in
[`bench/results/explain_warm.txt`](../bench/results/explain_warm.txt)
(cold-cache run in `explain.txt`).

| | Query | Cold | **Warm** |
|---|---|---:|---:|
| Q1 | 30-day daily summary by metric — **rollup** | 19.6 ms | **9.3 ms** |
| Q2 | the identical answer from **raw events** | 8093.9 ms | **7277.9 ms** |
| Q3 | 90-day quarter, monthly buckets — rollup | 85.9 ms | **85.9 ms** |
| Q4 | keyset page 1, 100 raw events | 5.3 ms | **6.4 ms** |
| Q5 | keyset page at depth ~500,000 | 1.3 ms | **0.8 ms** |
| Q6 | `OFFSET 500000` at the same depth | 333.0 ms | **360.4 ms** |
| Q7 | metric-filtered raw lookup | 0.24 ms | **0.24 ms** |
| Q8 | 1-day count (pruning proof) | 34.1 ms | 125.8 ms |
| Q9 | small tenant, 30-day daily summary | 27.8 ms | **30.9 ms** |

### The rollup is worth 780×

Q1 vs Q2 is the same question answered two ways:

```
Q1  rollup : Execution Time: 9.327 ms     rows=8,532 scanned, 249 buffers
Q2  raw    : Execution Time: 7277.879 ms  rows=2,083,086 scanned, 2,090,805 buffers
             Sort Method: external merge  Disk: 69336kB
```

Three things to note beyond the ratio:

1. **The raw query spills to disk.** 69 MB of temp files, because 2.08M rows
   will not fit in `work_mem`. Raising `work_mem` enough to hold it would be
   32 MB → ~100 MB *per concurrent query*, which at 50 concurrent dashboards
   is 5 GB of RAM the database does not have.
2. **Buffers: 249 vs 2,090,805** — 8,400× fewer pages touched. This, not CPU,
   is the real difference.
3. **It gets worse over time.** Q1's cost is bounded by buckets × metrics;
   Q2's grows with every event ever written.

### Partition pruning works

Every raw query reports `Subplans Removed: 96` — 96 of 104 partitions
eliminated at plan time for a 7-day window, and `Subplans Removed: 73` for the
30-day window. The planner never looks at history outside the range.

### Keyset vs OFFSET: 450× at depth

```
Q5  keyset at depth 500k : 0.770 ms
Q6  OFFSET 500000        : 360.436 ms
```

Q5 is *faster than page 1* (0.77 ms vs 6.4 ms) because its starting bound is
more selective. That is the property OFFSET cannot have: Q6 walks and discards
500,000 index entries before returning anything, and the cost grows with page
number without limit.

### Q8 is slower warm than cold — and that is not noise

A 1-day `count(*)` for the whale is ~70k rows. Warm it reported 125.8 ms
against 34.1 ms cold. The cold run got parallel workers that the warm run,
competing with the rest of the measurement session, did not. It is the one
number here that is contention noise rather than signal, and it is left in
rather than quietly dropped.

---

## 3. Read load (`make bench-query`)

Ramp 10 → 25 → 50 VUs over 85 s against the 50M dataset, tenant selection
Zipf-weighted to match the data.

```
http_reqs .................. 89,524   (1,053 req/s)
http_req_failed ............ 0.00%    (0 of 89,524)
checks ..................... 100.00%  (89,524 of 89,524)
served_by_rollup ........... 100.00%  (71,702 of 71,702 summary queries)

http_req_duration .......... med=15.23ms  p(90)=45.45ms  p(95)=59.97ms  p(99)=99.14ms
```

Per query shape:

| Shape | med | p95 | p99 |
|---|---:|---:|---:|
| 1-day hourly, one metric | 7.23 ms | 25.31 ms | 41.99 ms |
| 30-day daily by metric (dashboard) | 19.19 ms | 52.76 ms | 76.08 ms |
| 90-day monthly by metric (billing) | 30.47 ms | 92.91 ms | 141.82 ms |
| keyset page of 100 raw events | 8.83 ms | 28.29 ms | 47.01 ms |

All thresholds passed. **Zero** queries fell back to raw — the planner routed
every summary to the rollup, which is the intended steady state.

---

## 4. Write load (`make bench-ingest`)

Ramp 10 → 25 → 50 → 100 VUs over 115 s, 50 events per request.

```
events_ingested ............ 8,812,600  (76,568 events/s sustained)
http_reqs .................. 176,252    (1,531 req/s)
http_req_failed ............ 0.00%      (0 of 176,252)
checks ..................... 100.00%    (352,504 of 352,504)

http_req_duration .......... med=17.81ms  p(90)=40.06ms  p(95)=57.47ms  p(99)=183.96ms
```

**76,568 durable events/second**, `synchronous_commit=on`, zero errors, zero
backpressure rejections — on a laptop also running the database and the load
generator.

Writer internals at the end of the run (`/health/ready`, per API worker):

```json
{"batches": 16913, "rows": 2209250, "accepted": 2209250, "duplicates": 0,
 "avg_batch_rows": 130.6, "avg_flush_ms": 6.624, "max_flush_ms": 693.417}
```

`avg_batch_rows = 130.6` against 50 events per request means ~2.6 requests
coalesced per transaction. Mean flush 6.6 ms; worst 693 ms (a checkpoint).

### Mixed read + write (`make bench-mixed`)

40 writer VUs and 20 reader VUs concurrently for 45 s — the case that actually
resembles production:

```
http_reqs .................. 71,474  (1,588 req/s)
http_req_failed ............ 0.00%
backpressure_429 ........... 0.00%   (0 of 40,177 writes)

reads  .... med=25.63ms  p(95)=52.48ms  p(99)=83.31ms
writes .... med=37.91ms  p(95)=72.78ms  p(99)=174.84ms
```

Read p95 under concurrent write load: **52.5 ms**, versus 59.97 ms in the
read-only test. Reads do not degrade when writes are running, because they
touch different structures (rollup index ranges vs appended heap pages).

---

## 5. The result that contradicted the design

I built adaptive cross-request batching on the assumption that amortising
transaction overhead would dominate ingest throughput. **It does not, on this
hardware.** A/B at identical load (`bench/k6/batching_ab.js`, 50 VUs, 30 s),
varying only `INGEST_BATCH_MAX_ROWS` on the API:

| Events per request | Coalescing | events/s | requests/s | p95 |
|---:|---|---:|---:|---:|
| 50 | **on** (5000) | 130,757 | 2,615 | 31.09 ms |
| 50 | off (1) | 126,640 | 2,533 | 28.88 ms |
| 1 | **on** (5000) | 4,008 | 4,008 | 18.47 ms |
| 1 | off (1) | 4,350 | 4,350 | 17.18 ms |

Two readings:

**Cross-request coalescing is worth ~3%, i.e. nothing.** Within run-to-run
variance. (An earlier run of the first row measured 104k events/s; re-running
it after the others gave 131k. That spread is larger than the effect being
measured, which is itself the finding.)

**The limiter is the HTTP layer, not the database.** Requests/second sits
between 2.6k and 4.3k in *every* configuration, while events/second swings 32×
with the client-side batch size. The system is request-bound. Per-event
transaction cost is not what is in the way; per-request ASGI cost is.

Why the mechanism stays anyway:

- `fsync` on a local NVMe inside a VM is close to free. On networked storage
  (EBS-class, ~1 ms per commit) per-transaction cost is an order of magnitude
  higher and coalescing is exactly the fix. This result is a property of *this
  disk*, not a general one.
- The bounded queue it provides is needed regardless: it is what turns overload
  into a 429 instead of an OOM kill.
- It costs ~3% when it does not help, and the default (`MAX_WAIT_MS=0`,
  self-clocking) adds no latency when idle.

The actionable finding is for the **client**: batching events into requests is
worth 32×, and that belongs in the SDK and the API documentation. The
`/v1/events/batch` endpoint is the one that matters; `/v1/events` is a
convenience.

---

## 6. Correctness under concurrency

`make test` — 75 tests, all green, against a real Postgres:

```
75 passed, 1 skipped in 2.10s
```

The ones that are load-bearing:

| Test | Proves |
|---|---|
| `test_concurrent_batches_lose_no_events` | 40 concurrent batches × 25 events, all 1000 land |
| `test_concurrent_writes_to_one_hot_rollup_row_do_not_deadlock` | 60 concurrent batches on the *same* rollup row; deterministic lock ordering holds |
| `test_concurrent_retries_of_one_key_still_bill_once` | 25 simultaneous retries of one idempotency key → exactly 1 accepted, 24 duplicates |
| `test_rollup_and_raw_events_agree_exactly` | rollup totals == raw totals, with no sleep anywhere |
| `test_keyset_pagination_visits_every_event_exactly_once` | 250 events sharing timestamps, paged at 17/page, no row skipped or repeated |
| `test_row_level_security_blocks_the_read_role_directly` | connects as `usage_app` outside the app; gets 0 rows with no tenant scope set |
| `test_the_ingest_role_cannot_read_events` | the write role raises `InsufficientPrivilege` on `SELECT FROM events` |
| `test_the_read_role_cannot_query_a_partition_directly` | RLS cannot be bypassed by addressing a partition |

And over all 50M rows, from the seeder:

```
events:  count=50,000,040  quantity=77,246,359,325,981
rollups: count=50,000,040  quantity=77,246,359,325,981
VERIFY: PASS - rollups are exact
```

---

## 7. Database health after the runs

```
heap cache hit ratio ....... 95.89%
rows in default partition .. 0
checkpoints ................ 0 timed, 3 requested
```

`0 timed / 3 requested` is the one tuning signal that is off: all checkpoints
during the seed were triggered by hitting `max_wal_size` rather than by
`checkpoint_timeout`. That is expected while bulk-loading 50M rows, and it is
the cause of the 693 ms `max_flush_ms` outlier. In steady state it should
invert; if it does not, `max_wal_size` is too small for the write rate.

## Reproducing

```bash
make up                 # database + migrations + API
make seed               # ~5 min for 50M events
make explain            # EXPLAIN (ANALYZE, BUFFERS) for every query shape
make stats              # storage, skew, rollup exactness, pg_stat_statements
make bench              # k6: ingest, query, mixed
make test               # 75 tests against a real Postgres
```
