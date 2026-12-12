// Mixed read+write test.
//
// The one that matters. Reads and writes are fine in isolation; the question is
// what they do to each other:
//   - ingest commits dirty pages and drives checkpoints, so reads see colder cache
//   - reads hold snapshots, so vacuum cannot reclaim, so bloat grows
//   - both compete for the same connection pool and the same CPU
//
// A benchmark that only ever runs one of them in isolation proves nothing about
// production, where they always overlap.

import http from 'k6/http';
import { check } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://api:8000';
const TENANTS = parseInt(__ENV.TENANTS || '500', 10);
const BATCH = parseInt(__ENV.BATCH_SIZE || '50', 10);

const writeLatency = new Trend('write_ms', true);
const readLatency = new Trend('read_ms', true);
const backpressure = new Rate('backpressure_429');

export const options = {
  scenarios: {
    // Independent scenarios so read and write concurrency are controlled
    // separately -- with a single VU pool, a slow write path would starve the
    // read measurement and make reads look artificially fast.
    writers: {
      executor: 'constant-vus',
      vus: parseInt(__ENV.WRITE_VUS || '40', 10),
      duration: __ENV.DURATION || '60s',
      exec: 'writer',
    },
    readers: {
      executor: 'constant-vus',
      vus: parseInt(__ENV.READ_VUS || '20', 10),
      duration: __ENV.DURATION || '60s',
      exec: 'reader',
    },
  },
  thresholds: {
    'http_req_failed{job:write}': ['rate<0.01'],
    'http_req_failed{job:read}': ['rate<0.001'],
    'http_req_duration{job:read}': ['p(95)<200'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const METRICS = ['api.request', 'call.duration', 'llm.input_tokens', 'tts.characters'];

function seedKey(t) {
  return `usk_seed_${String(t).padStart(4, '0')}_00000000000000000000`;
}
function pickTenant() {
  return 1 + Math.floor(TENANTS * Math.pow(Math.random(), 3));
}
function iso(d) {
  return new Date(Date.now() - d * 86400000).toISOString();
}

export function writer() {
  const tenant = pickTenant();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    events.push({
      metric: METRICS[Math.floor(Math.random() * METRICS.length)],
      quantity: Math.floor(Math.random() * 5000) + 1,
    });
  }
  const res = http.post(`${BASE}/v1/events/batch`, JSON.stringify({ events }), {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${seedKey(tenant)}` },
    tags: { job: 'write' },
  });
  writeLatency.add(res.timings.duration);
  // 429 is a success for the *system* (deliberate shedding) even though it is
  // a failed request, so it is tracked separately rather than as an error.
  backpressure.add(res.status === 429);
  check(res, { 'write ok or shed': (r) => r.status === 200 || r.status === 429 });
}

export function reader() {
  const tenant = pickTenant();
  const url =
    `${BASE}/v1/usage/summary?start=${iso(30)}&end=${iso(0)}` +
    `&granularity=day&group_by_metric=true`;
  const res = http.get(url, {
    headers: { Authorization: `Bearer ${seedKey(tenant)}` },
    tags: { job: 'read' },
  });
  readLatency.add(res.timings.duration);
  check(res, { 'read 200': (r) => r.status === 200 });
}
