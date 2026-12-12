// Ingest load test.
//
// Measures the write path under sustained concurrency, which is the only way
// to see the batching work: at one in-flight request the flusher batches 1 row
// per transaction, and throughput is bounded by round trips. As concurrency
// rises, arrivals during each flush coalesce and events/sec climbs far faster
// than requests/sec.
//
// Both numbers are reported deliberately -- `http_reqs` alone understates the
// system by the batch factor.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://api:8000';
const BATCH = parseInt(__ENV.BATCH_SIZE || '50', 10);
const TENANTS = parseInt(__ENV.TENANTS || '500', 10);

const eventsIngested = new Counter('events_ingested');
const eventsDuplicate = new Counter('events_duplicate');
const batchLatency = new Trend('batch_latency_ms', true);

export const options = {
  scenarios: {
    // A ramp rather than a fixed level, so one run shows the whole curve:
    // where throughput stops scaling and where latency starts to bend.
    ramp: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: __ENV.WARMUP || '15s', target: 10 },
        { duration: __ENV.STAGE || '30s', target: 25 },
        { duration: __ENV.STAGE || '30s', target: 50 },
        { duration: __ENV.STAGE || '30s', target: 100 },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    // A failed write is worse than a slow one, so correctness thresholds are
    // strict and latency thresholds are the ones allowed to be generous.
    http_req_failed: ['rate<0.001'],
    'http_req_duration{expected_response:true}': ['p(95)<250', 'p(99)<750'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const METRICS = [
  'api.request', 'call.started', 'call.completed', 'call.duration',
  'asr.audio', 'tts.characters', 'llm.input_tokens', 'llm.output_tokens',
];

function seedKey(tenantId) {
  return `usk_seed_${String(tenantId).padStart(4, '0')}_00000000000000000000`;
}

// Zipf-ish tenant choice matching the seeded distribution: load must land on
// the same hot tenants the data is skewed towards, otherwise the benchmark
// exercises an empty, uncontended part of the keyspace.
function pickTenant() {
  return 1 + Math.floor(TENANTS * Math.pow(Math.random(), 3));
}

export default function () {
  const tenant = pickTenant();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    events.push({
      metric: METRICS[Math.floor(Math.random() * METRICS.length)],
      quantity: Math.floor(Math.random() * 5000) + 1,
    });
  }

  const res = http.post(`${BASE}/v1/events/batch`, JSON.stringify({ events }), {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${seedKey(tenant)}`,
    },
    tags: { name: 'POST /v1/events/batch' },
  });

  batchLatency.add(res.timings.duration);

  const ok = check(res, {
    'status 200': (r) => r.status === 200,
    'all accepted': (r) => {
      if (r.status !== 200) return false;
      const body = r.json();
      return body.accepted + body.duplicates === BATCH;
    },
  });

  if (ok && res.status === 200) {
    const body = res.json();
    eventsIngested.add(body.accepted);
    eventsDuplicate.add(body.duplicates);
  }
}
