// A/B harness for the ingest batching decision.
//
// Run twice at identical load, varying only INGEST_BATCH_MAX_ROWS on the API:
//
//   INGEST_BATCH_MAX_ROWS=1     -> each request commits in its own transaction
//   INGEST_BATCH_MAX_ROWS=5000  -> requests arriving during a flush coalesce
//
// Constant VUs (not a ramp) because an A/B needs the load held still; a ramp
// would conflate "batching helps" with "concurrency changed".

import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://api:8000';
const BATCH = parseInt(__ENV.BATCH_SIZE || '50', 10);
const TENANTS = parseInt(__ENV.TENANTS || '500', 10);

const eventsIngested = new Counter('events_ingested');

export const options = {
  scenarios: {
    steady: {
      executor: 'constant-vus',
      vus: parseInt(__ENV.VUS || '50', 10),
      duration: __ENV.DURATION || '30s',
    },
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

const METRICS = ['api.request', 'call.duration', 'llm.input_tokens'];

function seedKey(t) {
  return `usk_seed_${String(t).padStart(4, '0')}_00000000000000000000`;
}

export default function () {
  const tenant = 1 + Math.floor(TENANTS * Math.pow(Math.random(), 3));
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    events.push({
      metric: METRICS[Math.floor(Math.random() * METRICS.length)],
      quantity: Math.floor(Math.random() * 1000) + 1,
    });
  }
  const res = http.post(`${BASE}/v1/events/batch`, JSON.stringify({ events }), {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${seedKey(tenant)}` },
  });
  check(res, { 'status 200': (r) => r.status === 200 });
  if (res.status === 200) eventsIngested.add(res.json().accepted);
}
