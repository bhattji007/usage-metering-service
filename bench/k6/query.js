// Read load test.
//
// Four query shapes, weighted the way a real dashboard + billing job would hit
// the service. Each is tagged so the summary breaks latency down per shape --
// an aggregate p95 across mixed shapes hides exactly the regression you care
// about (the rollup falling back to raw).

import http from 'k6/http';
import { check } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://api:8000';
const TENANTS = parseInt(__ENV.TENANTS || '500', 10);

const rollupLatency = new Trend('q_rollup_ms', true);
const rawLatency = new Trend('q_raw_ms', true);
const pageLatency = new Trend('q_page_ms', true);
const servedByRollup = new Rate('served_by_rollup');

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: __ENV.WARMUP || '15s', target: 10 },
        { duration: __ENV.STAGE || '30s', target: 25 },
        { duration: __ENV.STAGE || '30s', target: 50 },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    'http_req_duration{shape:month_daily}': ['p(95)<100'],
    'http_req_duration{shape:quarter_monthly}': ['p(95)<150'],
    'http_req_duration{shape:day_hourly}': ['p(95)<100'],
    'http_req_duration{shape:page}': ['p(95)<150'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function seedKey(tenantId) {
  return `usk_seed_${String(tenantId).padStart(4, '0')}_00000000000000000000`;
}

// Same skew as the data: most read traffic targets the tenants that actually
// have data, including the whale whose queries are the expensive ones.
function pickTenant() {
  return 1 + Math.floor(TENANTS * Math.pow(Math.random(), 3));
}

function iso(daysAgo) {
  return new Date(Date.now() - daysAgo * 86400000).toISOString();
}

export default function () {
  const tenant = pickTenant();
  const headers = { Authorization: `Bearer ${seedKey(tenant)}` };
  const roll = Math.random();

  if (roll < 0.4) {
    // Dashboard default: last 30 days, daily buckets, grouped by metric.
    const url =
      `${BASE}/v1/usage/summary?start=${iso(30)}&end=${iso(0)}` +
      `&granularity=day&group_by_metric=true`;
    const res = http.get(url, { headers, tags: { shape: 'month_daily' } });
    check(res, { 'summary 200': (r) => r.status === 200 });
    if (res.status === 200) {
      const body = res.json();
      servedByRollup.add(body.source === 'rollup');
      (body.source === 'rollup' ? rollupLatency : rawLatency).add(res.timings.duration);
    }
  } else if (roll < 0.6) {
    // Billing job: a full quarter, monthly buckets. The query the rollup exists for.
    const url =
      `${BASE}/v1/usage/summary?start=${iso(89)}&end=${iso(0)}` +
      `&granularity=month&group_by_metric=true`;
    const res = http.get(url, { headers, tags: { shape: 'quarter_monthly' } });
    check(res, { 'quarter 200': (r) => r.status === 200 });
    if (res.status === 200) {
      const body = res.json();
      servedByRollup.add(body.source === 'rollup');
      (body.source === 'rollup' ? rollupLatency : rawLatency).add(res.timings.duration);
    }
  } else if (roll < 0.8) {
    // Drill-down: one day, hourly, one metric.
    const url =
      `${BASE}/v1/usage/summary?start=${iso(1)}&end=${iso(0)}` +
      `&granularity=hour&metric=call.duration`;
    const res = http.get(url, { headers, tags: { shape: 'day_hourly' } });
    check(res, { 'hourly 200': (r) => r.status === 200 });
    if (res.status === 200) {
      const body = res.json();
      servedByRollup.add(body.source === 'rollup');
      (body.source === 'rollup' ? rollupLatency : rawLatency).add(res.timings.duration);
    }
  } else {
    // Raw event export: first page, keyset paginated.
    const url = `${BASE}/v1/usage/events?start=${iso(7)}&end=${iso(0)}&limit=100`;
    const res = http.get(url, { headers, tags: { shape: 'page' } });
    check(res, { 'page 200': (r) => r.status === 200 });
    pageLatency.add(res.timings.duration);
  }
}
