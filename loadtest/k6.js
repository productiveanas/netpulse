import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const eventsAccepted = new Counter('netpulse_k6_events_accepted');

export const options = {
  scenarios: {
    ingest_ramp: {
      executor: 'ramping-vus',
      startVUs: 4,
      stages: [
        { duration: '5s', target: 12 },
        { duration: '10s', target: 20 },
        { duration: '5s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<50'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const BATCH_SIZE = Number(__ENV.BATCH_SIZE || 25);

const payload = JSON.stringify({
  events: Array.from({ length: BATCH_SIZE }, (_, i) => ({
    service: 'checkout-api',
    host: `node-${i % 10}`,
    metric: 'http_latency_ms',
    value: 12 + (i % 35),
    severity: i % 15 === 0 ? 'warn' : 'info',
    tags: { env: 'loadtest', region: 'eu-west-1' },
  })),
});

export default function () {
  const res = http.post(`${BASE_URL}/api/v1/events`, payload, {
    headers: { 'Content-Type': 'application/json' },
  });
  const ok = check(res, {
    'status is 202': (r) => r.status === 202,
  });
  if (ok) {
    eventsAccepted.add(BATCH_SIZE);
  }
}
