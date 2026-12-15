import http from 'k6/http';
import { check } from 'k6';
export const options = {
  scenarios: { ramp: { executor: 'ramping-arrival-rate', startRate: 200, timeUnit: '1s',
    preAllocatedVUs: 200, maxVUs: 1000,
    stages: [{ target: 1000, duration: '15s' }, { target: 2000, duration: '30s' }] } },
  thresholds: { http_req_duration: ['p(95)<50'], http_req_failed: ['rate<0.01'] },
};
const wikis = ['enwiki', 'commonswiki', 'wikidatawiki', 'dewiki'];
export default function () {
  const u = Math.random() < 0.5
    ? 'http://localhost:8010/top-wikis?minutes=60&limit=10'
    : `http://localhost:8010/timeseries?wiki=${wikis[Math.floor(Math.random() * 4)]}&minutes=120`;
  check(http.get(u), { ok: (r) => r.status === 200 });
}
