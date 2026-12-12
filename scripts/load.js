import http from 'k6/http';
import { check } from 'k6';
export const options = {
  scenarios: { steady: { executor: 'constant-arrival-rate', rate: Number(__ENV.RATE || 100),
    timeUnit: '1s', duration: __ENV.DURATION || '60s', preAllocatedVUs: 16, maxVUs: 64 } },
  thresholds: { http_req_duration: ['p(99)<2000'], http_req_failed: ['rate<0.01'] }
};
export default function () {
  const now = new Date().toISOString();
  const e = {schema_version:1, '@timestamp':now, site_id:'demo', service:{name:'load'}, host:{id:'generator'},
    event:{id:`${__ENV.RUN_ID}-${__VU}-${__ITER}`,created:now,dataset:'load'}, apex:{log_type:'application'},
    log:{level:'info'},message:'x'.repeat(Number(__ENV.BYTES || 1000))};
  const res = http.post(`${__ENV.URL || 'http://localhost:8080'}/v1/events`, JSON.stringify(e)+'\n',
    {headers:{'Content-Type':'application/x-ndjson',Authorization:`Bearer ${__ENV.TOKEN}`},timeout:'35s'});
  check(res, {'whole batch accepted': r => r.status === 204});
}
