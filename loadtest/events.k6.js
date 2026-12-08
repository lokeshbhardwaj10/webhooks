import http from 'k6/http';
import { check } from 'k6';

const apiUrl = __ENV.API_URL || 'http://localhost:3000';
const receiverUrl = __ENV.MOCK_RECEIVER_URL || 'http://localhost:9000';
const tenantFile = JSON.parse(open('./tenants.json'));
const tenantKeys = tenantFile.tenants.map((tenant) => tenant.apiKey);

export const options = {
  scenarios: {
    webhook_ingestion: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 500,
      stages: [
        { target: 100, duration: '20s' },
        { target: 200, duration: '30s' },
        { target: 240, duration: '20s' },
      ],
    },
  },
  thresholds: {
    'http_req_duration{type:ingest}': ['p(95)<500'],
    'http_req_failed{type:ingest}': ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  if (tenantKeys.length < 3 || tenantKeys.some((key) => !key)) {
    throw new Error('Run "npm run seed -- --tenants 3" before running k6');
  }
  const tenantConfigs = tenantKeys.map((key, index) => {
    const authorization = `Bearer ${key}`;
    const existing = http.get(`${apiUrl}/v1/endpoints`, {
      headers: { authorization },
    });
    if (existing.status !== 200) {
      throw new Error(`Endpoint listing failed with HTTP ${existing.status}`);
    }
    const oldEndpoints = existing.json().endpoints || [];
    for (const endpoint of oldEndpoints) {
      if (
        endpoint.active &&
        endpoint.url.startsWith(`${receiverUrl}/loadtest/`)
      ) {
        const deactivated = http.patch(
          `${apiUrl}/v1/endpoints/${endpoint.id}`,
          null,
          { headers: { authorization } },
        );
        if (deactivated.status !== 200) {
          throw new Error(
            `Endpoint deactivation failed with HTTP ${deactivated.status}`,
          );
        }
      }
    }

    const endpoints = ['normal', 'always-fail'];
    for (const endpointName of endpoints) {
      const path = `/loadtest/tenant-${index}/${endpointName}`;
      const url = `${receiverUrl}${path}`;
      const response = http.post(
        `${apiUrl}/v1/endpoints`,
        JSON.stringify({ url }),
        { headers: { authorization, 'content-type': 'application/json' } },
      );
      if (response.status !== 201) {
        throw new Error(
          `Endpoint provisioning failed with HTTP ${response.status}`,
        );
      }
      const endpoint = response.json();
      const registration = http.post(
        `${receiverUrl}/register`,
        JSON.stringify({ path, secret: endpoint.secret }),
        { headers: { 'content-type': 'application/json' } },
      );
      if (registration.status !== 201) {
        throw new Error(
          `Mock receiver registration failed with HTTP ${registration.status}`,
        );
      }
    }
    return { key, tenantIndex: index };
  });
  return tenantConfigs;
}

export default function (tenantConfigs) {
  const tenant = tenantConfigs[(__VU - 1) % tenantConfigs.length];
  const duplicateBucket = Math.floor(__ITER / 100);
  const idempotencyKey =
    __ITER % 100 === 0
      ? `deliberate-repeat-${tenant.tenantIndex}-${duplicateBucket}`
      : `load-${tenant.tenantIndex}-${__VU}-${__ITER}`;

  const response = http.post(
    `${apiUrl}/v1/events`,
    JSON.stringify({
      type: 'load.test.event',
      payload: { vu: __VU, iteration: __ITER, tenant: tenant.tenantIndex },
    }),
    {
      headers: {
        authorization: `Bearer ${tenant.key}`,
        'content-type': 'application/json',
        'Idempotency-Key': idempotencyKey,
      },
      tags: { type: 'ingest' },
    },
  );
  check(response, {
    'event accepted or idempotently replayed': (result) =>
      result.status === 202 || result.status === 200,
  });
}
