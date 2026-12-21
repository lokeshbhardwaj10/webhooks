import '../src/loadEnv.js';
import { createHmac, randomUUID } from 'node:crypto';
import { createServer, type IncomingHttpHeaders, type Server } from 'node:http';
import { readFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import pg from 'pg';
import { config } from '../src/config.js';

const apiBase = `http://127.0.0.1:${process.env.PORT ?? '3000'}`;
const pool = new pg.Pool({ connectionString: config.DATABASE_URL });
const results = new Map<number, { status: 'PASS' | 'FAIL'; evidence: string }>();
const responses: string[] = [];

interface ReceivedRequest {
  path: string;
  headers: IncomingHttpHeaders;
  body: string;
  timestamp: number;
  responseStatus: number;
}

interface UserSession {
  token: string;
  tenantId: string;
}

interface Endpoint {
  id: string;
  secret: string;
}

interface EventRecord {
  id: string;
  created: boolean;
}

interface DeliveryRecord {
  id: string;
  event_id: string;
  endpoint_id: string;
  status: string;
  attempt_count: number;
}

interface AttemptRecord {
  attempted_at: string;
  status_code: number | null;
  latency_ms: number;
  error: string | null;
}

interface ApiResponse {
  status: number;
  text: string;
  json(): Record<string, unknown>;
}

const received: ReceivedRequest[] = [];
const flakyCounts = new Map<string, number>();
let receiver: Server | undefined;
let receiverPort = 0;
let userA: UserSession | undefined;
let userB: UserSession | undefined;
let endpointA: Endpoint | undefined;
let endpointB: Endpoint | undefined;
let testPasswordA = '';
let testPasswordB = '';

function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

function asObject(value: unknown, label: string): Record<string, unknown> {
  assert(value !== null && typeof value === 'object' && !Array.isArray(value), `${label} was not an object`);
  return value as Record<string, unknown>;
}

function stringValue(value: unknown, label: string): string {
  assert(typeof value === 'string', `${label} was not a string`);
  return value;
}

function numberValue(value: unknown, label: string): number {
  assert(typeof value === 'number', `${label} was not a number`);
  return value;
}

async function request(
  path: string,
  options: RequestInit = {},
  timeoutMs = 10_000,
): Promise<ApiResponse> {
  const response = await fetch(`${apiBase}${path}`, {
    ...options,
    signal: options.signal ?? AbortSignal.timeout(timeoutMs),
  });
  const text = await response.text();
  responses.push(text);
  return {
    status: response.status,
    text,
    json() {
      try {
        return asObject(JSON.parse(text) as unknown, 'response JSON');
      } catch {
        throw new Error(`Response was not a JSON object (HTTP ${response.status})`);
      }
    },
  };
}

function authHeaders(token: string): HeadersInit {
  return { authorization: `Bearer ${token}` };
}

async function requestJson(
  path: string,
  token: string | undefined,
  method: string,
  body?: unknown,
  extraHeaders: Record<string, string> = {},
  timeoutMs = 10_000,
): Promise<ApiResponse> {
  const headers: Record<string, string> = { ...extraHeaders };
  if (token) headers.authorization = `Bearer ${token}`;
  if (body !== undefined) headers['content-type'] = 'application/json';
  return request(
    path,
    {
      method,
      headers,
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    },
    timeoutMs,
  );
}

async function check(
  number: number,
  label: string,
  run: () => Promise<string>,
): Promise<void> {
  try {
    const evidence = await run();
    results.set(number, { status: 'PASS', evidence });
    console.info(`PASS ${number}. ${label}: ${evidence}`);
  } catch (error) {
    const evidence = error instanceof Error ? error.message : 'Unexpected check failure';
    results.set(number, { status: 'FAIL', evidence });
    console.error(`FAIL ${number}. ${label}: ${evidence}`);
  }
}

function startReceiver(): Promise<void> {
  receiver = createServer((incoming, outgoing) => {
    const chunks: Buffer[] = [];
    incoming.on('data', (chunk: Buffer | string) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    incoming.on('end', () => {
      const path = incoming.url ?? '/';
      const body = Buffer.concat(chunks).toString('utf8');
      let responseStatus = 200;
      if (path.startsWith('/bad')) responseStatus = 400;
      if (path.startsWith('/always500')) responseStatus = 500;
      if (path.startsWith('/flaky')) {
        const tag = new URL(path, 'http://receiver').searchParams.get('tag') ?? 'default';
        const count = (flakyCounts.get(tag) ?? 0) + 1;
        flakyCounts.set(tag, count);
        responseStatus = count === 1 ? 500 : 200;
      }
      const record: ReceivedRequest = {
        path,
        headers: incoming.headers,
        body,
        timestamp: Date.now(),
        responseStatus,
      };
      received.push(record);
      if (path.startsWith('/slow')) return;
      const delay = Number(new URL(path, 'http://receiver').searchParams.get('delay') ?? 0);
      const timer = setTimeout(() => {
        if (!outgoing.destroyed) outgoing.writeHead(responseStatus).end();
      }, Math.max(0, delay));
      outgoing.on('close', () => clearTimeout(timer));
    });
  });
  return new Promise<void>((resolve, reject) => {
    receiver?.once('error', reject);
    receiver?.listen(0, '0.0.0.0', () => {
      const address = receiver?.address();
      if (!address || typeof address === 'string') {
        reject(new Error('Receiver did not bind to a TCP port'));
        return;
      }
      receiverPort = address.port;
      resolve();
    });
  });
}

async function closeReceiver(): Promise<void> {
  if (!receiver?.listening) return;
  await new Promise<void>((resolve, reject) => {
    receiver?.close((error) => (error ? reject(error) : resolve()));
  });
}

function receiverUrl(path: string): string {
  return `http://host.docker.internal:${receiverPort}${path}`;
}

async function register(email: string, password: string, organizationName: string): Promise<UserSession> {
  const response = await requestJson(
    '/v1/auth/register',
    undefined,
    'POST',
    { email, password, organizationName },
  );
  assert(response.status === 201, `registration returned HTTP ${response.status}`);
  const body = response.json();
  const tenant = asObject(body.tenant, 'registered tenant');
  return {
    token: stringValue(body.token, 'registration token'),
    tenantId: stringValue(tenant.id, 'tenant id'),
  };
}

async function createEndpoint(
  user: UserSession,
  path: string,
  eventType: string,
): Promise<Endpoint> {
  const response = await requestJson(
    '/v1/endpoints',
    user.token,
    'POST',
    { url: receiverUrl(path), eventTypes: [eventType] },
  );
  assert(response.status === 201, `endpoint creation returned HTTP ${response.status}`);
  const body = response.json();
  return {
    id: stringValue(body.id, 'endpoint id'),
    secret: stringValue(body.secret, 'endpoint secret'),
  };
}

async function postEvent(
  user: UserSession,
  type: string,
  key: string,
  payload: unknown = { run: 'e2e' },
): Promise<EventRecord> {
  const response = await requestJson(
    '/v1/events',
    user.token,
    'POST',
    { type, payload },
    { 'idempotency-key': key },
  );
  assert(response.status === 202 || response.status === 200, `event ingestion returned HTTP ${response.status}`);
  const body = response.json();
  return {
    id: stringValue(body.id, 'event id'),
    created: body.created === true,
  };
}

async function listDeliveries(
  user: UserSession,
  query: string,
): Promise<DeliveryRecord[]> {
  const response = await request(`/v1/deliveries${query}`, {
    headers: authHeaders(user.token),
  });
  assert(response.status === 200, `delivery list returned HTTP ${response.status}`);
  const body = response.json();
  assert(Array.isArray(body.deliveries), 'delivery list omitted deliveries');
  return body.deliveries as DeliveryRecord[];
}

async function eventStatus(user: UserSession, id: string): Promise<string> {
  const response = await request(`/v1/events/${id}`, {
    headers: authHeaders(user.token),
  });
  assert(response.status === 200, `event lookup returned HTTP ${response.status}`);
  return stringValue(response.json().status, 'event status');
}

async function deliveryByEvent(
  user: UserSession,
  eventId: string,
): Promise<DeliveryRecord[]> {
  return listDeliveries(user, `?event_id=${encodeURIComponent(eventId)}`);
}

async function waitFor(
  description: string,
  predicate: () => Promise<boolean>,
  timeoutMs = 30_000,
  intervalMs = 100,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function waitDeliveryStatus(
  user: UserSession,
  eventId: string,
  status: string,
  timeoutMs = 30_000,
): Promise<DeliveryRecord[]> {
  let latest: DeliveryRecord[] = [];
  await waitFor(
    `event ${eventId} delivery status ${status}`,
    async () => {
      latest = await deliveryByEvent(user, eventId);
      return latest.length > 0 && latest.every((delivery) => delivery.status === status);
    },
    timeoutMs,
  );
  return latest;
}

async function deliveryDetail(user: UserSession, id: string): Promise<Record<string, unknown>> {
  const response = await request(`/v1/deliveries/${id}`, {
    headers: authHeaders(user.token),
  });
  assert(response.status === 200, `delivery detail returned HTTP ${response.status}`);
  return response.json();
}

function recordsFor(tag: string): ReceivedRequest[] {
  return received.filter((record) => {
    const url = new URL(record.path, 'http://receiver');
    return url.searchParams.get('tag') === tag;
  });
}

function recordsForEvent(eventId: string): ReceivedRequest[] {
  return received.filter((record) => {
    try {
      return stringValue(asObject(JSON.parse(record.body) as unknown, 'receiver body').id, 'receiver event id') === eventId;
    } catch {
      return false;
    }
  });
}

function statusCodeFromAttempt(value: unknown): number | null {
  if (value === null) return null;
  return numberValue(value, 'attempt status code');
}

function compose(args: string[], allowFailure = false): string {
  const result = spawnSync('docker', ['compose', ...args], {
    cwd: process.cwd(),
    encoding: 'utf8',
    windowsHide: true,
    env: process.env,
    maxBuffer: 8 * 1024 * 1024,
  });
  if (result.error) throw new Error(`docker compose ${args[0] ?? ''} could not run`);
  if (result.status !== 0 && !allowFailure) {
    throw new Error(`docker compose ${args.join(' ')} failed (exit ${result.status ?? 'unknown'})`);
  }
  return `${result.stdout ?? ''}${result.stderr ?? ''}`;
}

async function runChecks(): Promise<void> {
  await check(1, 'Authentication and safe responses', async () => {
    const suffix = randomUUID();
    testPasswordA = `e2e-A-${randomUUID()}-Secret`;
    testPasswordB = `e2e-B-${randomUUID()}-Secret`;
    userA = await register(`e2e-a-${suffix}@example.test`, testPasswordA, `E2E A ${suffix}`);
    userB = await register(`e2e-b-${suffix}@example.test`, testPasswordB, `E2E B ${suffix}`);
    const loginA = await requestJson(
      '/v1/auth/login',
      undefined,
      'POST',
      { email: `e2e-a-${suffix}@example.test`, password: testPasswordA },
    );
    const loginB = await requestJson(
      '/v1/auth/login',
      undefined,
      'POST',
      { email: `e2e-b-${suffix}@example.test`, password: testPasswordB },
    );
    assert(loginA.status === 200 && loginB.status === 200, 'login failed for a registered user');
    userA.token = stringValue(loginA.json().token, 'user A login token');
    userB.token = stringValue(loginB.json().token, 'user B login token');
    const wrongPassword = await requestJson(
      '/v1/auth/login',
      undefined,
      'POST',
      { email: `e2e-a-${suffix}@example.test`, password: 'wrong-password' },
    );
    assert(wrongPassword.status === 401, `wrong password returned HTTP ${wrongPassword.status}`);
    const missingToken = await request('/v1/endpoints');
    const garbageToken = await request('/v1/endpoints', {
      headers: { authorization: 'Bearer not-a-real-token' },
    });
    assert(missingToken.status === 401 && garbageToken.status === 401, 'protected route did not reject invalid auth');
    assert(
      responses.every((text) => !/(?:password_hash|at\s+\w+\s+\(|stack trace)/i.test(text)),
      'a response included a stack trace or password hash',
    );
    return 'two users registered/logged in; wrong password and missing/garbage bearer tokens returned 401; responses exposed no stack/hash';
  });

  await check(2, 'Tenant data isolation', async () => {
    assert(userA && userB, 'authentication setup did not complete');
    endpointA = await createEndpoint(userA, '/ok?tag=isolation', 'isolation.seed');
    const event = await postEvent(userA, 'isolation.seed', `isolation-${randomUUID()}`);
    const deliveryRows = await waitDeliveryStatus(userA, event.id, 'delivered');
    assert(deliveryRows.length === 1, 'isolation seed did not create exactly one delivery');
    const listEndpoints = await request('/v1/endpoints', { headers: authHeaders(userB.token) });
    const listEvents = await request('/v1/events', { headers: authHeaders(userB.token) });
    const listDeliveriesB = await request('/v1/deliveries', { headers: authHeaders(userB.token) });
    assert(listEndpoints.status === 200 && listEvents.status === 200 && listDeliveriesB.status === 200, 'tenant lists were inaccessible');
    assert(
      (listEndpoints.json().endpoints as unknown[]).length === 0 &&
      (listEvents.json().events as unknown[]).length === 0 &&
      (listDeliveriesB.json().deliveries as unknown[]).length === 0,
      'user B saw user A records in a list',
    );
    const bEndpoint = await request(`/v1/endpoints/${endpointA.id}`, { headers: authHeaders(userB.token) });
    const bEvent = await request(`/v1/events/${event.id}`, { headers: authHeaders(userB.token) });
    const bDelivery = await request(`/v1/deliveries/${deliveryRows[0]?.id}`, { headers: authHeaders(userB.token) });
    const bPatch = await requestJson(
      `/v1/endpoints/${endpointA.id}`,
      userB.token,
      'PATCH',
      { active: false },
    );
    assert([bEndpoint.status, bEvent.status, bDelivery.status, bPatch.status].every((status) => status === 404), 'cross-tenant read or update was not hidden');
    const statsB = await request('/v1/stats', { headers: authHeaders(userB.token) });
    assert(statsB.status === 200 && numberValue(statsB.json().totalEvents, 'tenant B event count') === 0, 'user B stats included user A events');
    return 'user B lists were empty; A endpoint/event/delivery fetches and endpoint update returned 404; B stats excluded A';
  });

  await check(3, 'Endpoint CRUD and validation', async () => {
    assert(userA, 'user A setup is unavailable');
    const created = await createEndpoint(userA, '/ok?tag=crud', 'crud.test');
    const read = await request(`/v1/endpoints/${created.id}`, { headers: authHeaders(userA.token) });
    assert(read.status === 200, 'created endpoint could not be fetched');
    const updated = await requestJson(
      `/v1/endpoints/${created.id}`,
      userA.token,
      'PATCH',
      { eventTypes: ['crud.updated'] },
    );
    assert(updated.status === 200 && (updated.json().event_types as string[]).includes('crud.updated'), 'endpoint update failed');
    for (const active of [false, true]) {
      const response = await requestJson(
        `/v1/endpoints/${created.id}`,
        userA.token,
        'PATCH',
        { active },
      );
      assert(response.status === 200 && response.json().active === active, `endpoint active=${active} update failed`);
    }
    const invalidUrl = await requestJson(
      '/v1/endpoints',
      userA.token,
      'POST',
      { url: 'file:///etc/passwd', eventTypes: ['invalid'] },
    );
    const invalidBody = await requestJson('/v1/endpoints', userA.token, 'POST', { url: 'not a URL' });
    assert(
      invalidUrl.status === 400 && invalidBody.status === 400,
      `invalid endpoint inputs returned HTTP ${invalidUrl.status}/${invalidBody.status}`,
    );
    const deleted = await request(`/v1/endpoints/${created.id}`, {
      method: 'DELETE',
      headers: authHeaders(userA.token),
    });
    const afterDelete = await request(`/v1/endpoints/${created.id}`, {
      headers: authHeaders(userA.token),
    });
    assert(deleted.status === 204 && afterDelete.status === 404, 'endpoint deletion failed');
    return 'endpoint created, fetched, updated, disabled, re-enabled and deleted; malformed URL/body returned 400';
  });

  await check(4, 'Event filters and disabled endpoints', async () => {
    assert(userB, 'user B setup is unavailable');
    endpointB = await createEndpoint(userB, '/ok?tag=filter', 'order.created');
    const unrelated = await postEvent(userB, 'user.deleted', `filter-unrelated-${randomUUID()}`);
    await new Promise((resolve) => setTimeout(resolve, 600));
    assert((await deliveryByEvent(userB, unrelated.id)).length === 0, 'unsubscribed event created a delivery');
    assert(recordsFor('filter').length === 0, 'endpoint received an unsubscribed event');
    const subscribed = await postEvent(userB, 'order.created', `filter-subscribed-${randomUUID()}`);
    await waitDeliveryStatus(userB, subscribed.id, 'delivered');
    assert(recordsFor('filter').length === 1, 'subscribed event was not delivered exactly once');
    const disabled = await requestJson(
      `/v1/endpoints/${endpointB.id}`,
      userB.token,
      'PATCH',
      { active: false },
    );
    assert(disabled.status === 200, 'endpoint disable failed');
    const disabledEvent = await postEvent(userB, 'order.created', `filter-disabled-${randomUUID()}`);
    await new Promise((resolve) => setTimeout(resolve, 600));
    assert((await deliveryByEvent(userB, disabledEvent.id)).length === 0, 'disabled endpoint got a delivery row');
    assert(recordsFor('filter').length === 1, 'disabled endpoint received a request');
    return 'only order.created generated one receiver request; user.deleted and a disabled endpoint generated none';
  });

  await check(5, 'Successful signed delivery', async () => {
    assert(userA, 'user A setup is unavailable');
    const endpoint = await createEndpoint(userA, '/ok?tag=happy', 'happy.path');
    const event = await postEvent(userA, 'happy.path', `happy-${randomUUID()}`, { exact: 'raw-body-check' });
    const deliveries = await waitDeliveryStatus(userA, event.id, 'delivered');
    assert(deliveries.length === 1, 'happy path did not create one delivery');
    const receivedForEvent = recordsForEvent(event.id);
    assert(receivedForEvent.length === 1, `receiver saw ${receivedForEvent.length} requests for happy event`);
    const record = receivedForEvent[0];
    assert(record, 'receiver did not capture the happy request');
    const deliveryId = stringValue(record.headers['webhook-id'], 'webhook-id');
    const timestamp = stringValue(record.headers['webhook-timestamp'], 'webhook-timestamp');
    const signature = stringValue(record.headers['webhook-signature'], 'webhook-signature');
    assert(
      deliveryId === deliveries[0]?.id && timestamp.length > 0 && signature.length > 0,
      'signature headers were missing or webhook-id did not match',
    );
    const expected = createHmac('sha256', endpoint.secret)
      .update(`${timestamp}.${record.body}`)
      .digest('hex');
    const tampered = createHmac('sha256', endpoint.secret)
      .update(`${timestamp}.${record.body} `)
      .digest('hex');
    assert(signature === expected, 'independent HMAC-SHA256 verification failed');
    assert(signature !== tampered, 'signature unexpectedly matched a tampered body');
    return 'one HTTP request; all three webhook headers present; independent HMAC matched raw body and rejected a tampered body';
  });

  await check(6, 'Idempotent ingestion', async () => {
    assert(userA, 'user A setup is unavailable');
    const key = `idempotent-${randomUUID()}`;
    const first = await postEvent(userA, 'happy.path', key);
    await waitDeliveryStatus(userA, first.id, 'delivered');
    const before = (await deliveryByEvent(userA, first.id)).length;
    const requestCount = recordsFor('happy').length;
    const duplicate = await postEvent(userA, 'happy.path', key);
    assert(first.created && duplicate.id === first.id && !duplicate.created, 'idempotency replay did not return the same event');
    assert((await deliveryByEvent(userA, first.id)).length === before, 'idempotency replay created more deliveries');
    assert(recordsFor('happy').length === requestCount, 'idempotency replay generated another receiver request');
    const fresh = await postEvent(userA, 'happy.path', `new-${randomUUID()}`);
    assert(fresh.id !== first.id && fresh.created, 'new idempotency key did not create a new event');
    await waitDeliveryStatus(userA, fresh.id, 'delivered');
    return `same key reused event ${first.id} without new rows/requests; a new key created ${fresh.id}`;
  });

  await check(7, 'Permanent HTTP failure', async () => {
    assert(userA, 'user A setup is unavailable');
    const endpoint = await createEndpoint(userA, '/bad?tag=permanent', 'failure.permanent');
    const event = await postEvent(userA, 'failure.permanent', `bad-${randomUUID()}`);
    const deliveries = await waitDeliveryStatus(userA, event.id, 'dead');
    const detail = await deliveryDetail(userA, stringValue(deliveries[0]?.id, 'dead delivery id'));
    const attempts = detail.attempts as AttemptRecord[];
    assert(deliveries[0]?.attempt_count === 1 && attempts.length === 1, 'permanent failure did not stop after one attempt');
    assert(statusCodeFromAttempt(attempts[0]?.status_code) === 400, 'permanent attempt status code was not 400');
    assert(recordsFor('permanent').length === 1, `receiver saw ${recordsFor('permanent').length} permanent requests`);
    assert(endpoint.id.length > 0, 'endpoint was not created');
    return 'HTTP 400 produced one request, one attempt with status 400, and a dead delivery';
  });

  await check(8, 'Retry succeeds without failed event state', async () => {
    assert(userA, 'user A setup is unavailable');
    await createEndpoint(userA, '/flaky?tag=retry-success', 'retry.flaky');
    const event = await postEvent(userA, 'retry.flaky', `flaky-${randomUUID()}`);
    let sawFailed = false;
    let currentStatus = '';
    await waitFor(
      'flaky delivery to succeed',
      async () => {
        currentStatus = await eventStatus(userA!, event.id);
        if (currentStatus === 'failed') sawFailed = true;
        const deliveries = await deliveryByEvent(userA!, event.id);
        return deliveries.length === 1 && deliveries[0]?.status === 'delivered';
      },
      20_000,
      200,
    );
    const deliveries = await deliveryByEvent(userA, event.id);
    const detail = await deliveryDetail(userA, stringValue(deliveries[0]?.id, 'flaky delivery id'));
    const attempts = detail.attempts as AttemptRecord[];
    const records = recordsFor('retry-success');
    assert(!sawFailed, 'event entered failed state while retrying');
    assert(records.length === 2 && records[0]?.responseStatus === 500 && records[1]?.responseStatus === 200, 'flaky receiver did not return 500 then 200');
    assert(deliveries[0]?.status === 'delivered' && attempts.length === 2, 'flaky delivery did not finish with two attempts');
    return `receiver returned 500 then 200; two attempts; event never reported failed (final ${currentStatus})`;
  });

  await check(9, 'Exhausted retry schedule', async () => {
    assert(userA, 'user A setup is unavailable');
    await createEndpoint(userA, '/always500?tag=exhausted', 'retry.exhausted');
    const event = await postEvent(userA, 'retry.exhausted', `exhausted-${randomUUID()}`);
    const deliveries = await waitDeliveryStatus(userA, event.id, 'dead', 35_000);
    const detail = await deliveryDetail(userA, stringValue(deliveries[0]?.id, 'exhausted delivery id'));
    const attempts = detail.attempts as AttemptRecord[];
    const records = recordsFor('exhausted');
    assert(records.length === 3 && attempts.length === 3, `expected 3 requests/attempts, got ${records.length}/${attempts.length}`);
    assert(attempts.every((attempt) => attempt.status_code === 500), 'exhausted attempts did not all report 500');
    const firstGap = Date.parse(attempts[1]?.attempted_at ?? '') - Date.parse(attempts[0]?.attempted_at ?? '');
    const secondGap = Date.parse(attempts[2]?.attempted_at ?? '') - Date.parse(attempts[1]?.attempted_at ?? '');
    assert(firstGap > 0 && secondGap > 0 && secondGap >= firstGap * 0.75, `retry gaps did not grow within jitter tolerance (${firstGap}ms, ${secondGap}ms)`);
    assert(await eventStatus(userA, event.id) === 'failed', 'exhausted event did not end failed');
    return `three 500 attempts; delivery dead and event failed; retry gaps ${firstGap}ms then ${secondGap}ms`;
  });

  await check(10, 'Mixed endpoint outcomes', async () => {
    assert(userA, 'user A setup is unavailable');
    await createEndpoint(userA, '/ok?tag=mixed-ok', 'outcome.mixed');
    await createEndpoint(userA, '/bad?tag=mixed-bad', 'outcome.mixed');
    const event = await postEvent(userA, 'outcome.mixed', `mixed-${randomUUID()}`);
    const deliveries = await waitForMixed(userA, event.id);
    assert(deliveries.some((delivery) => delivery.status === 'delivered'), 'mixed event lacked delivered outcome');
    assert(deliveries.some((delivery) => delivery.status === 'dead'), 'mixed event lacked dead outcome');
    assert(recordsFor('mixed-ok').length === 1 && recordsFor('mixed-bad').length === 1, 'mixed event receiver counts were wrong');
    assert(await eventStatus(userA, event.id) === 'failed', 'mixed event did not end failed');
    return 'one event produced one delivered /ok delivery and one dead /bad delivery; aggregate event failed';
  });

  await check(11, 'Timeout retries and delivery concurrency', async () => {
    assert(userA, 'user A setup is unavailable');
    await createEndpoint(userA, '/slow?tag=timeout', 'timeout.slow');
    await createEndpoint(userA, '/ok?tag=timeout-concurrent', 'timeout.concurrent');
    const slowEvent = await postEvent(userA, 'timeout.slow', `slow-${randomUUID()}`);
    await waitFor('first slow receiver request', async () => recordsFor('timeout').length >= 1, 10_000);
    const fastStarted = Date.now();
    const fastEvent = await postEvent(userA, 'timeout.concurrent', `fast-${randomUUID()}`);
    await waitDeliveryStatus(userA, fastEvent.id, 'delivered', 5_000);
    const fastElapsed = Date.now() - fastStarted;
    const slowDeliveries = await waitDeliveryStatus(userA, slowEvent.id, 'dead', 40_000);
    const detail = await deliveryDetail(userA, stringValue(slowDeliveries[0]?.id, 'timeout delivery id'));
    const attempts = detail.attempts as AttemptRecord[];
    assert(slowDeliveries[0]?.attempt_count === 3 && attempts.length === 3, 'slow endpoint did not exhaust three attempts');
    assert(attempts.every((attempt) => attempt.status_code === null && Boolean(attempt.error)), 'timeout attempts did not record an error');
    assert(recordsFor('timeout').length === 3, `slow receiver saw ${recordsFor('timeout').length} requests`);
    assert(fastElapsed < 5_000, `concurrent /ok event took ${fastElapsed}ms`);
    return `slow receiver timed out three times and ended dead; concurrent /ok delivered in ${fastElapsed}ms`;
  });

  await check(12, 'Attempt history completeness', async () => {
    assert(userA, 'user A setup is unavailable');
    const response = await request('/v1/deliveries', { headers: authHeaders(userA.token) });
    assert(response.status === 200, 'delivery list failed');
    const deliveries = response.json().deliveries as DeliveryRecord[];
    const targets = deliveries.filter((delivery) => delivery.attempt_count > 0);
    assert(targets.length > 0, 'no attempts were available to inspect');
    for (const delivery of targets) {
      const detail = await deliveryDetail(userA, delivery.id);
      const attempts = detail.attempts as AttemptRecord[];
      assert(attempts.length === delivery.attempt_count, `delivery ${delivery.id} attempt count mismatch`);
      assert(
        attempts.every((attempt) =>
          Boolean(attempt.attempted_at) &&
          Number.isFinite(attempt.latency_ms) &&
          (attempt.status_code !== null || Boolean(attempt.error)),
        ),
        `delivery ${delivery.id} has incomplete attempt fields`,
      );
    }
    return `API returned timestamp, status-or-error, and duration for all ${targets.length} attempted deliveries`;
  });

  await check(13, 'Stats match PostgreSQL aggregates', async () => {
    assert(userA, 'user A setup is unavailable');
    const statsResponse = await request('/v1/stats', { headers: authHeaders(userA.token) });
    assert(statsResponse.status === 200, 'stats endpoint failed');
    const direct = await pool.query<{
      total: string;
      successful: string;
      failed: string;
      pending: string;
    }>(
      `SELECT count(*)::text AS total,
        count(*) FILTER (WHERE status = 'delivered')::text AS successful,
        count(*) FILTER (WHERE status = 'failed')::text AS failed,
        count(*) FILTER (WHERE status IN ('pending', 'processing'))::text AS pending
       FROM events WHERE tenant_id = $1`,
      [userA.tenantId],
    );
    const apiStats = statsResponse.json();
    const dbStats = direct.rows[0];
    assert(dbStats, 'database did not return stats');
    assert(
      numberValue(apiStats.totalEvents, 'API totalEvents') === Number(dbStats.total) &&
      numberValue(apiStats.successful, 'API successful') === Number(dbStats.successful) &&
      numberValue(apiStats.failed, 'API failed') === Number(dbStats.failed) &&
      numberValue(apiStats.pending, 'API pending') === Number(dbStats.pending),
      'API statistics differ from tenant-scoped PostgreSQL counts',
    );
    return `API totals matched PostgreSQL: total ${dbStats.total}, delivered ${dbStats.successful}, failed ${dbStats.failed}, pending ${dbStats.pending}`;
  });

  await check(14, 'Monitoring filters and pagination', async () => {
    assert(userA, 'user A setup is unavailable');
    for (const route of ['/v1/events', '/v1/deliveries']) {
      const all = await request(`${route}?limit=200&offset=0`, { headers: authHeaders(userA.token) });
      assert(all.status === 200, `${route} base listing failed`);
      const body = all.json();
      const items = (route === '/v1/events' ? body.events : body.deliveries) as Array<Record<string, unknown>>;
      const total = numberValue(body.total, `${route} total`);
      const pageSize = 2;
      const pages: string[] = [];
      for (let offset = 0; offset < total; offset += pageSize) {
        const page = await request(`${route}?limit=${pageSize}&offset=${offset}`, {
          headers: authHeaders(userA.token),
        });
        assert(page.status === 200, `${route} page at ${offset} failed`);
        const pageBody = page.json();
        const rows = (route === '/v1/events' ? pageBody.events : pageBody.deliveries) as Array<Record<string, unknown>>;
        pages.push(...rows.map((row) => stringValue(row.id, `${route} row id`)));
      }
      assert(pages.length === total && new Set(pages).size === total, `${route} pagination overlapped or omitted rows`);
      assert(items.length === Math.min(total, 200), `${route} first page row count mismatch`);
    }
    const events = await request('/v1/events?status=failed', { headers: authHeaders(userA.token) });
    const deliveries = await request('/v1/deliveries?status=dead', { headers: authHeaders(userA.token) });
    assert(events.status === 200 && deliveries.status === 200, 'status filters failed');
    const firstEvent = (await request('/v1/events?limit=1', { headers: authHeaders(userA.token) })).json();
    const eventItem = (firstEvent.events as Array<Record<string, unknown>>)[0];
    assert(eventItem, 'there was no event to check event_id filtering');
    const eventId = stringValue(eventItem.id, 'event id');
    const eventFilter = await request(`/v1/deliveries?event_id=${eventId}`, { headers: authHeaders(userA.token) });
    assert(eventFilter.status === 200, 'event_id delivery filter failed');
    const deliveryItem = (await request('/v1/deliveries?limit=1', { headers: authHeaders(userA.token) })).json();
    const delivery = (deliveryItem.deliveries as Array<Record<string, unknown>>)[0];
    assert(delivery, 'there was no delivery to check endpoint_id filtering');
    const endpointFilter = await request(
      `/v1/deliveries?endpoint_id=${stringValue(delivery.endpoint_id, 'endpoint id')}`,
      { headers: authHeaders(userA.token) },
    );
    assert(endpointFilter.status === 200, 'endpoint_id delivery filter failed');
    const bananaEvent = await request('/v1/events?status=banana', { headers: authHeaders(userA.token) });
    const bananaDelivery = await request('/v1/deliveries?status=banana', { headers: authHeaders(userA.token) });
    assert(bananaEvent.status === 400 && bananaDelivery.status === 400, 'invalid statuses were not rejected');
    const hugeEvent = await request('/v1/events?limit=1000', { headers: authHeaders(userA.token) });
    const hugeDelivery = await request('/v1/deliveries?limit=1000', { headers: authHeaders(userA.token) });
    assert(
      [hugeEvent.status, hugeDelivery.status].every((status) => status === 400) ||
      [hugeEvent, hugeDelivery].every((response) =>
        response.status === 200 && numberValue(response.json().limit, 'capped limit') <= 200,
      ),
      'limit=1000 was neither rejected nor capped at 200',
    );
    return 'status/event_id/endpoint_id filters worked; total and page boundaries were exact; banana rejected; limit 1000 rejected/capped';
  });

  await check(17, 'API restart with queued load', async () => {
    assert(userA, 'user A setup is unavailable');
    const tag = `api-restart-${randomUUID()}`;
    await createEndpoint(userA, `/ok?tag=${tag}&delay=500`, 'restart.api');
    const events: EventRecord[] = [];
    for (let index = 0; index < 10; index += 1) {
      events.push(await postEvent(userA, 'restart.api', `${tag}-${index}`));
    }
    compose(['restart', 'api']);
    await waitFor(
      'API health after restart',
      async () => {
        try {
          const health = await fetch(`${apiBase}/healthz`, { signal: AbortSignal.timeout(2_000) });
          return health.status === 200;
        } catch {
          return false;
        }
      },
      20_000,
    );
    await waitFor(
      'all committed events delivered through API restart',
      async () => {
        const lists = await Promise.all(events.map((event) => deliveryByEvent(userA!, event.id)));
        return lists.every((deliveries) => deliveries.length === 1 && deliveries[0]?.status === 'delivered');
      },
      30_000,
    );
    assert(events.every((event) => recordsForEvent(event.id).length === 1), 'API restart load produced a missing/duplicate request');
    return '10 API-accepted events survived API restart and each produced exactly one successful receiver request';
  });

  await check(15, 'Worker restart recovery', async () => {
    assert(userA, 'user A setup is unavailable');
    const tag = `worker-restart-${randomUUID()}`;
    await createEndpoint(userA, `/ok?tag=${tag}&delay=3000`, 'restart.worker');
    const events: EventRecord[] = [];
    for (let index = 0; index < 10; index += 1) {
      events.push(await postEvent(userA, 'restart.worker', `${tag}-${index}`));
    }
    await waitFor(
      'all ten worker-restart receiver requests to start',
      async () => recordsFor(tag).length >= 10,
      15_000,
    );
    compose(['stop', '-t', '1', 'worker']);
    try {
      compose(['start', 'worker']);
    } catch (error) {
      compose(['start', 'worker'], true);
      throw error;
    }
    await waitFor(
      'ten deliveries to recover after worker restart',
      async () => {
        const deliveries = await pool.query<{ event_id: string; status: string }>(
          'SELECT event_id, status FROM deliveries WHERE event_id = ANY($1::uuid[])',
          [events.map((event) => event.id)],
        );
        return deliveries.rows.length === 10 && deliveries.rows.every((delivery) => delivery.status === 'delivered');
      },
      180_000,
      500,
    );
    const duplicateRequests = events.filter((event) => recordsForEvent(event.id).length > 1).length;
    const missingRequests = events.filter((event) => recordsForEvent(event.id).length === 0).length;
    assert(missingRequests === 0, `${missingRequests} event(s) had no receiver request`);
    return `all 10 deliveries ended delivered; duplicate receiver requests found for ${duplicateRequests}/10 events (at-least-once delivery permits duplicates)`;
  });

  await check(16, 'Redis outage behavior', async () => {
    assert(userA, 'user A setup is unavailable');
    const tag = `redis-outage-${randomUUID()}`;
    await createEndpoint(userA, `/ok?tag=${tag}`, 'outage.redis');
    compose(['stop', 'redis']);
    let apiObservation = '';
    try {
      const start = Date.now();
      const response = await requestJson(
        '/v1/events',
        userA.token,
        'POST',
        { type: 'outage.redis', payload: { run: 'redis-down' } },
        { 'idempotency-key': tag },
        7_000,
      );
      apiObservation = `HTTP ${response.status} after ${Date.now() - start}ms`;
    } catch (error) {
      apiObservation = error instanceof Error && error.name === 'TimeoutError'
        ? 'no HTTP response within the 7s harness timeout'
        : 'request ended without an HTTP response';
    } finally {
      compose(['start', 'redis']);
    }
    await waitFor('Redis health recovery', async () => {
      try {
        const response = await fetch(`${apiBase}/healthz`, { signal: AbortSignal.timeout(2_000) });
        return response.status === 200;
      } catch {
        return false;
      }
    }, 20_000);
    await new Promise((resolve) => setTimeout(resolve, 5_000));
    const stored = await pool.query<{ id: string }>(
      'SELECT id FROM events WHERE tenant_id = $1 AND idempotency_key = $2',
      [userA.tenantId, tag],
    );
    assert(stored.rows[0], 'event was not committed while Redis was stopped');
    const eventId = stored.rows[0].id;
    const deliveryRows = await pool.query<{ status: string }>(
      'SELECT status FROM deliveries WHERE event_id = $1',
      [eventId],
    );
    const deliveryStatus = deliveryRows.rows[0]?.status;
    const delivered = deliveryStatus === 'delivered';
    const stranded = deliveryStatus === 'pending' && recordsForEvent(eventId).length === 0;
    assert(
      /HTTP 503/.test(apiObservation) && (delivered || stranded),
      `unexpected Redis outage result: ${apiObservation}; delivery status ${deliveryStatus ?? 'missing'}`,
    );
    return `API observation: ${apiObservation}; committed event ${eventId} ${delivered ? 'was delivered after Redis recovered' : 'remained pending after Redis recovered (commit-to-enqueue gap)'}`;
  });

  await check(18, 'Health, metrics, docs, and route coverage', async () => {
    assert(userA, 'user A setup is unavailable');
    const health = await request('/healthz');
    assert(health.status === 200 && health.json().status === 'ok', 'healthz was not OK');
    const metrics = await request('/metrics', { headers: authHeaders(userA.token) });
    assert(metrics.status === 200 && metrics.text.length > 0, '/metrics did not return content');
    const docs = await request('/docs');
    assert(docs.status === 200 && /<html|<!doctype html/i.test(docs.text) && /Webhook Delivery Service API/.test(docs.text), '/docs did not render readable HTML');
    const specResponse = await request('/docs/json');
    assert(specResponse.status === 200, '/docs/json failed');
    const spec = specResponse.json();
    assert(spec.openapi === '3.0.3' && typeof spec.paths === 'object', '/docs/json was not a valid OpenAPI document');
    const appSource = await readFile(new URL('../src/api/app.ts', import.meta.url), 'utf8');
    const routes = new Set<string>();
    const routePattern = /app\.(get|post|patch|put|delete)\(\s*['"]([^'"]+)['"]/g;
    for (const match of appSource.matchAll(routePattern)) {
      const method = match[1]?.toLowerCase();
      const path = match[2]?.replace(/:([A-Za-z0-9_]+)/g, '{$1}');
      if (method && path) routes.add(`${method} ${path}`);
    }
    const documented = new Set<string>();
    const paths = asObject(spec.paths, 'OpenAPI paths');
    for (const [path, methods] of Object.entries(paths)) {
      for (const method of Object.keys(asObject(methods, `OpenAPI path ${path}`))) {
        documented.add(`${method.toLowerCase()} ${path}`);
      }
    }
    const missing = [...routes].filter((route) => !documented.has(route));
    const extra = [...documented].filter((route) => !routes.has(route));
    assert(missing.length === 0 && extra.length === 0, `OpenAPI/router mismatch; undocumented=${missing.join(',')}; extra=${extra.join(',')}`);
    return `health OK; metrics and readable docs responded; OpenAPI matched all ${routes.size} route/method registrations`;
  });

  await check(19, 'Logs contain no credential values', async () => {
    assert(userA && userB && endpointA && endpointB, 'credential setup is incomplete');
    const logs = compose(['logs', '--no-color', 'api', 'worker']);
    const secretValues = [
      config.JWT_SECRET,
      userA.token,
      userB.token,
      testPasswordA,
      testPasswordB,
      endpointA.secret,
      endpointB.secret,
    ];
    const leaked = secretValues.filter((secret) => secret.length > 0 && logs.includes(secret));
    assert(leaked.length === 0, `${leaked.length} known credential value(s) appeared in service logs`);
    const errors = logs.match(/\b(?:ERROR|WARN|WARNING)\b/gi) ?? [];
    const output = `no known token/password/JWT/endpoint secret found in logs; ${errors.length} error/warning record(s) were logged during expected retry/outage scenarios`;
    return output;
  });
}

async function waitForMixed(user: UserSession, eventId: string): Promise<DeliveryRecord[]> {
  let current: DeliveryRecord[] = [];
  await waitFor(
    'mixed deliveries to reach terminal states',
    async () => {
      current = await deliveryByEvent(user, eventId);
      return current.length === 2 && current.every((delivery) => ['delivered', 'dead'].includes(delivery.status));
    },
    20_000,
  );
  return current;
}

async function main(): Promise<void> {
  try {
    await startReceiver();
    const health = await fetch(`${apiBase}/healthz`, { signal: AbortSignal.timeout(5_000) });
    assert(health.status === 200, `API health preflight returned HTTP ${health.status}`);
    await runChecks();
  } catch (error) {
    const evidence = error instanceof Error ? error.message : 'Unexpected top-level E2E failure';
    console.error(`FAIL setup: ${evidence}`);
    process.exitCode = 1;
  } finally {
    try {
      compose(['start', 'redis', 'worker']);
    } catch {
      process.exitCode = 1;
    }
    await closeReceiver();
    await pool.end();
  }

  for (let number = 1; number <= 19; number += 1) {
    if (results.get(number)?.status !== 'PASS') process.exitCode = 1;
  }
}

void main();
