# Webhook Delivery Service

A multi-tenant webhook service for accepting producer events and delivering them
to each active endpoint belonging to the authenticated tenant. Events are
idempotent per tenant, deliveries are signed, and retryable failures are
retried through BullMQ with a PostgreSQL-backed dead-letter state.

## Architecture

```mermaid
flowchart LR
  Producer -->|Bearer API key, event + Idempotency-Key| API[Fastify API]
  API -->|SHA-256 tenant lookup, token bucket| Redis[(Redis 7)]
  API -->|transaction: event + deliveries| DB[(PostgreSQL 16)]
  API -->|enqueue after commit| Queue[BullMQ deliveries queue]
  Queue --> Worker[Delivery worker]
  Worker -->|signed HTTP POST| Endpoint[Subscriber endpoint]
  Worker -->|attempts, status, circuit breaker| DB
  Sweeper[30-second recovery sweeper] -->|re-enqueue due pending deliveries| Queue
  API -->|health and Prometheus metrics| Operator
```

Tenant records and API-key hashes are provisioned in PostgreSQL. API keys are
only accepted as `Authorization: Bearer <api_key>` and are SHA-256 hashed before
lookup. The plaintext API key is never stored or logged.

## Delivery guarantees

- **At-least-once delivery:** a receiver can see the same delivery more than
  once, including after a worker crash or a network timeout.
- **Idempotent ingestion:** `POST /v1/events` requires an `Idempotency-Key`.
  The unique key is scoped to a tenant. A repeat returns the original event
  without inserting more deliveries.
- **Receiver deduplication:** `webhook-id` is stable for a delivery across
  retries. Receivers should store processed IDs and treat repeats as no-ops.
- **Commit before enqueue:** event and delivery rows commit together before
  BullMQ jobs are added. If Redis is unavailable after commit, a retry remains
  safe and the sweeper recovers pending deliveries.
- **Delivery state is in PostgreSQL:** `deliveries.status = 'dead'` is the
  dead-letter state; attempt history remains in `delivery_attempts`.

## Signature verification

Each endpoint receives a generated secret once when it is created. For every
request, the sender serializes the event JSON once and signs the exact bytes
using HMAC-SHA256:

```text
HMAC-SHA256(secret, "<webhook-timestamp>.<raw request body>")
```

The hex digest is sent in `webhook-signature`. Verify the raw body before JSON
parsing; re-serializing parsed JSON can change the bytes. A receiver should also
reject timestamps more than five minutes old and compare signatures in constant
time:

```js
import { createHmac, timingSafeEqual } from 'node:crypto';

function verifyWebhook({ secret, timestamp, signature, rawBody }) {
  const timestampSeconds = Number(timestamp);
  const ageSeconds = Math.floor(Date.now() / 1000) - timestampSeconds;
  if (!Number.isSafeInteger(timestampSeconds) || Math.abs(ageSeconds) > 300) {
    return false;
  }

  const expected = createHmac('sha256', secret)
    .update(`${timestamp}.`)
    .update(rawBody)
    .digest();
  if (!/^[\da-f]{64}$/i.test(signature)) return false;
  const received = Buffer.from(signature, 'hex');
  return (
    received.length === expected.length && timingSafeEqual(received, expected)
  );
}
```

`webhook-id` is the delivery ID; use it as the receiver's deduplication key.

## Retry and failure handling

The retry delay is `min(6 hours, 10 seconds × 2^(attempt - 1))` multiplied by
jitter from 0.5 to 1.0. A valid `Retry-After` value is honored as a minimum
delay. The configured default is eight total attempts (the first request plus
up to seven retries).

| Failed attempt | Jittered delay before the next retry |
| -------------: | -----------------------------------: |
|              1 |                         5–10 seconds |
|              2 |                        10–20 seconds |
|              3 |                        20–40 seconds |
|              4 |                        40–80 seconds |
|              5 |                       80–160 seconds |
|              6 |                      160–320 seconds |
|              7 |                      320–640 seconds |
|              8 |    Terminal: delivery is marked dead |

- HTTP 2xx marks delivery successful and resets the endpoint failure counter.
- HTTP 4xx other than 408/429 is permanent and goes directly to dead.
- HTTP 5xx, 408, 429, network errors, and timeouts are retried.
- After ten consecutive endpoint failures, the endpoint circuit breaker
  deactivates it and logs a warning. A deactivated endpoint is not sent new
  deliveries.
- The sweeper runs every 30 seconds and re-enqueues due pending deliveries
  that have no active BullMQ job. Jobs use the delivery ID as a deterministic
  job ID.
- SIGTERM/SIGINT stops accepting worker jobs, waits for in-flight work, and
  closes the worker, PostgreSQL pool, and Redis connections.

## Run locally

Requirements: Node.js 20+, npm, and Docker Desktop with Docker Compose.

Run these commands in PowerShell from the repository directory:

```powershell
npm install
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
npm run db:up
npm run migrate
npm run seed
```

`npm run seed` creates the `demo` tenant and prints its generated `whk_` API
key once. Save it securely. To rotate the demo key later, run
`npm run seed -- --rotate`.

Start the API in one PowerShell terminal:

```powershell
npm run dev
```

Start the worker in a second terminal:

```powershell
npm run start:worker
```

Once both are ready, run the end-to-end smoke test in another terminal:

```powershell
npm run smoke
```

The smoke test checks the API and worker, creates a temporary tenant and local
receiver, posts the same idempotency key twice, and verifies the HMAC and single
delivery. For production mode, use `npm run build`, then `npm run start` for
the compiled API. Configuration is read from `.env` and validated with zod:

| Variable              | Default                                                | Description                        |
| --------------------- | ------------------------------------------------------ | ---------------------------------- |
| `DATABASE_URL`        | `postgres://postgres:postgres@localhost:5432/webhooks` | PostgreSQL connection              |
| `REDIS_URL`           | `redis://localhost:6379`                               | Redis connection                   |
| `LOG_LEVEL`           | `info`                                                 | Pino log level                     |
| `PORT`                | `3000`                                                 | API listen port                    |
| `HOST`                | `0.0.0.0`                                              | API listen host                    |
| `WORKER_CONCURRENCY`  | `20`                                                   | Concurrent delivery jobs           |
| `RETRY_ATTEMPTS`      | `8`                                                    | Total delivery attempts            |
| `RETRY_BASE_MS`       | `10000`                                                | Base retry delay                   |
| `RETRY_MAX_MS`        | `21600000`                                             | Exponential retry delay cap        |
| `SWEEPER_INTERVAL_MS` | `30000`                                                | Pending-delivery recovery interval |

The Postgres Compose service, user, password, and database default to
`postgres`, `postgres`, `postgres`, and `webhooks`. `npm run db:psql` opens an
interactive `psql` session using those settings.

Example requests in PowerShell using `Invoke-RestMethod`:

```powershell
$apiKey = "<paste-the-demo-key>"
$endpoint = Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:3000/v1/endpoints" `
  -Headers @{ Authorization = "Bearer $apiKey" } `
  -ContentType "application/json" `
  -Body (@{ url = "https://receiver.example/webhooks" } | ConvertTo-Json)

$event = Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:3000/v1/events" `
  -Headers @{
    Authorization = "Bearer $apiKey"
    "Idempotency-Key" = "order-123-created"
  } `
  -ContentType "application/json" `
  -Body (@{ type = "order.created"; payload = @{ order_id = "123" } } | ConvertTo-Json -Depth 10)
```

The same requests using `curl.exe` from PowerShell:

```powershell
curl.exe -X POST "http://localhost:3000/v1/endpoints" `
  -H "Authorization: Bearer $apiKey" `
  -H "Content-Type: application/json" `
  -d "{`"url`":`"https://receiver.example/webhooks`"}"

curl.exe -X POST "http://localhost:3000/v1/events" `
  -H "Authorization: Bearer $apiKey" `
  -H "Idempotency-Key: order-123-created" `
  -H "Content-Type: application/json" `
  -d "{`"type`":`"order.created`",`"payload`":{`"order_id`":`"123`"}}"
```

The endpoint-creation response includes its generated signing secret once.
Store it securely at the receiver. `GET /healthz` checks PostgreSQL and Redis;
`GET /metrics` returns basic Prometheus text metrics. `GET /` is public and
returns service metadata and route links.

## Troubleshooting

- **Port already in use:** set `PORT` in `.env` for the API, `POSTGRES_PORT`
  for Postgres, or `REDIS_PORT` for Redis, then restart the affected service.
- **Containers not healthy:** run `docker compose ps` and
  `docker compose logs postgres redis` to inspect startup and health-check logs.
- **`role "postgres" does not exist`:** the existing Docker volume may have
  been initialized with the old `webhooks` role. This removes the local
  database and Redis volumes; run `docker compose down -v`, then
  `npm run db:up` and `npm run migrate` to recreate them with the current
  credentials.
- **Redis connection refused:** check that `npm run db:up` completed and Redis
  is healthy with `docker compose ps`; confirm `REDIS_URL` in `.env` uses the
  host port configured by `REDIS_PORT`.

## Tests and CI

```powershell
npm run lint
npm run typecheck
npm test -- --runInBand
```

Unit tests run without containers. To run integration tests against real
PostgreSQL and Redis Testcontainers, Docker must be running. Enable them in
PowerShell before running Jest:

```powershell
$env:RUN_INTEGRATION_TESTS = "1"
npm test -- --runInBand
$env:RUN_INTEGRATION_TESTS = $null
```

The GitHub Actions workflow runs lint, strict TypeScript checking, Jest with
coverage (including Testcontainers), and a Docker image build on pushes and pull
requests.

## Load testing

Install k6 separately. Start the local stack as described above, then provision
three load-test tenants and their local API-key file:

```powershell
npm run seed -- --tenants 3
```

Start the mock receiver in one PowerShell terminal:

```powershell
npm run loadtest:mock
```

In another terminal, the k6 script reads its tenant credentials from the
gitignored `loadtest/tenants.json`, registers signed normal and always-failing
receiver endpoints, then ramps up and posts 10,000 events with deliberate
idempotency-key repeats:

```powershell
npm run loadtest
```

The script gates p95 ingestion latency and ingestion error rate. The mock
receiver's `/stats` endpoint reports invalid signatures, unique webhook IDs,
and duplicate webhook IDs. After the worker has drained the workload, print
the database report with:

```powershell
npm run loadtest:report
```

The SQL report includes pending/delivered/dead counts, success rate, average
attempts per delivered delivery, and p95 time-to-delivery. Load-test results
should be filled in only after a real run:

| Metric                         | Measured result       |
| ------------------------------ | --------------------- |
| Events/sec                     | [fill after real run] |
| Success rate                   | [fill after real run] |
| p95 ingestion latency          | [fill after real run] |
| Duplicate webhook IDs received | [fill after real run] |

## Trade-offs and what I'd do next

- Tenant creation and API-key rotation are intentionally handled out of band;
  a production control plane should provision tenants, rotate keys, and expose
  credentials once.
- Delivery is at-least-once, not exactly-once. Receiver-side idempotency is
  required for side effects.
- The queue and worker are shared across tenants. Per-tenant fairness and
  concurrency quotas could prevent a high-volume tenant from consuming shared
  capacity.
- Endpoint URLs currently require HTTP or HTTPS but are not constrained by an
  outbound network policy. A production deployment should block private,
  loopback, link-local, and cloud metadata destinations and re-check DNS on
  redirects to reduce SSRF risk.
- Metrics are intentionally lightweight. Production operations should add
  histograms, queue-lag alerts, endpoint health views, and tracing.
- The sweeper is a bounded database poll. At larger scale, shard its scan or
  use a durable outbox and partitioned queueing strategy.
