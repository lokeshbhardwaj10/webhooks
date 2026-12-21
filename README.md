# Webhook Delivery Service

A focused, multi-tenant webhook delivery service built with TypeScript,
Fastify, PostgreSQL, Redis, and BullMQ.

## Architecture

```mermaid
flowchart LR
  Client -->|JWT + JSON| API[Fastify API]
  API -->|SQL| Postgres[(PostgreSQL)]
  API -->|enqueue delivery| Redis[(Redis)]
  Redis -->|BullMQ job| Worker[Background Worker]
  Worker -->|HTTP POST| Receiver[Subscriber Endpoint]
  Worker -->|attempt status| Postgres
```

The API and worker are separate processes in the modular monolith. PostgreSQL
stores tenants, users, memberships, endpoints, events, deliveries, and attempt
history. Redis only provides BullMQ queue storage.

## Features

- User registration and login with bcrypt password hashes and JWT authentication
- Organizations (tenants) with membership checks and tenant-scoped SQL queries
- Endpoint creation, update, deletion, enable/disable, and event-type filtering
- Zod-validated event ingestion with tenant-scoped idempotency keys
- BullMQ background delivery, HMAC-SHA256 payload signing, and attempt history
- Exponential backoff, dead-letter handling, and `/v1/stats`

## Run locally

Requirements: Node.js 20+, Docker Desktop, and Docker Compose.

```powershell
npm ci
Copy-Item .env.example .env
$bytes = New-Object byte[] 48
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$secret = [Convert]::ToBase64String($bytes)
(Get-Content .env) -replace '^JWT_SECRET=.*$', "JWT_SECRET=$secret" |
  Set-Content -Encoding ascii .env
docker compose up -d --wait postgres redis
npm run migrate
npm run dev
```

In another terminal:

```powershell
npm run start:worker
npm run smoke
```

The smoke command registers and logs in a fresh user, creates a local receiver
endpoint, posts an event, and verifies both successful delivery and its single
HTTP 200 attempt record. Local endpoints are blocked by default; set
`ALLOW_LOCAL_ENDPOINTS=true` in development or test to run this smoke check
against a loopback receiver.

For a full runtime check against the running Docker Compose stack, start the
stack with `docker compose up -d --build --wait`, then run `npm run e2e`. The
check exercises the real API, worker, PostgreSQL, and Redis and restarts/stops
services while testing recovery. It temporarily creates test data; clean up
the local stack and its volumes afterward with `docker compose down -v`.

For the full Docker stack:

```powershell
docker compose up --build --wait
docker compose ps
```

The API is available at `http://localhost:3000` and API documentation at
`http://localhost:3000/docs` (`/docs/json` serves the OpenAPI specification).
Set `JWT_SECRET` in `.env` to a unique random value of at least 32 characters
before starting the API or worker; the application does not provide a default.

Configuration is validated at startup:

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://postgres:change-me@localhost:5432/webhooks` | PostgreSQL |
| `REDIS_URL` | `redis://localhost:6379` | Redis/BullMQ |
| `JWT_SECRET` | required (32+ characters) | JWT signing secret |
| `JWT_EXPIRES_IN` | `24h` | JWT lifetime |
| `PORT` | `3000` | API port |
| `HOST` | `0.0.0.0` | API bind address |
| `WORKER_CONCURRENCY` | `20` | Worker job concurrency |
| `RETRY_ATTEMPTS` | `8` | Total delivery attempts |
| `RETRY_BASE_MS` | `10000` | Base retry delay |
| `RETRY_MAX_MS` | `21600000` | Maximum retry delay |
| `ALLOW_LOCAL_ENDPOINTS` | `false` | Permit loopback/private endpoints only in `development` or `test` |

Keep secrets in `.env`; `.env.example` contains placeholders only.

## API overview

Register and log in:

```powershell
$register = Invoke-RestMethod -Method Post `
  -Uri "http://localhost:3000/v1/auth/register" `
  -ContentType "application/json" `
  -Body (@{
    email = "owner@example.com"
    password = "password123"
    organizationName = "My Organization"
  } | ConvertTo-Json)

$token = $register.token
```

Create an endpoint:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:3000/v1/endpoints" `
  -Headers @{ Authorization = "Bearer $token" } `
  -ContentType "application/json" `
  -Body (@{
    url = "https://receiver.example/webhooks"
    eventTypes = @("order.created")
  } | ConvertTo-Json)
```

Ingest an event:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:3000/v1/events" `
  -Headers @{
    Authorization = "Bearer $token"
    "Idempotency-Key" = "order-123-created"
  } `
  -ContentType "application/json" `
  -Body (@{
    type = "order.created"
    payload = @{ order_id = "123" }
  } | ConvertTo-Json -Depth 10)
```

Main routes:

| Method | Route | Purpose |
| --- | --- | --- |
| POST | `/v1/auth/register` | Register user and organization |
| POST | `/v1/auth/login` | Login and receive JWT |
| GET | `/v1/organizations` | List memberships |
| GET/POST/PATCH/DELETE | `/v1/endpoints` and `/v1/endpoints/:id` | Endpoint monitoring and CRUD |
| GET/POST | `/v1/events` and `/v1/events/:id` | Event monitoring and ingestion |
| GET | `/v1/deliveries` | List tenant deliveries |
| GET | `/v1/deliveries/:id` | Delivery status and attempt history |
| GET | `/v1/stats` | Tenant event totals |
| GET | `/healthz` | PostgreSQL and Redis health |
| GET | `/docs` | Swagger/OpenAPI documentation |

## Delivery and retries

The retry delay is:

`min(RETRY_MAX_MS, RETRY_BASE_MS * 2^(attempt - 1)) * random(0.5, 1.0)`

HTTP 408, 429, and 5xx responses plus network errors are retried. Other HTTP
4xx responses are terminal. Successful deliveries are marked `delivered`;
permanently failed deliveries remain in the dead-letter state. Each attempt
records HTTP status, timestamp, duration, and error text.

The default schedule is approximately 5-10 seconds for attempt 1, 10-20 seconds
for attempt 2, and 20-40 seconds for attempt 3, with jitter and
`RETRY_MAX_MS`/`RETRY_ATTEMPTS` controlling the terminal behavior.

## Delivery states

Each delivery tracks one event-to-endpoint attempt sequence. `pending` means it
is queued or waiting for its next retry; `processing` means the worker is
handling it; `delivered` means the receiver accepted it; and `dead` means it
failed permanently or exhausted its configured attempts. The `failed` status
is available for terminal failures in the data model.

An event summarizes its deliveries: it stays `processing` while any delivery
is processing, stays `pending` while any delivery is waiting, becomes `failed`
when a delivery is dead/failed and none are still active or waiting, and becomes
`delivered` when all its deliveries succeeded. If an event has no matching
active endpoints, it has no deliveries to advance its initial `pending` state.

The monitoring list endpoints accept `limit` (default 50, maximum 200) and
`offset`. Delivery lists also accept `status`, `event_id`, and `endpoint_id`;
event lists accept `status`. Both return the filtered `total` alongside the
requested page.

## HMAC signing

Webhook requests include `webhook-id`, `webhook-timestamp`, and
`webhook-signature`. The signature covers the timestamp and exact raw JSON
body:

```text
HMAC-SHA256(endpoint-secret, "<timestamp>.<raw-body>")
```

Event ingestion accepts `Idempotency-Key`. The key is unique per tenant and
repeated ingestion returns the original event without creating duplicate
deliveries.

## Testing

```powershell
npm run lint
npm run typecheck
npm test -- --runInBand
npm run build
```

The Jest suite uses Supertest and real PostgreSQL/Redis Testcontainers. Docker
must be running. GitHub Actions runs lint, typecheck, tests, and a Docker build.

## Trade-offs and what I'd do next

- A periodic sweeper re-enqueues overdue `pending` deliveries if queueing fails
  after the database commit. Queue job IDs are delivery IDs, so reconciliation
  does not create duplicate BullMQ jobs. If queueing times out, the API returns
  `503` with the committed event ID and the sweeper retries scheduling.
- Ingestion uses tenant-scoped JWTs instead of dedicated per-tenant API keys;
  I would add revocable API keys with scoped permissions.
- Dead-letter is a database state with attempt history but no replay operation;
  I would add an audited, tenant-scoped replay workflow.
- Delivery is at-least-once, so receivers should deduplicate using `webhook-id`.
- Retries and scheduling are intentionally simple rather than sharded or
  managed for per-tenant fairness.
- Endpoint deliveries validate resolved IPv4 and IPv6 addresses and reject
  loopback, private, and link-local targets unless local endpoints are explicitly
  enabled in development or test. Deliveries do not follow redirects.
