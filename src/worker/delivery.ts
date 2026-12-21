import { type Job } from 'bullmq';
import { z } from 'zod';
import { config } from '../config.js';
import { pool } from '../lib/db.js';
import { calculateBackoffMs } from '../lib/backoff.js';
import { sign } from '../lib/signing.js';
import {
  isDeliveryAddressAllowed,
  validateDeliveryHostname,
} from '../lib/ssrf.js';
import http from 'node:http';
import https from 'node:https';
import { lookup } from 'node:dns';

interface DeliveryResponse {
  status: number;
  getHeader(name: string): string | null;
}

async function postDelivery(
  url: string,
  headers: Record<string, string>,
  body: string,
): Promise<DeliveryResponse> {
  const endpoint = new URL(url);
  await validateDeliveryHostname(endpoint.hostname);
  const transport = endpoint.protocol === 'https:' ? https : http;

  return new Promise((resolve, reject) => {
    const request = transport.request(
      endpoint,
      {
        method: 'POST',
        headers,
        timeout: 8000,
        lookup: (hostname, _options, callback) => {
          lookup(hostname, { all: true, verbatim: true }, (error, addresses) => {
            if (error) {
              callback(error, '', 0);
              return;
            }
            const allowed = addresses.find((address) =>
              isDeliveryAddressAllowed(address.address),
            );
            if (!allowed) {
              callback(new Error('Endpoint resolved to blocked addresses'), '', 0);
              return;
            }
            callback(null, allowed.address, allowed.family);
          });
        },
      },
      (response) => {
        response.resume();
        resolve({
          status: response.statusCode ?? 0,
          getHeader: (name) => {
            const value = response.headers[name.toLowerCase()];
            return typeof value === 'string' ? value : null;
          },
        });
      },
    );
    request.once('timeout', () => request.destroy(new Error('Delivery request timed out')));
    request.once('error', reject);
    request.end(body);
  });
}

export interface DeliveryJobData {
  deliveryId: string;
  retryDelayMs?: number;
}

interface DeliveryRecord {
  id: string;
  status: 'pending' | 'processing' | 'delivered' | 'failed' | 'dead';
  attempt_count: number;
  endpoint_id: string;
  endpoint_url: string;
  endpoint_secret: string;
  endpoint_active: boolean;
  event_id: string;
  event_type: string;
  event_payload: unknown;
  event_created_at: Date;
}

type DeliveryOutcome = 'delivered' | 'permanent' | 'retryable';

interface DeliveryLogger {
  warn(object: Record<string, unknown>, message: string): void;
}

export function classifyStatusCode(statusCode: number): DeliveryOutcome {
  if (statusCode >= 200 && statusCode < 300) return 'delivered';
  if (statusCode === 408 || statusCode === 429 || statusCode >= 500) {
    return 'retryable';
  }
  return 'permanent';
}

async function setEventStatus(eventId: string): Promise<void> {
  await pool.query(
    `UPDATE events e
     SET status = CASE
       WHEN EXISTS (
         SELECT 1 FROM deliveries d
         WHERE d.event_id = e.id AND d.status = 'processing'
       ) THEN 'processing'
       WHEN EXISTS (
         SELECT 1 FROM deliveries d
         WHERE d.event_id = e.id AND d.status = 'pending'
       ) THEN 'pending'
       WHEN EXISTS (
         SELECT 1 FROM deliveries d
         WHERE d.event_id = e.id AND d.status IN ('failed', 'dead')
       ) THEN 'failed'
       WHEN EXISTS (
         SELECT 1 FROM deliveries d
         WHERE d.event_id = e.id
       ) AND NOT EXISTS (
         SELECT 1 FROM deliveries d
         WHERE d.event_id = e.id AND d.status <> 'delivered'
       ) THEN 'delivered'
       ELSE status
     END
     WHERE e.id = $1`,
    [eventId],
  );
}

async function markProcessing(record: DeliveryRecord): Promise<void> {
  await pool.query(
    `UPDATE deliveries SET status = 'processing', next_attempt_at = NULL
     WHERE id = $1 AND status IN ('pending', 'processing')`,
    [record.id],
  );
  await setEventStatus(record.event_id);
}

export async function markDeliveryExhausted(
  deliveryId: string,
  failure: string,
): Promise<void> {
  const result = await pool.query<{ event_id: string }>(
    `UPDATE deliveries
     SET status = 'dead', next_attempt_at = NULL, last_error = $2
     WHERE id = $1 AND status IN ('pending', 'processing')
     RETURNING event_id`,
    [deliveryId, failure.slice(0, 1000)],
  );
  if (result.rows[0]) await setEventStatus(result.rows[0].event_id);
}

function retryAfterMs(value: string | null, nowMs: number): number | undefined {
  if (!value) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds * 1000;
  const date = Date.parse(value);
  if (!Number.isFinite(date)) return undefined;
  return Math.max(0, date - nowMs);
}

function errorText(error: unknown): string {
  return error instanceof Error
    ? error.message.slice(0, 1000)
    : 'Unknown delivery error';
}

async function updateFailure(
  record: DeliveryRecord,
  attemptNumber: number,
  statusCode: number | null,
  latencyMs: number,
  failure: string,
  permanent: boolean,
  delayMs: number | null,
  logger: DeliveryLogger,
): Promise<void> {
  void logger;
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, status_code, latency_ms, error)
       VALUES ($1, $2, $3, $4)`,
      [record.id, statusCode, latencyMs, failure],
    );
    const status =
      permanent
        ? 'dead'
        : attemptNumber >= config.RETRY_ATTEMPTS
          ? 'dead'
          : 'pending';
    await client.query(
      `UPDATE deliveries SET status = $2, attempt_count = $3,
              next_attempt_at = CASE WHEN $2 = 'pending'
                THEN now() + ($4::double precision * interval '1 millisecond')
                ELSE NULL END,
              last_status_code = $5, last_error = $6
       WHERE id = $1`,
      [record.id, status, attemptNumber, delayMs, statusCode, failure],
    );
    await client.query('COMMIT');
    await setEventStatus(record.event_id);
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function markDelivered(
  record: DeliveryRecord,
  attemptNumber: number,
  statusCode: number,
  latencyMs: number,
): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, status_code, latency_ms)
       VALUES ($1, $2, $3)`,
      [record.id, statusCode, latencyMs],
    );
    await client.query(
      `UPDATE deliveries SET status = 'delivered', attempt_count = $2,
              next_attempt_at = NULL, last_status_code = $3, last_error = NULL
       WHERE id = $1`,
      [record.id, attemptNumber, statusCode],
    );
    await client.query('COMMIT');
    await setEventStatus(record.event_id);
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }

}

async function loadDelivery(
  deliveryId: string,
): Promise<DeliveryRecord | undefined> {
  const result = await pool.query<DeliveryRecord>(
    `SELECT d.id, d.status, d.attempt_count, ep.id AS endpoint_id,
            ep.url AS endpoint_url, ep.secret AS endpoint_secret,
            ep.active AS endpoint_active, e.id AS event_id, e.type AS event_type,
            e.payload AS event_payload, e.created_at AS event_created_at
     FROM deliveries d
     JOIN endpoints ep ON ep.id = d.endpoint_id
     JOIN events e ON e.id = d.event_id
     WHERE d.id = $1`,
    [deliveryId],
  );
  return result.rows[0];
}

export async function processDelivery(
  job: Job<DeliveryJobData>,
  logger: DeliveryLogger,
): Promise<void> {
  const record = await loadDelivery(job.data.deliveryId);
  if (!record || ['delivered', 'dead', 'failed'].includes(record.status)) return;
  if (record.status === 'pending' || record.status === 'processing') {
    await markProcessing(record);
  }
  if (!record.endpoint_active) {
    await pool.query(
      `UPDATE deliveries SET status = 'dead', last_error = 'Endpoint is inactive',
              next_attempt_at = NULL WHERE id = $1`,
      [record.id],
    );
    await setEventStatus(record.event_id);
    return;
  }

  const body = JSON.stringify({
    id: record.event_id,
    type: record.event_type,
    payload: record.event_payload,
    created_at: record.event_created_at,
  });
  const timestamp = Math.floor(Date.now() / 1000);
  const startedAt = Date.now();
  let response: DeliveryResponse | undefined;
  let networkError: unknown;
  try {
    const deliveredResponse = await postDelivery(
      record.endpoint_url,
      {
        'content-type': 'application/json',
        'webhook-id': record.id,
        'webhook-timestamp': String(timestamp),
        'webhook-signature': sign(record.endpoint_secret, timestamp, body),
      },
      body,
    );
    response = deliveredResponse;
  } catch (error) {
    networkError = error;
  }

  const latencyMs = Date.now() - startedAt;
  const attemptNumber = record.attempt_count + 1;
  if (!response) {
    const failure = errorText(networkError);
    const delayMs = calculateBackoffMs(attemptNumber);
    await updateFailure(
      record,
      attemptNumber,
      null,
      latencyMs,
      failure,
      false,
      delayMs,
      logger,
    );
    if (attemptNumber < config.RETRY_ATTEMPTS) {
      await job.updateData({ ...job.data, retryDelayMs: delayMs });
      throw new Error(failure);
    }
    return;
  }

  const outcome = classifyStatusCode(response.status);
  if (outcome === 'delivered') {
    await markDelivered(record, attemptNumber, response.status, latencyMs);
    return;
  }

  const failure = `Receiver returned HTTP ${response.status}`;
  const retryHeader = retryAfterMs(
    response.getHeader('retry-after'),
    Date.now(),
  );
  const backoffMs = calculateBackoffMs(attemptNumber);
  const delayMs =
    retryHeader === undefined ? backoffMs : Math.max(backoffMs, retryHeader);
  await updateFailure(
    record,
    attemptNumber,
    response.status,
    latencyMs,
    failure,
    outcome === 'permanent',
    delayMs,
    logger,
  );
  if (outcome === 'retryable' && attemptNumber < config.RETRY_ATTEMPTS) {
    await job.updateData({ ...job.data, retryDelayMs: delayMs });
    throw new Error(failure);
  }
}

export const deliveryJobDataSchema = z.object({
  deliveryId: z.string().uuid(),
  retryDelayMs: z.number().nonnegative().optional(),
});
