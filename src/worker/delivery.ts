import { type Job } from 'bullmq';
import { z } from 'zod';
import { config } from '../config.js';
import { pool } from '../lib/db.js';
import { calculateBackoffMs } from '../lib/backoff.js';
import { sign } from '../lib/signing.js';

export interface DeliveryJobData {
  deliveryId: string;
  retryDelayMs?: number;
}

interface DeliveryRecord {
  id: string;
  status: 'pending' | 'delivered' | 'dead';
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
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, status_code, latency_ms, error)
       VALUES ($1, $2, $3, $4)`,
      [record.id, statusCode, latencyMs, failure],
    );
    const status =
      permanent || attemptNumber >= config.RETRY_ATTEMPTS ? 'dead' : 'pending';
    await client.query(
      `UPDATE deliveries SET status = $2, attempt_count = $3,
              next_attempt_at = CASE WHEN $2 = 'pending'
                THEN now() + ($4::double precision * interval '1 millisecond')
                ELSE NULL END,
              last_status_code = $5, last_error = $6
       WHERE id = $1`,
      [record.id, status, attemptNumber, delayMs, statusCode, failure],
    );
    const endpoint = await client.query<{
      consecutive_failures: number;
      active: boolean;
    }>(
      `UPDATE endpoints
       SET consecutive_failures = consecutive_failures + 1,
           active = CASE WHEN consecutive_failures + 1 >= 10 THEN false ELSE active END
       WHERE id = $1
       RETURNING consecutive_failures, active`,
      [record.endpoint_id],
    );
    await client.query('COMMIT');

    const endpointState = endpoint.rows[0];
    if (endpointState && endpointState.consecutive_failures >= 10) {
      logger.warn(
        {
          endpointId: record.endpoint_id,
          consecutiveFailures: endpointState.consecutive_failures,
        },
        'Endpoint circuit breaker deactivated endpoint',
      );
    }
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
    await client.query(
      'UPDATE endpoints SET consecutive_failures = 0 WHERE id = $1',
      [record.endpoint_id],
    );
    await client.query('COMMIT');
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
  if (!record || record.status !== 'pending') return;
  if (!record.endpoint_active) {
    await pool.query(
      `UPDATE deliveries SET status = 'dead', last_error = 'Endpoint is inactive',
              next_attempt_at = NULL WHERE id = $1 AND status = 'pending'`,
      [record.id],
    );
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
  let response: Response | undefined;
  let networkError: unknown;
  try {
    response = await fetch(record.endpoint_url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'webhook-id': record.id,
        'webhook-timestamp': String(timestamp),
        'webhook-signature': sign(record.endpoint_secret, timestamp, body),
      },
      body,
      signal: AbortSignal.timeout(8000),
    });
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
    response.headers.get('retry-after'),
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
