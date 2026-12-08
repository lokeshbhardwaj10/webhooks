import { config } from '../config.js';

export function calculateBackoffMs(
  attempt: number,
  random: () => number = Math.random,
  baseMs: number = config.RETRY_BASE_MS,
  maxMs: number = config.RETRY_MAX_MS,
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new RangeError('attempt must be a positive integer');
  }
  if (
    !Number.isFinite(baseMs) ||
    baseMs < 1 ||
    !Number.isFinite(maxMs) ||
    maxMs < 1
  ) {
    throw new RangeError('backoff bounds must be positive finite numbers');
  }
  const jitter = 0.5 + Math.min(1, Math.max(0, random())) * 0.5;
  return Math.floor(Math.min(maxMs, baseMs * 2 ** (attempt - 1)) * jitter);
}
