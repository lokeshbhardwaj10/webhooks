import { createHmac, timingSafeEqual } from 'node:crypto';

const MAX_TIMESTAMP_AGE_SECONDS = 300;

export function sign(
  secret: string,
  timestamp: number,
  rawBody: string,
): string {
  return createHmac('sha256', secret)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
}

export function verify(
  secret: string,
  timestamp: string,
  rawBody: string,
  signature: string,
  nowSeconds = Math.floor(Date.now() / 1000),
): boolean {
  if (!/^\d+$/.test(timestamp)) return false;
  const parsedTimestamp = Number(timestamp);
  if (
    !Number.isSafeInteger(parsedTimestamp) ||
    nowSeconds - parsedTimestamp > MAX_TIMESTAMP_AGE_SECONDS ||
    parsedTimestamp - nowSeconds > MAX_TIMESTAMP_AGE_SECONDS
  ) {
    return false;
  }

  const expected = Buffer.from(sign(secret, parsedTimestamp, rawBody), 'hex');
  if (!/^[\da-f]{64}$/i.test(signature)) return false;
  const received = Buffer.from(signature, 'hex');
  return (
    expected.length === received.length && timingSafeEqual(expected, received)
  );
}
