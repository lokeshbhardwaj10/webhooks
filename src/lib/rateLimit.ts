const TOKEN_BUCKET_SCRIPT = `
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local values = redis.call('HMGET', KEYS[1], 'tokens', 'updated_at')
local tokens = tonumber(values[1])
local updated_at = tonumber(values[2])
if tokens == nil then
  tokens = capacity
  updated_at = now_ms
end
local elapsed = math.max(0, now_ms - updated_at)
tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
local allowed = 0
if tokens >= 1 then
  allowed = 1
  tokens = tokens - 1
end
local retry_after = 0
if allowed == 0 then
  retry_after = math.ceil((1 - tokens) / refill_per_ms / 1000)
end
local reset_after = math.ceil((capacity - tokens) / refill_per_ms / 1000)
redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated_at', now_ms)
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / refill_per_ms))
return {allowed, math.floor(tokens), retry_after, reset_after}
`;

export interface RateLimitResult {
  allowed: boolean;
  limit: number;
  remaining: number;
  retryAfterSeconds: number;
  resetAtSeconds: number;
}

export interface RateLimitClient {
  eval(
    script: string,
    numberOfKeys: number,
    ...args: (string | number)[]
  ): Promise<unknown>;
}

export async function consumeTenantToken(
  client: RateLimitClient,
  tenantId: string,
  limitPerMinute: number,
  nowMs = Date.now(),
): Promise<RateLimitResult> {
  if (!Number.isInteger(limitPerMinute) || limitPerMinute < 1) {
    throw new RangeError('limitPerMinute must be a positive integer');
  }
  const refillPerMs = limitPerMinute / 60_000;
  const result = await client.eval(
    TOKEN_BUCKET_SCRIPT,
    1,
    `rate-limit:${tenantId}`,
    limitPerMinute,
    refillPerMs,
    nowMs,
  );
  if (!Array.isArray(result) || result.length !== 4) {
    throw new Error('Redis returned an invalid token-bucket response');
  }
  const [allowed, remaining, retryAfterSeconds, resetAfterSeconds] =
    result.map(Number);
  if (
    allowed === undefined ||
    remaining === undefined ||
    retryAfterSeconds === undefined ||
    resetAfterSeconds === undefined ||
    ![allowed, remaining, retryAfterSeconds, resetAfterSeconds].every(
      Number.isFinite,
    )
  ) {
    throw new Error('Redis returned non-numeric token-bucket values');
  }
  return {
    allowed: allowed === 1,
    limit: limitPerMinute,
    remaining,
    retryAfterSeconds,
    resetAtSeconds: Math.ceil(nowMs / 1000) + resetAfterSeconds,
  };
}
