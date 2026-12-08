import {
  consumeTenantToken,
  type RateLimitClient,
} from '../src/lib/rateLimit.js';

describe('consumeTenantToken', () => {
  it('maps the atomic Redis token-bucket response to rate-limit metadata', async () => {
    const client: RateLimitClient = {
      eval: async () => [1, 4, 0, 60],
    };
    const now = 1_700_000_000_000;

    await expect(
      consumeTenantToken(client, 'tenant-1', 5, now),
    ).resolves.toEqual({
      allowed: true,
      limit: 5,
      remaining: 4,
      retryAfterSeconds: 0,
      resetAtSeconds: Math.ceil(now / 1000) + 60,
    });
  });

  it('reports the wait when the bucket is empty', async () => {
    const client: RateLimitClient = {
      eval: async () => [0, 0, 12, 60],
    };

    const result = await consumeTenantToken(client, 'tenant-1', 1);
    expect(result.allowed).toBe(false);
    expect(result.retryAfterSeconds).toBe(12);
  });

  it('rejects invalid limits and malformed Redis results', async () => {
    const client: RateLimitClient = { eval: async () => [1] };
    await expect(consumeTenantToken(client, 'tenant-1', 0)).rejects.toThrow(
      RangeError,
    );
    await expect(consumeTenantToken(client, 'tenant-1', 1)).rejects.toThrow(
      'invalid token-bucket response',
    );
  });
});
