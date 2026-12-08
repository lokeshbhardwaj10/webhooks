import { classifyStatusCode } from '../src/worker/delivery.js';

describe('delivery status classification', () => {
  it.each([200, 201, 299])('treats %i as success', (statusCode) => {
    expect(classifyStatusCode(statusCode)).toBe('delivered');
  });

  it.each([408, 429, 500, 503])('retries %i', (statusCode) => {
    expect(classifyStatusCode(statusCode)).toBe('retryable');
  });

  it.each([301, 400, 404, 499])('does not retry %i', (statusCode) => {
    expect(classifyStatusCode(statusCode)).toBe('permanent');
  });
});
