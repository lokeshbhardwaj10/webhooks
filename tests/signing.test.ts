import { sign, verify } from '../src/lib/signing.js';

describe('webhook signatures', () => {
  const secret = 'test-secret';
  const timestamp = 1_700_000_000;
  const body = '{"id":"evt_1","payload":{"ok":true}}';

  it('verifies an authentic signature', () => {
    expect(
      verify(
        secret,
        String(timestamp),
        body,
        sign(secret, timestamp, body),
        timestamp,
      ),
    ).toBe(true);
  });

  it('rejects a tampered body', () => {
    expect(
      verify(
        secret,
        String(timestamp),
        '{"id":"evt_1","payload":{"ok":false}}',
        sign(secret, timestamp, body),
        timestamp,
      ),
    ).toBe(false);
  });

  it('rejects timestamps older than five minutes', () => {
    expect(
      verify(
        secret,
        String(timestamp),
        body,
        sign(secret, timestamp, body),
        timestamp + 301,
      ),
    ).toBe(false);
  });

  it('rejects signatures with a different length', () => {
    expect(verify(secret, String(timestamp), body, 'abcd', timestamp)).toBe(
      false,
    );
  });
});
