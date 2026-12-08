import { calculateBackoffMs } from '../src/lib/backoff.js';

describe('calculateBackoffMs', () => {
  it('stays within jittered exponential bounds and grows monotonically', () => {
    const lowJitter: number[] = [];
    const highJitter: number[] = [];
    for (let attempt = 1; attempt <= 8; attempt += 1) {
      lowJitter.push(
        calculateBackoffMs(attempt, () => 0, 10_000, 6 * 60 * 60 * 1000),
      );
      highJitter.push(
        calculateBackoffMs(attempt, () => 1, 10_000, 6 * 60 * 60 * 1000),
      );
    }

    expect(lowJitter[0]).toBe(5_000);
    expect(highJitter[0]).toBe(10_000);
    for (let index = 1; index < lowJitter.length; index += 1) {
      expect(lowJitter[index]).toBeGreaterThanOrEqual(
        lowJitter[index - 1] ?? 0,
      );
      expect(highJitter[index]).toBeGreaterThanOrEqual(
        highJitter[index - 1] ?? 0,
      );
    }
    expect(calculateBackoffMs(30, () => 1, 10_000, 6 * 60 * 60 * 1000)).toBe(
      6 * 60 * 60 * 1000,
    );
  });

  it('rejects invalid attempt numbers', () => {
    expect(() => calculateBackoffMs(0)).toThrow(RangeError);
  });
});
