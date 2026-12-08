import { jest } from '@jest/globals';
import {
  startSweeper,
  sweepPendingDeliveries,
  type SweepDatabase,
  type SweepJob,
  type SweepQueue,
} from '../src/lib/sweeper.js';

describe('sweepPendingDeliveries', () => {
  it('re-enqueues missing jobs and removes stale completed jobs with deterministic ids', async () => {
    const database: SweepDatabase = {
      query: async () => ({
        rows: [
          { id: 'delivery-missing' },
          { id: 'delivery-active' },
          { id: 'delivery-stale' },
        ],
      }),
    };
    const states = new Map([
      ['delivery-active', 'active'],
      ['delivery-stale', 'completed'],
    ]);
    const removed: string[] = [];
    const added: string[] = [];
    const queue: SweepQueue = {
      getJob: async (id) => {
        const state = states.get(id);
        if (!state) return undefined;
        const job: SweepJob = {
          getState: async () => state,
          remove: async () => {
            removed.push(id);
          },
        };
        return job;
      },
      add: async (_name, data, options) => {
        expect(options.jobId).toBe(data.deliveryId);
        added.push(data.deliveryId);
      },
    };

    await expect(sweepPendingDeliveries(database, queue)).resolves.toBe(2);
    expect(removed).toEqual(['delivery-stale']);
    expect(added).toEqual(['delivery-missing', 'delivery-stale']);
  });

  it('runs periodically and stops when the returned stop function is called', async () => {
    jest.useFakeTimers();
    const database: SweepDatabase = {
      query: jest.fn(async () => ({ rows: [] })),
    };
    const queue: SweepQueue = {
      getJob: async () => undefined,
      add: async () => undefined,
    };
    const logger = { error: jest.fn() };
    const stop = startSweeper(database, queue, logger);

    try {
      await jest.advanceTimersByTimeAsync(30_000);
      expect(database.query).toHaveBeenCalledTimes(1);
      stop();
      await jest.advanceTimersByTimeAsync(30_000);
      expect(database.query).toHaveBeenCalledTimes(1);
      expect(logger.error).not.toHaveBeenCalled();
    } finally {
      stop();
      jest.useRealTimers();
    }
  });

  it('logs sweeper errors without leaving a rejected interval task', async () => {
    jest.useFakeTimers();
    const database: SweepDatabase = {
      query: jest.fn(async () => {
        throw new Error('database unavailable');
      }),
    };
    const queue: SweepQueue = {
      getJob: async () => undefined,
      add: async () => undefined,
    };
    const logger = { error: jest.fn() };
    const stop = startSweeper(database, queue, logger);

    try {
      await jest.advanceTimersByTimeAsync(30_000);
      expect(logger.error).toHaveBeenCalledWith(
        { err: expect.any(Error) },
        'Delivery sweeper failed',
      );
    } finally {
      stop();
      jest.useRealTimers();
    }
  });
});
