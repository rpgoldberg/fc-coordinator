import { afterEach, describe, expect, it, vi } from 'vitest';
import { SLICE_MS, batches, each, finish, inSlices, type Steps } from './slices.js';

afterEach(() => {
  vi.restoreAllMocks();
});

/** `n` steps that each take `ms` on a clock the test drives. */
function* work(n: number, ms: number, clock: { now: number }): Steps<string> {
  for (let i = 0; i < n; i += 1) {
    clock.now += ms;
    yield;
  }
  return 'done';
}

describe('slices', () => {
  it('finish runs the work in one go and returns its result', () => {
    expect(finish(work(5, 1, { now: 0 }))).toBe('done');
  });

  it('inSlices returns the same result, and gives the loop back after each slice', async () => {
    const clock = { now: 0 };
    vi.spyOn(performance, 'now').mockImplementation(() => clock.now);
    // What the work's clock showed at each turn of the event loop.
    const turns: number[] = [];
    let running = true;
    const watch = (): void => {
      turns.push(clock.now);
      if (running) setImmediate(watch);
    };
    setImmediate(watch);
    expect(await inSlices(work(100, 1, clock), 10)).toBe('done');
    running = false;
    // 100 ms of work, never more than 10 ms of it between two turns.
    const gaps = turns.slice(1).map((t, i) => t - turns[i]!);
    expect(Math.max(...gaps)).toBe(10);
    expect(gaps.filter((g) => g > 0)).toHaveLength(10);
  });

  it('a slice is 10 ms unless the caller says otherwise', async () => {
    const clock = { now: 0 };
    vi.spyOn(performance, 'now').mockImplementation(() => clock.now);
    const slices = vi.spyOn(globalThis, 'setImmediate');
    await inSlices(work(100, 1, clock));
    // One turn before each slice: ten of work, and the one that finds it done.
    expect(slices.mock.calls.length).toBe(11);
    expect(SLICE_MS).toBe(10);
  });

  it('a fault in the work reaches the caller', async () => {
    // eslint-disable-next-line require-yield
    const broken = function* (): Steps<never> {
      throw new Error('broken');
    };
    await expect(inSlices(broken())).rejects.toThrow('broken');
  });

  it('batches cuts a list in order, and gives none for an empty one', () => {
    expect([...batches([1, 2, 3, 4, 5], 2)]).toEqual([[1, 2], [3, 4], [5]]);
    expect([...batches([1, 2, 3, 4], 2)]).toEqual([[1, 2], [3, 4]]);
    expect([...batches([], 2)]).toEqual([]);
  });

  it('batches closes a batch once its items weigh enough together, however heavy one is', () => {
    expect([...batches([1, 1, 9, 2, 2], 3, (n) => n)]).toEqual([[1, 1, 9], [2, 2]]);
  });

  it('each maps a list in order', async () => {
    expect(await inSlices(each([1, 2, 3], (n) => n * 2))).toEqual([2, 4, 6]);
  });
});
