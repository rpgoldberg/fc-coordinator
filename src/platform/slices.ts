// Long synchronous work that gives the event loop back. The work is a generator that yields where it
// may pause (after a figure, a record, a batch); `finish` runs it in one go and `inSlices` runs it a
// few milliseconds at a time, so both give the same result by construction.

/** Work that yields wherever it may pause, and returns its result. */
export type Steps<T> = Generator<undefined, T, undefined>;

/**
 * How long a slice runs before every other request gets a turn. Work between two yields is a small
 * part of this, and a machine four times slower still keeps a turn far under 100 ms.
 */
export const SLICE_MS = 10;

/** The work in one go. */
export function finish<T>(steps: Steps<T>): T {
  for (;;) {
    const { done, value } = steps.next();
    if (done === true) return value;
  }
}

/** One turn of the event loop: whatever waits (a health check, another member's request) runs first. */
const turn =(): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/** The work in slices of about `ms`, a turn of the event loop between two and one before the first. */
export async function inSlices<T>(steps: Steps<T>, ms: number = SLICE_MS): Promise<T> {
  for (;;) {
    await turn();
    const until = performance.now() + ms;
    do {
      const { done, value } = steps.next();
      if (done === true) return value;
    } while (performance.now() < until);
  }
}

/** `items.map(f)`, pausing after each item. */
export function* each<T, U>(items: readonly T[], f: (item: T) => U): Steps<U[]> {
  const out: U[] = [];
  for (const x of items) {
    yield;
    out.push(f(x));
  }
  return out;
}

/** `items` in batches, in order: each closes once its items weigh `size` together (one each unless `weigh` says). */
export function* batches<T>(items: readonly T[], size: number, weigh: (item: T) => number = () => 1): Generator<T[], void, undefined> {
  let batch: T[] = [];
  let weight = 0;
  for (const x of items) {
    batch.push(x);
    weight += weigh(x);
    if (weight < size) continue;
    yield batch;
    batch = [];
    weight = 0;
  }
  if (batch.length > 0) yield batch;
}
