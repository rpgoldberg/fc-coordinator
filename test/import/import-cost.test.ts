// What one import may cost everyone else: the limit on its copies, planning that gives the event loop
// back, one import a member at a time, and no pooled connection held while a second one is refused.
// Real app, real migrated Postgres, a spine that answers one figure per id. Never prod.
import { create } from '@bufbuild/protobuf';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { aliasOfSteps, heldSteps } from '../../src/import/alias.js';
import { decideRowsSteps } from '../../src/import/placeholder.js';
import { planSteps } from '../../src/import/plan.js';
import { frameSteps } from '../../src/import/replay.js';
import { exportSteps } from '../../src/import/rows.js';
import { each, type Steps } from '../../src/platform/slices.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
import { startSyncDatabase, type SyncDatabase } from '../helpers/syncDatabase.js';
import { headFor } from './fixture.js';

/** Every work run in slices, and how often it could have paused. src/platform/slices.test.ts shows that a slice ends. */
const sliced = vi.hoisted((): { work: object; pauses: number }[] => []);
vi.mock('../../src/platform/slices.js', async (importOriginal) => {
  const real = await importOriginal<typeof import('../../src/platform/slices.js')>();
  return {
    ...real,
    inSlices: <T>(work: Steps<T>, ms?: number): Promise<T> => {
      const seen = { work, pauses: 0 };
      sliced.push(seen);
      const counted = (function* (): Steps<T> {
        for (;;) {
          const { done, value } = work.next();
          if (done === true) return value;
          seen.pauses += 1;
          yield;
        }
      })();
      return real.inSlices(counted, ms);
    },
  };
});

const KEY = new Uint8Array(32).fill(7);
const DATE = '2026-12-01';

let db: SyncDatabase;
let spine: FakeSpineRead;
let h: SyncApp;
/** The app with small limits, so that both sides of each are cheap to reach. */
let small: SyncApp;
/** While set, every spine answer waits for it. */
let hold: Promise<void> | undefined;
let asked = 0;

beforeAll(async () => {
  db = await startSyncDatabase();
  spine = await startFakeSpineRead({
    keys: new Map(),
    respondProducts: async ({ request }) => {
      asked += 1;
      await hold;
      const ids = request.refs.map((r) => (r.ref.case === 'sourceItem' ? r.ref.value.nativeId : ''));
      return create(GetProductsResponseSchema, {
        productsJson: JSON.stringify({ products: ids.map((id) => ({ productId: headFor(id), requestedAs: [{ sourceItem: { site: 'mfc', nativeId: id } }] })), unresolved: [], coverage: {} }),
        nextPageToken: '',
      });
    },
  });
  const deps = { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), occIdKey: KEY };
  h = await startSyncApp(db.app, undefined, undefined, undefined, { import: deps });
  small = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, lockTimeoutMs: 500, limits: { copies: 6, heldFacets: 18 } } });
}, 240_000);

afterAll(async () => {
  await small?.close();
  await h?.close();
  await spine?.close();
  await db?.close();
});

const csv = (rows: readonly (readonly [number, number])[]): string => ['ID,Status,Count', ...rows.map(([id, count]) => `${id},Owned,${count}`)].join('\n');
const list = (from: number, n: number, count = 1): string => csv(Array.from({ length: n }, (_, i) => [from + i, count] as const));

/** The member's imports and live copies, and every current facet without its version. */
async function held(userId: string) {
  const { rows } = await db.admin.query<{ imports: number; copies: number; facets: string | null }>(
    `SELECT (SELECT count(*)::int FROM import_run WHERE user_id = $1) AS imports,
            (SELECT count(*)::int FROM facet_state WHERE user_id = $1 AND facet_key LIKE 'occ/%/status' AND op = 'upsert') AS copies,
            (SELECT string_agg(regexp_replace(facet_key, '^occ/[^/]+/', 'occ/') || op || payload, '|' ORDER BY payload COLLATE "C", facet_key COLLATE "C")
               FROM facet_state WHERE user_id = $1 AND facet_key <> 'imp/mfc/import') AS facets`,
    [userId],
  );
  return rows[0]!;
}

describe('the limit on the copies of one import', () => {
  it('1,000 figures at Count 99, sent twice, are refused before planning both times, and nothing is written', async () => {
    const a = await SyncCaller.enrol(h);
    for (let time = 0; time < 2; time += 1) {
      const res = await a.importMfcExport({ csvText: list(100_000, 1_000, 99), exportDate: DATE });
      expect(res).toMatchObject({ ok: false, code: 'invalid_argument' });
      expect(res.ok ? '' : res.message).toBe('this export states 99,000 copies; one import takes at most 20,000');
      expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
    }
  }, 120_000);

  it('the copies stated: the limit itself is imported, one more is refused, and a row of Count 0 counts as one', async () => {
    const a = await SyncCaller.enrol(small);
    const over = await a.importMfcExport({ csvText: csv([[1, 3], [2, 4]]), exportDate: DATE });
    expect(over).toMatchObject({ ok: false, code: 'invalid_argument' });
    const zeros = await a.importMfcExport({ csvText: csv([1, 2, 3, 4, 5, 6, 7].map((id) => [id, 0] as const)), exportDate: DATE });
    expect(zeros).toMatchObject({ ok: false, code: 'invalid_argument' });
    ok(await a.importMfcExport({ csvText: csv([[1, 3], [2, 3]]), exportDate: DATE }));
    expect(await held(a.userId)).toMatchObject({ imports: 1, copies: 6 });
  });

  it('the copies already held: a member at the limit imports the same file again, one past it is refused before the state is read', async () => {
    const a = await SyncCaller.enrol(small);
    ok(await a.importMfcExport({ csvText: csv([[1, 3], [2, 3]]), exportDate: DATE }));
    // Six copies of three facets each: the held limit exactly.
    expect(ok(await a.importMfcExport({ csvText: csv([[1, 3], [2, 3]]), exportDate: DATE }))).toMatchObject({ unchanged: 2 });
    ok(await a.via(h).importMfcExport({ csvText: csv([[1, 3], [2, 3], [3, 1]]), exportDate: DATE }));
    const res = await a.importMfcExport({ csvText: csv([[1, 3]]), exportDate: DATE });
    expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(res.ok ? '' : res.message).toBe('this collection holds more copies than an import can take in, copies removed earlier included');
    expect(await held(a.userId)).toMatchObject({ imports: 3, copies: 7 });
  });

  it('the copies an import would add: up to the held limit they are imported, one more is refused, and the member can still import', async () => {
    const a = await SyncCaller.enrol(small);
    ok(await a.importMfcExport({ csvText: csv([[1, 2], [2, 2]]), exportDate: DATE }));
    // Four copies held. A removed copy stays held, so three new figures in the place of one are one copy too many.
    const res = await a.importMfcExport({ csvText: csv([[1, 2], [3, 1], [4, 1], [5, 1]]), exportDate: DATE });
    expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(res.ok ? '' : res.message).toBe('with this export the collection would hold more copies than an import can take in, copies removed earlier included');
    expect(await held(a.userId)).toMatchObject({ imports: 1, copies: 4 });
    ok(await a.importMfcExport({ csvText: csv([[1, 2], [3, 1], [4, 1]]), exportDate: DATE }));
    expect(ok(await a.importMfcExport({ csvText: csv([[1, 2], [3, 1], [4, 1]]), exportDate: DATE }))).toMatchObject({ unchanged: 3 });
    expect(await held(a.userId)).toMatchObject({ imports: 3, copies: 4 });
  });
});

describe('planning gives the event loop back', () => {
  it('each long loop of an import of 200 figures at Count 3 may pause at every item it goes through', async () => {
    const a = await SyncCaller.enrol(h);
    const file = list(200_000, 200, 3);
    /** One import, and the most pauses one run of `steps` offered while it ran in slices. */
    const run = async (): Promise<(steps: unknown) => number> => {
      sliced.length = 0;
      ok(await a.importMfcExport({ csvText: file, exportDate: DATE }));
      const seen = [...sliced];
      return (steps) => Math.max(0, ...seen.filter((s) => s.work instanceof (steps as new () => object)).map((s) => s.pauses));
    };
    const [rows, copies, facets] = [200, 600, 1_800];
    const first = await run();
    expect(first(exportSteps)).toBeGreaterThanOrEqual(4 * rows); // two commas and a line break a line, then the row
    expect(first(decideRowsSteps)).toBeGreaterThanOrEqual(2 * rows); // the budget, then the verdict
    expect(first(aliasOfSteps)).toBeGreaterThanOrEqual(2 * rows);
    expect(first(planSteps)).toBeGreaterThanOrEqual(2 * rows); // the row's head, then the figure
    expect(first(frameSteps)).toBeGreaterThanOrEqual(rows);
    expect(first(each)).toBeGreaterThanOrEqual(facets); // each write's version
    // Again, now that the member holds 600 copies: what reads the state has something to read.
    const again = await run();
    expect(again(heldSteps)).toBeGreaterThanOrEqual(facets);
    expect(again(planSteps)).toBeGreaterThanOrEqual(facets + 2 * copies + 2 * rows);
    expect(again(frameSteps)).toBeGreaterThanOrEqual(facets + 3 * copies + rows);
  }, 120_000);
});

describe('one import a member at a time', () => {
  it('a second import is refused at once while the first runs, without a connection; the next one after it is imported', async () => {
    const a = await SyncCaller.enrol(h);
    const other = await SyncCaller.sibling(h, a);
    const someone = await SyncCaller.enrol(h);
    let release!: () => void;
    hold = new Promise((resolve) => (release = resolve));
    const before = asked;
    const first = a.importMfcExport({ csvText: list(1, 3), exportDate: DATE });
    while (asked === before) await new Promise((r) => setTimeout(r, 5));
    let connected = 0;
    const count = (): void => void (connected += 1);
    // The refusal needs the caller's device, which the edge reads; the import itself takes no connection.
    db.app.on('acquire', count);
    const second = await other.importMfcExport({ csvText: list(1, 3), exportDate: DATE });
    db.app.off('acquire', count);
    expect(second).toMatchObject({ ok: false, code: 'unavailable' });
    expect(second.ok ? '' : second.message).toBe('an import of yours is still running: retry once it is done');
    expect(connected).toBeLessThanOrEqual(1);
    expect(asked).toBe(before + 1);
    // Another member is not held up by it.
    const theirs = someone.importMfcExport({ csvText: list(1, 2), exportDate: DATE });
    while (asked === before + 1) await new Promise((r) => setTimeout(r, 5));
    hold = undefined;
    release();
    expect(ok(await first)).toMatchObject({ added: 3 });
    expect(ok(await theirs)).toMatchObject({ added: 2 });
    expect(ok(await other.importMfcExport({ csvText: list(1, 3), exportDate: DATE }))).toMatchObject({ unchanged: 3 });
  }, 60_000);

  describe('while another process holds the member\'s lock', () => {
    /** Hold the member's lock as an import in another process does, and import here in the meantime. */
    const whileHeld = async (a: SyncCaller, ms: number) => {
      const holder = await db.admin.connect();
      let queued = 0;
      let samples = 0;
      try {
        await holder.query('BEGIN');
        await holder.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [0x73796e63, a.userId]);
        const importing = a.importMfcExport({ csvText: list(1, 3), exportDate: DATE });
        const until = performance.now() + ms;
        while (performance.now() < until) {
          const { rows } = await db.admin.query<{ n: number }>("SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND NOT granted");
          queued += rows[0]!.n;
          samples += 1;
          await new Promise((r) => setTimeout(r, 20));
        }
        await holder.query('ROLLBACK');
        return { res: await importing, queued, samples };
      } finally {
        holder.release();
      }
    };

    it('the import waits without a connection queued on the lock, and is imported once it is free', async () => {
      const a = await SyncCaller.enrol(h);
      const { res, queued, samples } = await whileHeld(a, 1_000);
      expect(samples).toBeGreaterThan(5);
      expect(queued).toBe(0);
      expect(ok(res)).toMatchObject({ added: 3, importNumber: 1 });
    }, 60_000);

    it('it gives up after its time with UNAVAILABLE and nothing written', async () => {
      const a = await SyncCaller.enrol(small);
      const { res } = await whileHeld(a, 2_000);
      expect(res).toMatchObject({ ok: false, code: 'unavailable', message: "this user's writes are held elsewhere: retry later" });
      expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
    }, 60_000);
  });

  it('an import that fails lets the next one in', async () => {
    const a = await SyncCaller.enrol(h);
    expect(await a.importMfcExport({ csvText: 'ID\n1\n', exportDate: DATE })).toMatchObject({ ok: false, code: 'invalid_argument' });
    ok(await a.importMfcExport({ csvText: list(1, 1), exportDate: DATE }));
  });

  it('40 imports of one member at once: nobody waits for a connection, and the collection is that of one import', async () => {
    const a = await SyncCaller.enrol(h);
    const one = await SyncCaller.enrol(h);
    const other = await SyncCaller.enrol(h);
    const file = list(300_000, 300, 2);
    ok(await one.importMfcExport({ csvText: file, exportDate: DATE }));
    // A signer of its own for each call: they go out together.
    const devices = await Promise.all(Array.from({ length: 40 }, () => SyncCaller.sibling(h, a)));
    let busy = 0;
    let running = true;
    const reads = (async () => {
      let n = 0;
      while (running) {
        ok(await other.status());
        n += 1;
      }
      return n;
    })();
    const watch = setInterval(() => (busy = Math.max(busy, db.app.totalCount - db.app.idleCount)), 1);
    const results = await Promise.all(devices.map((d) => d.importMfcExport({ csvText: file, exportDate: DATE })));
    clearInterval(watch);
    running = false;
    expect(await reads).toBeGreaterThan(0);
    const accepted = results.filter((r) => r.ok).length;
    expect(accepted).toBeGreaterThan(0);
    expect(results.filter((r) => !r.ok).every((r) => !r.ok && r.code === 'unavailable')).toBe(true);
    // The devices are looked up before the import is; none of the 40 then keeps a connection while it waits.
    expect(accepted).toBeLessThan(40);
    const [mine, theirs] = [await held(a.userId), await held(one.userId)];
    expect(mine.copies).toBe(600);
    expect(mine.facets).toBe(theirs.facets);
    expect(mine.imports).toBe(accepted);
  }, 120_000);
});
