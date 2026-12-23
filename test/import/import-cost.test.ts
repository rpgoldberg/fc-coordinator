// What one import may cost everyone else: the limit on its copies, planning that gives the event loop
// back, one import a member at a time, and no pooled connection held while a second one is refused.
// Real app, real migrated Postgres, a spine that answers one figure per id. Never prod.
import { randomUUID } from 'node:crypto';
import { create } from '@bufbuild/protobuf';
import { PushOutcome, SyncOp, canonicalVersion } from '@figurecollecting/fc-api-contract';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { aliasOfSteps, heldSteps } from '../../src/import/alias.js';
import { decideRowsSteps } from '../../src/import/placeholder.js';
import { planSteps } from '../../src/import/plan.js';
import { frameSteps } from '../../src/import/replay.js';
import { exportSteps } from '../../src/import/rows.js';
import { IMPORT_LIMITS } from '../../src/import/service.js';
import { each, type Steps } from '../../src/platform/slices.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import type { SyncPool } from '../../src/sync/store.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { DISPLAY, ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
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
/** For what an import does next: well past it on a slow machine. */
const WAIT = { timeout: 15_000, interval: 5 };

let db: SyncDatabase;
let spine: FakeSpineRead;
let h: SyncApp;
/** The app with small limits, so that both sides of each are cheap to reach. */
let small: SyncApp;
/** The app whose imports note every statement. */
let watched: SyncApp;
/** Each statement of an import there: its text, the longest list it was given and the rows it answered. */
const statements: { text: string; longest: number; rows: number }[] = [];
/** While set, every spine answer waits for it. */
let hold: Promise<void> | undefined;
let asked = 0;
/** MFC ids the spine does not know. */
const unknown = new Set<string>();

/** `pool`, each statement on it or on a connection of it noted in `statements`. */
function watching(pool: SyncPool): SyncPool {
  const noted = (on: { query: SyncPool['query'] }): SyncPool['query'] =>
    (async (text: string, values: unknown[] = []) => {
      const res = await on.query(text, values);
      statements.push({ text, longest: Math.max(0, ...values.map((v) => (Array.isArray(v) ? v.length : 0))), rows: res.rows.length });
      return res;
    }) as SyncPool['query'];
  return {
    query: noted(pool),
    connect: async () => {
      const client = await pool.connect();
      return { query: noted(client), release: (err?: Error) => client.release(err) } as Awaited<ReturnType<SyncPool['connect']>>;
    },
  };
}

beforeAll(async () => {
  db = await startSyncDatabase();
  // As createCoordinatorPool does: a connection cut while it is in use is an error of its statement alone.
  db.app.on('connect', (client) => client.on('error', () => {}));
  spine = await startFakeSpineRead({
    keys: new Map(),
    respondProducts: async ({ request }) => {
      asked += 1;
      await hold;
      const ids = request.refs.map((r) => (r.ref.case === 'sourceItem' ? r.ref.value.nativeId : ''));
      return create(GetProductsResponseSchema, {
        productsJson: JSON.stringify({
          products: ids.filter((id) => !unknown.has(id)).map((id) => ({ productId: headFor(id), requestedAs: [{ sourceItem: { site: 'mfc', nativeId: id } }] })),
          unresolved: ids.filter((id) => unknown.has(id)).map((nativeId) => ({ sourceItem: { site: 'mfc', nativeId } })),
          coverage: {},
        }),
        nextPageToken: '',
      });
    },
  });
  const deps = { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), occIdKey: KEY };
  h = await startSyncApp(db.app, undefined, undefined, undefined, { import: deps });
  small = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, lockTimeoutMs: 500, limits: { copies: 6, copiesOnRecord: 12 } } });
  watched = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, db: watching(db.app) } });
}, 240_000);

afterAll(async () => {
  await watched?.close();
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

/** Every copy on record, removed ones with a null status. */
async function copies(userId: string) {
  const { rows } = await db.admin.query<{ occ: string; head: string | null; status: string | null; origin: string; ordinal: number }>(
    `SELECT split_part(facet_key, '/', 2) AS occ,
            max(CASE WHEN facet_key LIKE '%/head' AND op = 'upsert' THEN payload::jsonb ->> 'head_id' END) AS head,
            max(CASE WHEN facet_key LIKE '%/status' AND op = 'upsert' THEN payload::jsonb ->> 'status' END) AS status,
            max(CASE WHEN facet_key LIKE '%/origin' THEN payload::jsonb ->> 'native_id' END) AS origin,
            max(CASE WHEN facet_key LIKE '%/origin' THEN (payload::jsonb ->> 'ordinal')::int END) AS ordinal
       FROM facet_state WHERE user_id = $1 AND facet_key LIKE 'occ/%' GROUP BY 1`,
    [userId],
  );
  return rows;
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

  it('the limits in use', () => {
    expect(IMPORT_LIMITS).toEqual({ copies: 20_000, copiesOnRecord: 40_000 });
  });

  it('a full list that shrinks to one row and comes back has every copy again, however often', async () => {
    const a = await SyncCaller.enrol(small);
    const full = csv([[1, 3], [2, 3]]);
    ok(await a.importMfcExport({ csvText: full, exportDate: DATE }));
    const before = await held(a.userId);
    for (let time = 0; time < 3; time += 1) {
      expect(ok(await a.importMfcExport({ csvText: csv([[1, 3]]), exportDate: DATE }))).toMatchObject({ occurrencesRemoved: 3 });
      expect(ok(await a.importMfcExport({ csvText: full, exportDate: DATE }))).toMatchObject({ occurrencesAdded: 3 });
      expect(await held(a.userId)).toMatchObject({ copies: 6 });
    }
    expect((await copies(a.userId)).length).toBe(6);
    expect(before.copies).toBe(6);
  });

  it('full lists that replace each other are all imported, however much the member holds beside them', async () => {
    const a = await SyncCaller.enrol(small);
    for (const from of [1, 11, 21, 31, 1, 21]) {
      ok(await a.importMfcExport({ csvText: list(from, 6), exportDate: DATE }));
      expect(await held(a.userId)).toMatchObject({ copies: 6 });
    }
    expect((await copies(a.userId)).length).toBe(24);
  });

  it('the copies on record of the figures it decides on: past the limit it is refused with nothing written, and a shorter list is imported', async () => {
    const a = await SyncCaller.enrol(small);
    for (const id of [1, 2, 3]) ok(await a.importMfcExport({ csvText: csv([[id, 6]]), exportDate: DATE }));
    // Six copies on record of each: two of the figures are the limit, three are past it.
    const before = await held(a.userId);
    const res = await a.importMfcExport({ csvText: csv([[1, 1], [2, 1], [3, 1]]), exportDate: DATE });
    expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(res.ok ? '' : res.message).toBe(
      'The figures in this file and in your last import have more than 12 copies on record, removed ones included. That is the most one import can work on. Nothing was changed. Import a shorter list.',
    );
    expect(await held(a.userId)).toEqual(before);
    expect(ok(await a.importMfcExport({ csvText: csv([[1, 1], [3, 1]]), exportDate: DATE }))).toMatchObject({ importNumber: 4 });
  });

  it('the copies an import adds count too, so the import after it is never refused for them', async () => {
    const a = await SyncCaller.enrol(small);
    ok(await a.importMfcExport({ csvText: csv([[1, 6]]), exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: csv([[2, 6]]), exportDate: DATE }));
    // Twelve on record are read; the new one is one too many.
    expect(await a.importMfcExport({ csvText: csv([[1, 1], [3, 1]]), exportDate: DATE })).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(await held(a.userId)).toMatchObject({ imports: 2, copies: 6 });
    ok(await a.importMfcExport({ csvText: csv([[1, 1]]), exportDate: DATE }));
  });
});

describe('what an import reads', () => {
  it('its own figures and those of the last import, not what the member holds beside them', async () => {
    const a = await SyncCaller.enrol(watched);
    const values = (from: number): string => ['ID,Status,Count,Score', ...Array.from({ length: 30 }, (_, i) => `${from + i},Owned,${i % 2},${1 + (i % 9)}/10`)].join('\n');
    const read = async (from: number): Promise<number> => {
      statements.length = 0;
      ok(await a.importMfcExport({ csvText: values(from), exportDate: DATE }));
      return statements.reduce((n, s) => n + s.rows, 0);
    };
    await read(1_000);
    const second = await read(2_000);
    for (const from of [3_000, 4_000, 5_000, 6_000]) expect(await read(from)).toBe(second);
    // The first list again: its removed copies and old values are read with it, the other lists' are not.
    expect(await read(1_000)).toBeLessThan(2 * second);
  });

  it('no statement names or carries more than its batch', async () => {
    const a = await SyncCaller.enrol(watched);
    const file = ['ID,Status,Count,Score', ...Array.from({ length: 5_500 }, (_, i) => `${600_000 + i},Owned,1,5/10`)].join('\n');
    statements.length = 0;
    ok(await a.importMfcExport({ csvText: file, exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: file, exportDate: DATE }));
    const most = (start: string): number => Math.max(...statements.filter((s) => s.text.startsWith(start)).map((s) => s.longest));
    expect(most('SELECT facet_key, version, op, payload FROM facet_state WHERE user_id = $1 AND facet_key = ANY')).toBe(10_000);
    expect(most('SELECT facet_key, version FROM facet_state')).toBe(10_000);
    for (const table of ['import_row_base', 'import_copy_base', 'import_field_base', 'import_export_row']) expect(most(`INSERT INTO ${table}`)).toBe(5_000);
    // A frame weighs three rows, and one more for its copy the second time.
    expect(most('INSERT INTO import_frame')).toBe(1_667);
  }, 120_000);

  it('a copy the member moved to a figure outside both lists: its row comes back as a copy of its own', async () => {
    const a = await SyncCaller.enrol(h);
    ok(await a.importMfcExport({ csvText: csv([[71, 1], [72, 1]]), exportDate: DATE }));
    const [moved] = (await copies(a.userId)).filter((c) => c.origin === '71');
    const elsewhere = headFor('79');
    const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
    const version = canonicalVersion({ instant: new Date(), counter: 0, deviceId: a.deviceId });
    const pushed = ok(
      await a.push({ clientId: randomUUID(), events: [{ facetKey: `occ/${moved!.occ}/head`, version, op: SyncOp.UPSERT, payload: JSON.stringify({ head_id: elsewhere, ...DISPLAY }), basis }] }),
    );
    expect(pushed.results.map((r) => r.outcome)).toEqual([PushOutcome.APPLIED]);
    ok(await a.importMfcExport({ csvText: csv([[72, 1]]), exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: csv([[72, 1]]), exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: csv([[71, 1], [72, 1]]), exportDate: DATE }));
    const now = (await copies(a.userId)).filter((c) => c.origin === '71');
    expect(now.map((c) => c.ordinal).sort()).toEqual([1, 2]);
    expect(now.find((c) => c.ordinal === 1)).toEqual({ ...moved, head: elsewhere });
    expect(now.find((c) => c.ordinal === 2)).toMatchObject({ head: headFor('71'), status: 'owned' });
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
    // Another member's waits for its turn, and is not refused.
    const theirs = someone.importMfcExport({ csvText: list(1, 2), exportDate: DATE });
    hold = undefined;
    release();
    expect(ok(await first)).toMatchObject({ added: 3 });
    expect(ok(await theirs)).toMatchObject({ added: 2 });
    expect(ok(await other.importMfcExport({ csvText: list(1, 3), exportDate: DATE }))).toMatchObject({ unchanged: 3 });
  }, 60_000);

  describe('while another process holds the member\'s lock', () => {
    const LOCK = 'SELECT pg_advisory_xact_lock($1, hashtext($2))';
    /** Until `n` transactions wait for the member's lock; their process ids. */
    const waiting = (userId: string, n: number): Promise<number[]> =>
      vi.waitFor(async () => {
        const { rows } = await db.admin.query<{ pid: number }>(
          "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND classid = $1 AND objid = (hashtext($2)::bigint & 4294967295)::oid",
          [0x73796e63, userId],
        );
        expect(rows).toHaveLength(n);
        return rows.map((r) => r.pid);
      }, WAIT);
    /** Import while another connection holds the member's lock; `then` runs once the import waits for it. */
    const whileHeld = async <T>(a: SyncCaller, then: (free: () => Promise<unknown>) => Promise<T>) => {
      const holder = await db.admin.connect();
      try {
        await holder.query('BEGIN');
        await holder.query(LOCK, [0x73796e63, a.userId]);
        const importing = a.importMfcExport({ csvText: list(1, 3), exportDate: DATE });
        const pids = await waiting(a.userId, 1);
        expect(pids).toHaveLength(1);
        const during = await then(() => holder.query('ROLLBACK'));
        return { res: await importing, during };
      } finally {
        await holder.query('ROLLBACK');
        holder.release();
      }
    };

    it('the import waits in line for it: a writer that comes later has the lock only after the import is done', async () => {
      const a = await SyncCaller.enrol(h);
      const { res, during } = await whileHeld(a, async (free) => {
        const later = await db.admin.connect();
        try {
          await later.query('BEGIN');
          const got = later.query(LOCK, [0x73796e63, a.userId]);
          await waiting(a.userId, 2);
          await free();
          await got;
          return (await held(a.userId)).imports;
        } finally {
          await later.query('ROLLBACK');
          later.release();
        }
      });
      expect(during).toBe(1);
      expect(ok(res)).toMatchObject({ added: 3, importNumber: 1 });
    }, 60_000);

    it('it gives up after its time with UNAVAILABLE and nothing written', async () => {
      const a = await SyncCaller.enrol(small);
      const { res } = await whileHeld(a, () => new Promise((r) => setTimeout(r, 1_000)));
      expect(res).toMatchObject({ ok: false, code: 'unavailable', message: "this user's writes are held elsewhere: retry later" });
      expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
    }, 60_000);

    it('its connection cut meanwhile: UNAVAILABLE, nothing written, and the next import works', async () => {
      const a = await SyncCaller.enrol(h);
      const { res } = await whileHeld(a, async () => {
        const [pid] = await waiting(a.userId, 1);
        await db.admin.query('SELECT pg_terminate_backend($1)', [pid]);
      });
      expect(res).toMatchObject({ ok: false, code: 'unavailable', message: 'The server lost its database for a moment. Check your collection, then import the file again.' });
      expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
      expect(ok(await a.importMfcExport({ csvText: list(1, 3), exportDate: DATE }))).toMatchObject({ added: 3 });
    }, 60_000);
  });

  describe('while a row that members share is held', () => {
    /** Import two ids the spine does not know while their row in mfc_demand is held; `free` lets it go after `tries` waits ran out. */
    const importing = async (ids: [number, number], tries: number) => {
      for (const id of ids) unknown.add(String(id));
      ok(await (await SyncCaller.enrol(small)).importMfcExport({ csvText: csv(ids.map((id) => [id, 1] as const)), exportDate: DATE }));
      await db.admin.query("UPDATE mfc_demand SET last_requested_on = last_requested_on - 1 WHERE mfc_id = ANY($1::text[])", [ids.map(String)]);
      const a = await SyncCaller.enrol(small);
      const holder = await db.admin.connect();
      try {
        await holder.query('BEGIN');
        await holder.query('SELECT 1 FROM mfc_demand WHERE mfc_id = $1 FOR UPDATE', [String(ids[0])]);
        const before = asked;
        const res = a.importMfcExport({ csvText: csv(ids.map((id) => [id, 1] as const)), exportDate: DATE });
        // Each try asks the spine anew.
        await vi.waitFor(() => expect(asked).toBeGreaterThanOrEqual(before + tries), WAIT);
        if (tries > 1) await holder.query('ROLLBACK');
        return { a, res: await res, asked: asked - before };
      } finally {
        await holder.query('ROLLBACK');
        holder.release();
      }
    };

    it('the import tries once more by itself, and is imported', async () => {
      const { a, res, asked: tries } = await importing([910_001, 910_002], 2);
      expect(ok(res)).toMatchObject({ added: 2 });
      expect(tries).toBe(2);
      expect(await held(a.userId)).toMatchObject({ imports: 1, copies: 2 });
    }, 60_000);

    it('still held the second time, it says that the server is busy, with nothing written', async () => {
      const { a, res, asked: tries } = await importing([910_003, 910_004], 1);
      expect(res).toMatchObject({ ok: false, code: 'unavailable', message: 'The server is busy with other imports. Nothing was changed. Try again in a minute.' });
      expect(tries).toBe(2);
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
