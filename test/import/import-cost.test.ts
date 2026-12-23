// What one import may cost everyone else: the limit on its copies, planning that gives the event loop
// back, one import a member at a time, and no pooled connection held while a second one is refused.
// Real app, real migrated Postgres, a spine that answers one figure per id. Never prod.
import { randomUUID } from 'node:crypto';
import { create } from '@bufbuild/protobuf';
import { PushOutcome, SyncOp, canonicalVersion } from '@figurecollecting/fc-api-contract';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { aliasOfSteps } from '../../src/import/alias.js';
import { decideRowsSteps, ph } from '../../src/import/placeholder.js';
import { headsWithValues } from '../../src/import/store.js';
import { planSteps } from '../../src/import/plan.js';
import { portionSteps } from '../../src/import/portion.js';
import { frameSteps } from '../../src/import/replay.js';
import { exportSteps } from '../../src/import/rows.js';
import { IMPORT_LIMITS } from '../../src/import/service.js';
import { each, type Steps } from '../../src/platform/slices.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import { FeedTransaction, applyEvents, type SyncPool } from '../../src/sync/store.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { TEST_ORIGIN, makeProof } from '../helpers/auth.js';
import { DISPLAY, IMPORT_PATH, ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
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
/** The app that decides every figure in a portion of its own, or as few as its copies allow. */
let single: SyncApp;
/** An app whose imports note every statement, as `small`'s do, and take all their figures as one portion. */
let watched: SyncApp;
/** Each statement of an import there: its text, the longest list it was given and the rows it answered. */
const statements: { text: string; longest: number; rows: number }[] = [];
/** While set, the connection of an import there is cut before it saves the row bases of its `cut`th portion. */
let cut: number | undefined;
/** While set, every spine answer waits for it. */
let hold: Promise<void> | undefined;
let asked = 0;
/** MFC ids the spine does not know. */
const unknown = new Set<string>();

/** `pool`, each statement on it or on a connection of it noted in `statements`. */
function watching(pool: SyncPool): SyncPool {
  const noted = (on: { query: SyncPool['query'] }): SyncPool['query'] =>
    (async (text: string, values: unknown[] = []) => {
      if (cut !== undefined && text.startsWith('INSERT INTO import_row_base') && (cut -= 1) === 0) await on.query('SELECT pg_terminate_backend(pg_backend_pid())');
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
  small = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, db: watching(db.app), lockTimeoutMs: 500, limits: { copies: 6, copiesOnRecord: 12, figures: 12, items: 2, portion: 3, tied: 100 } } });
  single = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, db: watching(db.app), limits: { ...IMPORT_LIMITS, portion: 1, tied: 30 } } });
  watched = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { ...deps, db: watching(db.app), limits: { ...IMPORT_LIMITS, portion: 100_000, tied: 100_000 } } });
}, 240_000);

afterAll(async () => {
  await watched?.close();
  await single?.close();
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
    expect(IMPORT_LIMITS).toEqual({ copies: 20_000, copiesOnRecord: 40_000, figures: 40_000, items: 20_000, portion: 8_000, tied: 30_000 });
  });

  it('the figures of a file and of the last import together: rows that stand because their Count cannot be read count too', async () => {
    const a = await SyncCaller.enrol(small);
    const unread = (n: number): string[] => Array.from({ length: n }, (_, i) => `${i + 1},Owned,x`);
    const file = (...rows: string[]): string => ['ID,Status,Count', ...rows].join('\n');
    ok(await a.importMfcExport({ csvText: list(1, 6), exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: file(...unread(6), ...Array.from({ length: 6 }, (_, i) => `${i + 7},Owned,0`)), exportDate: DATE }));
    // Twelve rows are left, the limit: a thirteenth figure is one too many, whether or not the twelve stand.
    const before = await held(a.userId);
    for (const csvText of [file(...unread(12), '13,Owned,0'), file('13,Owned,0')]) {
      const res = await a.importMfcExport({ csvText, exportDate: DATE });
      expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
      expect(res.ok ? '' : res.message).toBe(
        'This file and your last import name more than 12 figures together. That is the most one import can work on. Nothing was changed. Import a shorter list.',
      );
      expect(await held(a.userId)).toEqual(before);
    }
    ok(await a.importMfcExport({ csvText: list(1, 6), exportDate: DATE }));
    ok(await a.importMfcExport({ csvText: list(13, 6), exportDate: DATE }));
  });

  it('a member past the limit on figures already can still import what adds none', async () => {
    const a = await SyncCaller.enrol(small);
    ok(await a.via(h).importMfcExport({ csvText: list(1, 14, 0), exportDate: DATE }));
    expect(await a.importMfcExport({ csvText: list(15, 1), exportDate: DATE })).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(ok(await a.importMfcExport({ csvText: list(1, 2, 0), exportDate: DATE }))).toMatchObject({ unchanged: 2 });
    ok(await a.importMfcExport({ csvText: list(15, 1), exportDate: DATE }));
  });

  it('the figures that wait for an answer have a limit of their own, which copies do not use up; past it already, a file that adds none is imported', async () => {
    const scored = async (a: SyncCaller, ids: number[]): Promise<void> => {
      const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
      const events = ids.map((id, counter) => ({
        facetKey: `uf/${headFor(String(id))}/score`,
        version: canonicalVersion({ instant: new Date(), counter, deviceId: a.deviceId }),
        op: SyncOp.UPSERT,
        payload: JSON.stringify({ score: 3, ...DISPLAY }),
        basis,
      }));
      ok(await a.push({ clientId: randomUUID(), events }));
    };
    const file = (n: number): string => ['ID,Status,Count,Score', ...Array.from({ length: n }, (_, i) => `${i + 1},Owned,2,5/10`)].join('\n');
    const a = await SyncCaller.enrol(small);
    await scored(a, [1, 2, 3]);
    const res = await a.importMfcExport({ csvText: file(3), exportDate: DATE });
    expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(res.ok ? '' : res.message).toBe(
      'With this file more than 2 figures would wait for your answer, which is the most there can be. Nothing was changed. Answer those that wait, or import a shorter list.',
    );
    expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
    expect(ok(await a.importMfcExport({ csvText: file(2), exportDate: DATE }))).toMatchObject({ conflictsPending: 2 });
    ok(await a.via(h).importMfcExport({ csvText: file(3), exportDate: DATE }));
    expect(ok(await a.importMfcExport({ csvText: list(9, 6), exportDate: DATE }))).toMatchObject({ added: 6, conflictsPending: 3 });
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
    statements.length = 0;
    const res = await a.importMfcExport({ csvText: csv([[1, 1], [2, 1], [3, 1]]), exportDate: DATE });
    // Refused on the copies' ids alone, thirteen of them at most: none of their facets was read.
    expect(Math.max(...statements.map((s) => s.rows))).toBe(13);
    expect(statements.filter((s) => s.text.startsWith('SELECT facet_key, version, op, payload'))).toEqual([]);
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

  it('which heads the member holds anything under: any value, deleted ones too, an item, a change entry, a field base; not a head like it', async () => {
    const a = await SyncCaller.enrol(h);
    const other = await SyncCaller.enrol(h);
    const heads = ['1', '2', '3', '4', '5', '6', '7'].map((id) => ph('mfc', id));
    const [label, refs, item, change, base, none, theirs] = heads as [string, string, string, string, string, string, string];
    const put = async (who: SyncCaller, facetKey: string, op = 'upsert') =>
      db.admin.query(
        `WITH e AS (INSERT INTO feed_event (user_id, facet_key, version, op, payload, opens_txn) VALUES ($1, $2, $3, $4, $5, true) RETURNING seq)
         INSERT INTO facet_state (user_id, facet_key, version, op, payload, seq) SELECT $1, $2, $3, $4, $5, seq FROM e`,
        [who.userId, facetKey, canonicalVersion({ instant: new Date(), counter: 0, deviceId: who.deviceId }), op, op === 'delete' ? '' : '{}'],
      );
    await put(a, `uf/${label}/label`, 'delete');
    await put(a, `uf/${refs}/refs`);
    await put(a, `imp/mfc/figure/${item}`, 'delete');
    await put(a, `imp/mfc/change/${change}`);
    await db.admin.query("INSERT INTO import_field_base (user_id, head_id, field, value) VALUES ($1, $2, 'score', 'null')", [a.userId, base]);
    // The next key after every one of this head's, and another member's value.
    await put(a, `uf/${none}0/note`);
    await put(other, `uf/${theirs}/note`);
    expect([...(await headsWithValues(db.app, a.userId, heads))].sort()).toEqual([label, refs, item, change, base].sort());
  });

  describe('a score of the member\'s own, met by a file that states another', () => {
    const scored = async (a: SyncCaller, head: string, score: number): Promise<void> => {
      const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
      const version = canonicalVersion({ instant: new Date(), counter: 0, deviceId: a.deviceId });
      const res = ok(await a.push({ clientId: randomUUID(), events: [{ facetKey: `uf/${head}/score`, version, op: SyncOp.UPSERT, payload: JSON.stringify({ score, ...DISPLAY }), basis }] }));
      expect(res.results.map((r) => r.outcome)).toEqual([PushOutcome.APPLIED]);
    };
    const file = (...rows: string[]): { csvText: string; exportDate: string } => ({ csvText: ['ID,Status,Count,Score', ...rows].join('\n'), exportDate: DATE });
    const pending = (res: { review: { items: { headId: string; payload: string }[] }[] }) => res.review.flatMap((g) => g.items.map((i) => [i.headId, i.payload] as const));

    it('its conflict stays pending through a file that does not name the figure any more', async () => {
      const a = await SyncCaller.enrol(h);
      await scored(a, headFor('951'), 3);
      const first = ok(await a.importMfcExport(file('951,Owned,1,5/10')));
      expect(first).toMatchObject({ conflictsRaised: 1, conflictsPending: 1 });
      const next = ok(await a.importMfcExport(file('952,Owned,1,')));
      expect(next).toMatchObject({ added: 1, conflictsRaised: 0, conflictsPending: 1 });
      expect(pending(next)).toEqual(pending(first));
    });

    it('it is met under the placeholder too, once the spine knows the id, though nothing else is there', async () => {
      const a = await SyncCaller.enrol(h);
      unknown.add('953');
      ok(await a.importMfcExport(file('953,Owned,0,')));
      ok(await a.importMfcExport(file('954,Owned,1,')));
      await scored(a, ph('mfc', '953'), 9);
      unknown.delete('953');
      const res = ok(await a.importMfcExport(file('953,Owned,0,5/10')));
      expect(res).toMatchObject({ conflictsRaised: 1, conflictsPending: 1 });
      expect(JSON.parse(pending(res)[0]![1])).toMatchObject({ fields: { score: { app: 9, mfc: 5 } } });
    });
  });

  it('a copy the member put under a placeholder counts once the spine knows the id: the file adds none beside it', async () => {
    const a = await SyncCaller.enrol(h);
    ok(await a.importMfcExport({ csvText: csv([[956, 1]]), exportDate: DATE }));
    const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
    const occ = randomUUID();
    const event = (field: string, value: object, counter: number) => ({
      facetKey: `occ/${occ}/${field}`,
      version: canonicalVersion({ instant: new Date(), counter, deviceId: a.deviceId }),
      op: SyncOp.UPSERT,
      payload: JSON.stringify({ ...value, ...DISPLAY }),
      basis,
    });
    const pushed = ok(await a.push({ clientId: randomUUID(), events: [event('head', { head_id: ph('mfc', '957') }, 0), event('status', { status: 'owned' }, 1)] }));
    expect(pushed.results.map((r) => r.outcome)).toEqual([PushOutcome.APPLIED, PushOutcome.APPLIED]);
    expect(ok(await a.importMfcExport({ csvText: csv([[956, 1], [957, 1]]), exportDate: DATE }))).toMatchObject({ occurrencesAdded: 0 });
    expect(await held(a.userId)).toMatchObject({ copies: 2 });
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
    // applyEvents by itself, given more than an import gives it at once.
    statements.length = 0;
    const version = canonicalVersion({ instant: new Date(), counter: 0, deviceId: a.deviceId });
    const notes = Array.from({ length: 10_001 }, (_, i) => ({ facetKey: `uf/${headFor(String(700_000 + i))}/note`, version, op: 'delete' as const, payload: '' }));
    expect(await applyEvents(watching(db.app), a.userId, notes, new FeedTransaction())).toBe(10_001);
    expect(most('SELECT facet_key, version FROM facet_state')).toBe(10_000);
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

describe('figures decided a portion at a time', () => {
  /** Everything the imports of a member leave but instants and sequence numbers; then none of it is there. */
  const taken = async (userId: string) => {
    const { rows } = await db.admin.query<{ t: string; v: string }>(
      `SELECT 'facet' AS t, concat_ws(' ', facet_key, op, payload) AS v FROM facet_state WHERE user_id = $1
       UNION ALL SELECT 'event', concat_ws(' ', facet_key, op, payload, count(*)) FROM feed_event WHERE user_id = $1 GROUP BY facet_key, op, payload
       UNION ALL SELECT 'row base', concat_ws(' ', mfc_id, head_id, kind, count, fields, import_number) FROM import_row_base WHERE user_id = $1
       UNION ALL SELECT 'copy base', concat_ws(' ', occ_id, head_id, kind, import_removed) FROM import_copy_base WHERE user_id = $1
       UNION ALL SELECT 'field base', concat_ws(' ', head_id, field, value) FROM import_field_base WHERE user_id = $1
       UNION ALL SELECT 'item', concat_ws(' ', head_id, rev, raised_import, side, comps) FROM import_figure_item WHERE user_id = $1
       UNION ALL SELECT 'export row', concat_ws(' ', mfc_id, head_id, kind, count) FROM import_export_row WHERE user_id = $1
       UNION ALL SELECT 'frame', concat_ws(' ', import_number, head_id, settled, before) FROM import_frame WHERE user_id = $1`,
      [userId],
    );
    const { rows: tables } = await db.admin.query<{ name: string }>(
      "SELECT table_name AS name FROM information_schema.columns WHERE table_schema = 'public' AND column_name = 'user_id' AND table_name <> 'device'",
    );
    const wipe = await db.admin.connect();
    try {
      await wipe.query('BEGIN');
      await wipe.query('SET LOCAL session_replication_role = replica');
      for (const { name } of tables) await wipe.query(`DELETE FROM ${name} WHERE user_id = $1`, [userId]);
      await wipe.query('COMMIT');
    } finally {
      wipe.release();
    }
    return rows.map((r) => `${r.t} ${r.v}`).sort();
  };

  it('one figure at a time leaves what one portion for all leaves: copies moved between figures, values changed on both sides, rows dropped and back', async () => {
    // One member after the other: a copy's id, and so which copy a removal takes, follows the member's.
    const member = randomUUID();
    const run = async (app: SyncApp) => {
      const a = await SyncCaller.enrol(app, member);
      const said: unknown[] = [];
      const send = async (rows: string[]): Promise<void> => {
        const { review, applied, ...res } = ok(await a.importMfcExport({ csvText: ['ID,Status,Count,Score,Note', ...rows].join('\n'), exportDate: DATE }));
        const entries = (es: readonly { headId: string }[]) => es.map((e) => e.headId);
        said.push({ ...res, review: review.map((g) => entries(g.items)), applied: entries(applied) });
      };
      const push = async (events: (readonly [string, object | null])[]): Promise<void> => {
        const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
        const res = ok(
          await a.push({
            clientId: randomUUID(),
            events: events.map(([facetKey, value], counter) => ({
              facetKey,
              version: canonicalVersion({ instant: new Date(), counter, deviceId: a.deviceId }),
              op: value === null ? SyncOp.DELETE : SyncOp.UPSERT,
              payload: value === null ? '' : JSON.stringify({ ...value, ...DISPLAY }),
              basis,
            })),
          }),
        );
        expect(res.results.map((r) => r.outcome)).toEqual(events.map(() => PushOutcome.APPLIED));
      };
      const occ = async (origin: string, ordinal: number) => (await copies(a.userId)).find((c) => c.origin === origin && c.ordinal === ordinal)!.occ;
      const all = ['801,Owned,2,7/10,first', '802,Owned,1,,', '803,Ordered,3,5/10,', '804,Wished,0,,only a note', '805,Owned,1,,', '806,Wished,2,1/10,'];
      await send(all);
      // One copy goes from 801 to 803 and one from 802 to 801, one of 805 leaves both lists, 806 loses one.
      await push([
        [`occ/${await occ('801', 1)}/head`, { head_id: headFor('803') }],
        [`occ/${await occ('802', 1)}/head`, { head_id: headFor('801') }],
        [`occ/${await occ('805', 1)}/head`, { head_id: headFor('899') }],
        [`occ/${await occ('806', 2)}/status`, null],
        [`uf/${headFor('803')}/score`, { score: 9 }],
      ]);
      await send(['801,Owned,1,8/10,second', '802,Owned,2,,', '803,Owned,3,6/10,', '804,Wished,1,,', '805,Owned,2,,', '806,Wished,1,2/10,']);
      await send(['803,Owned,3,6/10,', '804,Wished,1,,']);
      await send([...all, '807,Owned,1,,new']);
      await send([]);
      await send(all);
      return { said, left: await taken(a.userId) };
    };
    const [whole, one] = [await run(h), await run(single)];
    expect(one.said).toEqual(whole.said);
    expect(one.left).toEqual(whole.left);
    // The lists above raise conflicts and settle them again.
    expect(whole.said.map((s) => (s as { conflictsPending: number }).conflictsPending)).toEqual(expect.arrayContaining([0, 3]));
  }, 120_000);

  it('a connection cut in a later portion leaves every table as it was, and the file is imported the next time', async () => {
    const a = await SyncCaller.enrol(single);
    ok(await a.importMfcExport({ csvText: list(841, 4, 2), exportDate: DATE }));
    const { rows: names } = await db.admin.query<{ name: string }>("SELECT table_name AS name FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY 1");
    const tables = async (): Promise<string[]> => {
      const out: string[] = [];
      for (const { name } of names) {
        const { rows } = await db.admin.query<{ d: string | null }>(`SELECT md5(string_agg(t::text, '|' ORDER BY t::text)) AS d FROM ${name} t`);
        out.push(`${name} ${rows[0]!.d}`);
      }
      return out;
    };
    const before = await tables();
    statements.length = 0;
    cut = 3;
    const res = await a.importMfcExport({ csvText: list(843, 5), exportDate: DATE });
    cut = undefined;
    expect(res).toMatchObject({ ok: false, code: 'unavailable', message: 'The server lost its database for a moment. Check your collection, then import the file again.' });
    expect(statements.filter((s) => s.text.startsWith('INSERT INTO import_row_base'))).toHaveLength(2);
    expect(await tables()).toEqual(before);
    expect(ok(await a.importMfcExport({ csvText: list(843, 5), exportDate: DATE }))).toMatchObject({ importNumber: 2 });
  }, 60_000);

  it('more tied together than a portion may hold is refused with nothing written, and a shorter list is imported', async () => {
    const a = await SyncCaller.enrol(single);
    // Three figures of five copies each weigh 33 the second time: a figure, what its row states, what is on record.
    const rows = [831, 832, 833];
    ok(await a.importMfcExport({ csvText: csv(rows.map((id) => [id, 5] as const)), exportDate: DATE }));
    const basis = ok(await a.delta({ cursor: '', limit: 1_000 })).nextCursor;
    const on = await copies(a.userId);
    const to = (from: number, head: number, counter: number) => ({
      facetKey: `occ/${on.find((c) => c.origin === String(from))!.occ}/head`,
      version: canonicalVersion({ instant: new Date(), counter, deviceId: a.deviceId }),
      op: SyncOp.UPSERT,
      payload: JSON.stringify({ head_id: headFor(String(head)), ...DISPLAY }),
      basis,
    });
    ok(await a.push({ clientId: randomUUID(), events: [to(831, 832, 0), to(832, 833, 1)] }));
    const before = await held(a.userId);
    const res = await a.importMfcExport({ csvText: csv(rows.map((id) => [id, 5] as const)), exportDate: DATE });
    expect(res).toMatchObject({ ok: false, code: 'failed_precondition' });
    expect(res.ok ? '' : res.message).toBe(
      'More than 30 figures and copies in this file and in your last import are tied together by copies that were moved from one figure to another. That is the most one import can work on. Nothing was changed. Import a shorter list.',
    );
    expect(await held(a.userId)).toEqual(before);
    ok(await a.importMfcExport({ csvText: csv([[831, 0]]), exportDate: DATE }));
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
    expect(first(each)).toBeGreaterThanOrEqual(facets); // each write's version
    // Again, now that the member holds 600 copies: what reads the state has something to read.
    const again = await run();
    expect(again(portionSteps)).toBeGreaterThanOrEqual(2 * rows + 2 * copies);
    expect(again(planSteps)).toBeGreaterThanOrEqual(facets + 2 * copies + 2 * rows);
    expect(again(frameSteps)).toBeGreaterThanOrEqual(facets + 3 * copies);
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
    /** Import two ids the spine does not know while their row in mfc_demand is held: until the second try, or through both. */
    const importing = async (ids: [number, number], tries: number) => {
      for (const id of ids) unknown.add(String(id));
      ok(await (await SyncCaller.enrol(small)).importMfcExport({ csvText: csv(ids.map((id) => [id, 1] as const)), exportDate: DATE }));
      await db.admin.query("UPDATE mfc_demand SET last_requested_on = last_requested_on - 1 WHERE mfc_id = ANY($1::text[])", [ids.map(String)]);
      const a = await SyncCaller.enrol(small);
      const holder = await db.admin.connect();
      try {
        await holder.query('BEGIN');
        await holder.query('SELECT 1 FROM mfc_demand WHERE mfc_id = $1 FOR UPDATE', [String(ids[0])]);
        statements.length = 0;
        const locks = (): number => statements.filter((s) => s.text.startsWith('SELECT pg_advisory_xact_lock')).length;
        const res = a.importMfcExport({ csvText: csv(ids.map((id) => [id, 1] as const)), exportDate: DATE });
        await vi.waitFor(() => expect(locks()).toBe(tries), WAIT);
        if (tries > 1) await holder.query('ROLLBACK');
        return { a, res: await res, tries: locks() };
      } finally {
        await holder.query('ROLLBACK');
        holder.release();
      }
    };

    it('the import tries once more by itself, and is imported', async () => {
      const { a, res, tries } = await importing([910_001, 910_002], 2);
      expect(ok(res)).toMatchObject({ added: 2 });
      expect(tries).toBe(2);
      expect(await held(a.userId)).toMatchObject({ imports: 1, copies: 2 });
    }, 60_000);

    it('still held the second time, it says that the server is busy, with nothing written', async () => {
      const { a, res, tries } = await importing([910_003, 910_004], 1);
      expect(res).toMatchObject({ ok: false, code: 'unavailable', message: 'The server is busy with other imports. Nothing was changed. Try again in a minute.' });
      expect(tries).toBe(2);
      expect(await held(a.userId)).toMatchObject({ imports: 0, copies: 0 });
    }, 60_000);
  });

  it('an app that gives up on an import that works: it is finished all the same, a second press meanwhile starts none, and the same file later changes nothing', async () => {
    const own = await startSyncApp(db.app, h.issuer, undefined, undefined, { import: { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), occIdKey: KEY } });
    const holder = await db.admin.connect();
    try {
      const a = await SyncCaller.enrol(own);
      const file = { csvText: list(1, 3), exportDate: DATE };
      const origin = await own.app.listen({ port: 0, host: '127.0.0.1' });
      await holder.query('BEGIN');
      await holder.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [0x73796e63, a.userId]);
      const gone = new AbortController();
      const pressed = fetch(`${origin}${IMPORT_PATH}`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'connect-protocol-version': '1',
          authorization: `DPoP ${a.token}`,
          dpop: await makeProof(a.key, { htm: 'POST', htu: `${TEST_ORIGIN}${IMPORT_PATH}`, accessToken: a.token, nonce: a.nonce! }),
        },
        body: JSON.stringify(file),
        signal: gone.signal,
      }).catch((err: unknown) => err);
      const waits = async (n: number) =>
        vi.waitFor(async () => {
          const { rows } = await db.admin.query("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND objid = (hashtext($1)::bigint & 4294967295)::oid", [a.userId]);
          expect(rows).toHaveLength(n);
        }, WAIT);
      await waits(1);
      gone.abort();
      expect(await pressed).toMatchObject({ name: 'AbortError' });
      expect(await a.importMfcExport(file)).toMatchObject({ ok: false, code: 'unavailable', message: 'an import of yours is still running: retry once it is done' });
      await waits(1);
      await holder.query('ROLLBACK');
      await vi.waitFor(async () => expect(await held(a.userId)).toMatchObject({ imports: 1, copies: 3 }), WAIT);
      // What the app shows at its next load: the member's feed has the import's marker and its copies.
      const feed = ok(await a.delta({ cursor: '', limit: 1_000 })).events.map((e) => e.facetKey);
      expect(feed.filter((k) => k.endsWith('/head'))).toHaveLength(3);
      expect(feed.at(-1)).toBe('imp/mfc/import');
      expect(ok(await a.importMfcExport(file))).toMatchObject({ added: 0, unchanged: 3 });
      expect(await held(a.userId)).toMatchObject({ imports: 2, copies: 3 });
    } finally {
      await holder.query('ROLLBACK');
      holder.release();
      await own.close();
    }
  }, 60_000);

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
