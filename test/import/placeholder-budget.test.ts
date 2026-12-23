// IMPORT-FILL unit 2A, F14: a hostile export cannot turn 2 MiB of junk ids into unbounded writes. The
// placeholder budget (src/import/placeholder.ts PLACEHOLDER_BUDGET) holds an import to 20,000 new
// placeholders and 20,000 placeholder copies (U3-2: one import reaches the 20,000 member cap), spent
// Owned rows first; the rest stay unresolved. U3-2 B4 and B6: a 20,000-row first import in one go, and
// a sibling device's Push applied while an import runs. Run this file under a 2 GB memory
// cap. Real migrated Postgres, a fake SpineRead that knows no id. Never prod.
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { performance } from 'node:perf_hooks';
import { create } from '@bufbuild/protobuf';
import { PushOutcome, SyncOp, canonicalVersion } from '@figurecollecting/fc-api-contract';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import type pg from 'pg';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { CLOSE, CLOSE_DUE_CAP, CLOSE_RECENT_CAP, DUE, RECENT } from '../../src/import/demand-close.js';
import { PICK, dispatchDemand } from '../../src/import/demand-dispatch.js';
import { EXTRA_CANDIDATES, FULL, PENDING, sweepDemand } from '../../src/import/demand-topup.js';
import { PH_HIGH, PH_LOW } from '../../src/import/placeholder.js';
import { MAX_CSV_BYTES } from '../../src/import/service.js';
import { PLACEHOLDER_BUDGET, ph, unph } from '../../src/import/placeholder.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { DISPLAY, ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
import { startSyncDatabase, type SyncDatabase } from '../helpers/syncDatabase.js';

const require = createRequire(import.meta.url);
const KEY = new Uint8Array(
  Buffer.from(
    (JSON.parse(readFileSync(require.resolve('@figurecollecting/fc-api-contract/golden/key-vectors.json'), 'utf8')) as { mfcImportOccTestKey: { hex: string } })
      .mfcImportOccTestKey.hex,
    'hex',
  ),
);

let db: SyncDatabase;
let spine: FakeSpineRead;
let h: SyncApp;
/** Ids the fake spine resolves (to a head made from the id); none until a test adds them. */
const known = new Set<string>();
let asked = 0;

beforeAll(async () => {
  db = await startSyncDatabase();
  spine = await startFakeSpineRead({
    keys: new Map(),
    respondProducts: ({ request }) => {
      const ids = request.refs.map((r) => (r.ref.case === 'sourceItem' ? r.ref.value.nativeId : ''));
      asked += ids.length;
      return create(GetProductsResponseSchema, {
        productsJson: JSON.stringify({
          products: ids
            .filter((id) => known.has(id))
            .map((id) => ({ productId: `00000000-0000-4000-8000-${id.padStart(12, '0')}`, requestedAs: [{ sourceItem: { site: 'mfc', nativeId: id } }] })),
          unresolved: ids.filter((id) => !known.has(id)).map((nativeId) => ({ sourceItem: { site: 'mfc', nativeId } })),
          coverage: {},
        }),
        nextPageToken: '',
      });
    },
  });
  h = await startSyncApp(db.app, undefined, undefined, undefined, { import: { db: timed(db.app), spineRead: new SpineReadClient(spine.baseUrl), occIdKey: KEY } });
}, 240_000);

/** How long each import transaction held its user's lock: from pg_advisory_xact_lock (no import here waits for it) to COMMIT. */
const lockHeld: number[] = [];
/** How many statements each import transaction sent while it held the lock, COMMIT included. */
const lockStatements: number[] = [];
/** When the import's lock was taken last (performance.now()), 0 while none is held. */
let lockTakenAt = 0;
/** While set, an import that has its lock goes on only once this settles. */
let pause: Promise<void> | undefined;

/** The import's pool, with every connection timing its user's lock. */
function timed(pool: pg.Pool): pg.Pool {
  const bind = <T extends object>(target: T, prop: PropertyKey): unknown => {
    const value = Reflect.get(target, prop) as unknown;
    return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
  };
  return new Proxy(pool, {
    get(target, prop) {
      if (prop !== 'connect') return bind(target, prop);
      return async () => {
        const client = await target.connect();
        return new Proxy(client, {
          get(c, p) {
            if (p !== 'query') return bind(c, p);
            return async (text: string, values?: unknown[]) => {
              const res = await c.query(text, values);
              if (lockTakenAt > 0) lockStatements[lockStatements.length - 1]! += 1;
              if (text.startsWith('SELECT pg_advisory_xact_lock')) {
                lockTakenAt = performance.now();
                lockStatements.push(0);
                await pause;
              }
              if ((text === 'COMMIT' || text === 'ROLLBACK') && lockTakenAt > 0) {
                lockHeld.push(performance.now() - lockTakenAt);
                lockTakenAt = 0;
              }
              return res;
            };
          },
        });
      };
    },
  });
}

afterAll(async () => {
  await h?.close();
  await spine?.close();
  await db?.close();
});

/** As many "id,Owned[,count]" rows as fit in 2 MiB, ids counting up from `from`. */
function hostile(from: number, count?: number): { csv: string; rows: number } {
  const lines = [count === undefined ? 'ID,Status' : 'ID,Status,Count'];
  let bytes = lines[0]!.length;
  for (let id = from; ; id += 1) {
    const l = count === undefined ? `${id},Owned` : `${id},Owned,${count}`;
    if (bytes + 2 + l.length > MAX_CSV_BYTES) break;
    lines.push(l);
    bytes += 2 + l.length;
  }
  return { csv: lines.join('\r\n'), rows: lines.length - 1 };
}

async function held(userId: string): Promise<{ placeholders: number; copies: number }> {
  const { rows } = await db.admin.query<{ mfc_id: string; head_id: string }>('SELECT mfc_id, head_id::text FROM import_row_base WHERE user_id = $1', [userId]);
  const copies = await db.admin.query<{ n: string }>(
    "SELECT count(*) AS n FROM facet_state WHERE user_id = $1 AND facet_key LIKE 'occ/%/status' AND op = 'upsert'",
    [userId],
  );
  return { placeholders: rows.filter((r) => unph(r.head_id) === r.mfc_id).length, copies: Number(copies.rows[0]!.n) };
}

// First in this file, so no other member is due while it sweeps. 8,000 rows: too many for
// demand-order.test.ts (the coverage gate's child run).
describe('U3-1 CHAL1 B1: the top-up keeps 1df1785\'s bound at a quota below 2,000, for any mix of classes', () => {
  it('8,000 row bases in 32 blocks of 250, quota 1,000: all 6,000 unknown ids queued within ceil(C / Q) * ceil(n / C) = 8 days', async () => {
    // A worst case found by a model of the sweep (CHAL1 round 1). Per block: its class (0 Owned,
    // 1 Ordered, 2 Wished) and whether the spine knows it. Sorting a whole day's candidates by class,
    // or cutting the found ids by class past the starting window, lets later windows' Owned and
    // Ordered ids pass this window's Wished ids again and again: 9 days.
    const KIND = '01211101221021101110110120111212';
    const UNKNOWN = '11110110011111111111111101011000';
    const kinds = ['owned', 'ordered', 'wished'];
    const list = Array.from({ length: 8_000 }, (_, p) => ({ id: String(70_000_000 + p), block: Math.floor(p / 250) }));
    for (const x of list) if (UNKNOWN[x.block] === '0') known.add(x.id);
    const targets = list.filter((x) => UNKNOWN[x.block] === '1').map((x) => x.id);
    expect(targets).toHaveLength(6_000);
    const userId = randomUUID();
    await db.admin.query('INSERT INTO app_user (id) VALUES ($1)', [userId]);
    await db.admin.query(
      `INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number)
       SELECT $1, t.id, t.head, t.kind, 1, '{}'::jsonb, 1 FROM unnest($2::text[], $3::uuid[], $4::text[]) AS t(id, head, kind)`,
      [userId, list.map((x) => x.id), list.map((x) => ph('mfc', x.id)), list.map((x) => kinds[Number(KIND[x.block])]!)],
    );
    const deps = { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: { info: () => {}, warn: () => {}, error: () => {} }, lockTimeoutMs: 5_000, quota: 1_000 };
    // 2027-04-04 is day 20,912 since 1970-01-01, a multiple of the 4 windows: the scan starts at window 0.
    let took = 0;
    for (let d = 0; d < 8 && took === 0; d += 1) {
      const day = new Date(Date.parse('2027-04-04T00:00:00Z') + d * 86_400_000).toISOString().slice(0, 10);
      await sweepDemand({ ...deps, day: () => day });
      const { rows } = await db.admin.query<{ n: number }>('SELECT count(*)::integer AS n FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [targets]);
      if (rows[0]!.n === targets.length) took = d + 1;
    }
    await db.admin.query('DELETE FROM import_row_base WHERE user_id = $1', [userId]);
    expect(took, 'days until all 6,000 were queued (0 = not within 8)').toBe(7);
  }, 300_000);
});

// U3-1 CHAL2 S-A: pins the direction of the top-up's starting-window key at a quota below the lookup
// cap (mutant M5, spill-over first, passed every other test). Second in this file, after the case
// above removed its row bases, so no other member is due while it sweeps. 12,000 rows: too many for
// the coverage gate's child run.
describe('U3-1 CHAL2 S-A: the starting window goes before the spill-over at Q < C', () => {
  it('12,000 row bases in 48 blocks of 250, quota 500: all unknown queued within ceil(C / Q) * ceil(n / C) = 24 days', async () => {
    // A fixture found by CHAL2's model: day 22 at the head, day 28 > 24 under M5.
    const KIND = 'owrrrrwrroroorwworoowrrwrrworwrworworwrrrwwwrwwo';
    const UNKNOWN = '111100101011111101011000000111111111110111111011';
    const kinds: Record<string, string> = { o: 'owned', r: 'ordered', w: 'wished' };
    const list = Array.from({ length: 12_000 }, (_, p) => ({ id: String(80_000_000 + p), block: Math.floor(p / 250) }));
    for (const x of list) if (UNKNOWN[x.block] === '0') known.add(x.id);
    const targets = list.filter((x) => UNKNOWN[x.block] === '1').map((x) => x.id);
    expect(targets).toHaveLength(8_500);
    const userId = randomUUID();
    await db.admin.query('INSERT INTO app_user (id) VALUES ($1)', [userId]);
    await db.admin.query(
      `INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number)
       SELECT $1, t.id, t.head, t.kind, 1, '{}'::jsonb, 1 FROM unnest($2::text[], $3::uuid[], $4::text[]) AS t(id, head, kind)`,
      [userId, list.map((x) => x.id), list.map((x) => ph('mfc', x.id)), list.map((x) => kinds[KIND[x.block]!]!)],
    );
    const deps = { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: { info: () => {}, warn: () => {}, error: () => {} }, lockTimeoutMs: 5_000, quota: 500 };
    // 2027-04-08 is day 20,916 since 1970-01-01, a multiple of the 6 windows: the scan starts at window 0.
    let took = 0;
    for (let d = 0; d < 30 && took === 0; d += 1) {
      const day = new Date(Date.parse('2027-04-08T00:00:00Z') + d * 86_400_000).toISOString().slice(0, 10);
      await sweepDemand({ ...deps, day: () => day });
      const { rows } = await db.admin.query<{ n: number }>('SELECT count(*)::integer AS n FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [targets]);
      if (rows[0]!.n === targets.length) took = d + 1;
    }
    await db.admin.query('DELETE FROM import_row_base WHERE user_id = $1', [userId]);
    process.stdout.write(`CHAL2 M5 fixture: ${targets.length} unknown, all queued on day ${took} (bound 24; model: head 22, M5 28)\n`);
    expect(took, 'days until all 8,500 were queued (0 = not within 30)').toBeGreaterThan(0);
    expect(took).toBeLessThanOrEqual(24);
  }, 300_000);
});

describe('F14: the placeholder budget (U3-2 B5: 20,000 new, 20,000 copies, 20,000 a member)', () => {
  it('a 2 MiB all-unknown export: 20,000 placeholders in line order, the rest unresolved, well inside the 120 s request timeout', async () => {
    const a = await SyncCaller.enrol(h);
    const file = hostile(10_000_000);
    expect(file.rows).toBeGreaterThan(130_000);
    const t0 = Date.now();
    const res = ok(await a.importMfcExport({ csvText: file.csv, exportDate: '2026-12-01' }));
    const ms = Date.now() - t0;
    expect(res.added).toBe(PLACEHOLDER_BUDGET.newPerImport);
    expect(res.unresolved).toHaveLength(file.rows - 20_000);
    expect(res.unresolved[0]).toMatchObject({ mfcId: String(10_020_000), reason: 'no_product', line: 20_002 });
    expect(await held(a.userId)).toEqual({ placeholders: 20_000, copies: 20_000 });
    expect(ms).toBeLessThan(90_000);
  }, 300_000);

  it('a list past the member cap stops at exactly 20,000 placeholders in one import, and the next import adds none', async () => {
    // 25,000 ids: the first 20,000 are held at once; the next export, 5,000 ids longer, adds none and
    // leaves its 10,000 ids past the cap unresolved.
    const a = await SyncCaller.enrol(h);
    const all = Array.from({ length: 30_000 }, (_, k) => String(60_000_000 + k));
    const first = ok(await a.importMfcExport({ csvText: ['ID,Status', ...all.slice(0, 25_000).map((id) => `${id},Owned`)].join('\n'), exportDate: '2026-12-01' }));
    expect(first.added).toBe(20_000);
    expect(first.unresolved.map((u) => u.mfcId)).toEqual(all.slice(20_000, 25_000));
    const second = ok(await a.importMfcExport({ csvText: ['ID,Status', ...all.map((id) => `${id},Owned`)].join('\n'), exportDate: '2026-12-02' }));
    expect(second.added).toBe(0);
    expect(second.unresolved.map((u) => u.mfcId)).toEqual(all.slice(20_000));
    expect(await held(a.userId)).toEqual({ placeholders: PLACEHOLDER_BUDGET.perMember, copies: PLACEHOLDER_BUDGET.perMember });

    // IMPORT-FILL U2, at the member cap: the spine learns half the member's 20,000 placeholders and the
    // next export lists only 100 of them. The import also asks the spine about the 19,900 the export
    // dropped (./alias.ts), 200 a call, and removes their copies, well inside the 120 s request timeout.
    for (let k = 0; k < 20_000; k += 2) known.add(all[k]!);
    const before = asked;
    const t0 = Date.now();
    const sixth = ok(await a.importMfcExport({ csvText: ['ID,Status', ...all.slice(0, 100).map((id) => `${id},Owned`)].join('\n'), exportDate: '2026-12-06' }));
    const ms = Date.now() - t0;
    console.log(`U2 CAP IMPORT: 20,000 placeholders, 100 listed, 19,900 dropped: ${ms} ms, ${asked - before} ids asked`);
    expect(asked - before).toBe(20_000);
    expect(sixth).toMatchObject({ resolved: 50, unchanged: 100, removed: 19_900, occurrencesRemoved: 19_900 });
    // 35 s on a PC, 61 s on a CI runner that shares its cores with the coverage gate's child run.
    expect(ms).toBeLessThan(100_000);
  }, 600_000);

  it('a 2 MiB Count-99 export stops at 20,000 placeholder copies', async () => {
    const b = await SyncCaller.enrol(h);
    const file = hostile(50_000_000, 99);
    const res = ok(await b.importMfcExport({ csvText: file.csv, exportDate: '2026-12-01' }));
    // 202 rows of 99 = 19,998 copies; the 203rd would pass 20,000.
    expect(res).toMatchObject({ added: 202, occurrencesAdded: 19_998 });
    expect(res.unresolved).toHaveLength(file.rows - 202);
    expect(await held(b.userId)).toEqual({ placeholders: 202, copies: 19_998 });
  }, 300_000);
});

const KINDS = ['Owned', 'Ordered', 'Wished'] as const;
/** A first export of `n` ids from `from`, with titles: Owned, Ordered, Wished as 10:3:7, interleaved. */
function firstExport(from: number, n: number): { csv: string; ids: string[]; kinds: string[] } {
  const ids: string[] = [];
  const kinds: string[] = [];
  const lines = ['ID,Title,Status,Count,Score,Note'];
  for (let i = 0; i < n; i += 1) {
    const kind = i % 20 < 10 ? KINDS[0] : i % 20 < 13 ? KINDS[1] : KINDS[2];
    ids.push(String(from + i));
    kinds.push(kind);
    lines.push(`${from + i},"Figure number ${i} 1/7 Scale",${kind},1,${kind === 'Owned' && i % 3 === 0 ? `${1 + (i % 10)}/10` : ''},${i % 7 === 0 ? '"a note"' : ''}`);
  }
  return { csv: lines.join('\r\n'), ids, kinds };
}

describe('U3-2: one import is enough, and the lock is short', () => {
  it('B4: a 20,000-row all-unknown first export in ONE import: 20,000 placeholders, none unresolved, the day\'s quota queued Owned first, the marker last', async () => {
    const a = await SyncCaller.enrol(h);
    const file = firstExport(30_000_000, 20_000);
    lockHeld.length = 0;
    const t0 = performance.now();
    const res = ok(await a.importMfcExport({ csvText: file.csv, exportDate: '2026-12-01' }));
    const ms = performance.now() - t0;
    process.stdout.write(`U3-2 B4: 20,000 rows, one import: ${ms.toFixed(0)} ms, lock held ${lockHeld[0]?.toFixed(0)} ms over ${lockStatements[0]} statements, ${res.facetsWritten} facets written\n`);
    expect(res).toMatchObject({ added: 20_000, unresolved: [], occurrencesAdded: 20_000 });
    expect(await held(a.userId)).toEqual({ placeholders: 20_000, copies: 20_000 });
    // The quota (2,000) is the first 2,000 Owned ids in line order, every one Owned.
    const queued = await db.admin.query<{ mfc_id: string; priority: number }>('SELECT mfc_id, priority FROM mfc_demand WHERE mfc_id = ANY($1::text[]) ORDER BY mfc_id', [file.ids]);
    expect(queued.rows).toHaveLength(2_000);
    expect(queued.rows.every((q) => q.priority === 0)).toBe(true);
    expect(queued.rows.map((q) => q.mfc_id)).toEqual(file.ids.filter((_, i) => file.kinds[i] === 'Owned').slice(0, 2_000));
    // B2 across 5,000-event chunks: one transaction, opened once, the marker its last event.
    const feed = await db.admin.query<{ facet_key: string; opens: number; n: number }>(
      `SELECT (SELECT facet_key FROM feed_event WHERE user_id = $1 ORDER BY seq DESC LIMIT 1) AS facet_key,
              (SELECT count(*)::integer FROM feed_event WHERE user_id = $1 AND opens_txn) AS opens,
              (SELECT count(*)::integer FROM feed_event WHERE user_id = $1) AS n`,
      [a.userId],
    );
    expect(feed.rows[0]).toEqual({ facet_key: 'imp/mfc/import', opens: 1, n: res.facetsWritten });
    expect(res.facetsWritten).toBeGreaterThan(5 * 5_000);
    // Set-based: a few dozen statements under the lock for 86,000 events, where the per-event loop
    // sent two an event. Counted, so it holds on any runner.
    expect(lockHeld).toHaveLength(1);
    // Five portions of about 20 statements each, and what the import reads and writes once.
    expect(lockStatements[0]!).toBeLessThan(150);
    // The plan's time bounds (U3-2 B4), only when asked for (U3_2_TIMING=1) on a quiet machine: the
    // lock measured 5.8 s at a load average of about 7, but 9 to 17 s at 14 to 36, so the clock
    // fails a busy runner while the statement count above still holds the change.
    if (process.env.U3_2_TIMING === '1') {
      expect(ms).toBeLessThan(20_000);
      expect(lockHeld[0]!).toBeLessThan(8_000);
    }
  }, 300_000);

  it('B6: a sibling device\'s Push while a first import holds the lock waits and is APPLIED, on a key the import writes too', async () => {
    const a = await SyncCaller.enrol(h);
    const b = await SyncCaller.sibling(h, a);
    // A small file: what is tested is the order, and a Push waits no longer than 5 s for the lock.
    const file = firstExport(40_000_000, 100);
    const key = `uf/${ph('mfc', file.ids[0]!)}/label`;
    const basis = ok(await b.delta({ cursor: '', limit: 1 })).nextCursor;
    lockTakenAt = 0;
    let goOn!: () => void;
    pause = new Promise((resolve) => (goOn = resolve));
    const importing = a.importMfcExport({ csvText: file.csv, exportDate: '2026-12-01' });
    // Push only once the import holds the member's lock, and let the import go on only once the Push waits for it.
    await vi.waitFor(() => expect(lockTakenAt).toBeGreaterThan(0), { timeout: 30_000, interval: 5 });
    const note = `uf/${ph('mfc', '99999999')}/note`;
    const version = (counter: number) => canonicalVersion({ instant: new Date(), counter, deviceId: b.deviceId });
    const pushing = b.push({
      clientId: randomUUID(),
      events: [
        { facetKey: note, version: version(0), op: SyncOp.UPSERT, payload: JSON.stringify({ note: 'mine', ...DISPLAY }), basis },
        { facetKey: key, version: version(1), op: SyncOp.UPSERT, payload: JSON.stringify({ name: 'Mine', ...DISPLAY }), basis },
      ],
    });
    await vi.waitFor(
      async () => {
        const { rows } = await db.admin.query("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND objid = (hashtext($1)::bigint & 4294967295)::oid", [a.userId]);
        expect(rows).toHaveLength(1);
      },
      { timeout: 4_000, interval: 5 },
    );
    pause = undefined;
    goOn();
    const [pushed, imported] = await Promise.all([pushing, importing]);
    const res = ok(imported);
    // Not UNAVAILABLE: the Push waited for the import's commit and was decided after it. The edit to a
    // key the import wrote after the edit's basis is a late edit, decided by the import's rule
    // (import.proto LATE EDITS AND REPLAY), exactly as for any Push that follows an import.
    expect(ok(pushed).results.map((r) => r.outcome)).toEqual([PushOutcome.APPLIED, PushOutcome.STALE]);
    expect(res.added).toBe(100);
    const facet = async (k: string) =>
      (await db.admin.query<{ payload: string }>('SELECT payload FROM facet_state WHERE user_id = $1 AND facet_key = $2', [a.userId, k])).rows.map((r) => JSON.parse(r.payload) as object);
    expect(await facet(note)).toEqual([{ note: 'mine', ...DISPLAY }]);
    expect(await facet(key)).toMatchObject([{ name: 'Figure number 0 1/7 Scale' }]);
  }, 300_000);
});

// U3-5 (the sweep v2, src/import/demand-close.ts and step 3 of src/import/demand-topup.ts). Last in this
// file: each case clears the demand tables first. A simulated clock (deps.now, the dispatch stamp moved to it).
describe('U3-5: the sweep v2 at scale', () => {
  const quiet = { info: () => {}, warn: () => {}, error: () => {} };
  async function clear(): Promise<void> {
    for (const t of ['mfc_demand', 'mfc_known', 'import_demand_quota', 'import_row_base']) await db.admin.query(`DELETE FROM ${t}`);
    known.clear();
  }
  async function member(list: readonly string[]): Promise<string> {
    const userId = randomUUID();
    await db.admin.query('INSERT INTO app_user (id) VALUES ($1)', [userId]);
    await db.admin.query(
      `INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number)
       SELECT $1, t.id, t.head, 'owned', 1, '{}'::jsonb, 1 FROM unnest($2::text[], $3::uuid[]) AS t(id, head)`,
      [userId, list, list.map((id) => ph('mfc', id))],
    );
    return userId;
  }

  it('E3: an 8,000-figure first import at 400 an hour is all sent within the day it was imported (the daily quota alone: 4 days)', async () => {
    await clear();
    const list = Array.from({ length: 8_000 }, (_, i) => String(80_000_000 + i));
    const userId = await member(list);
    let sim = new Date('2031-04-01T00:00:00Z');
    const day = '2031-04-01';
    const deps = { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: quiet, lockTimeoutMs: 5_000, dispatchPerHour: 400, now: () => sim, day: () => day };
    let ticks = 0;
    let sentAll = -1;
    for (; ticks < 96 && sentAll < 0; ticks += 1) {
      await sweepDemand(deps);
      const sent: string[] = [];
      await dispatchDemand(db.app, { scrapeUrl: 'http://127.0.0.1:9/ingest/scrape', perRun: 100, timeoutMs: 1_000 }, async (_c, url) => {
        const id = url.slice(url.lastIndexOf('/') + 1);
        sent.push(id);
        known.add(id);
        return 202;
      });
      await db.admin.query('UPDATE mfc_demand SET dispatched_at = $2::timestamptz WHERE mfc_id = ANY($1::text[])', [sent, sim.toISOString()]);
      const { rows } = await db.admin.query<{ n: number }>("SELECT count(*)::integer AS n FROM mfc_demand WHERE state <> 'pending'");
      if (rows[0]!.n === list.length) sentAll = ticks + 1;
      sim = new Date(sim.getTime() + 15 * 60_000);
    }
    const released = (await db.admin.query<{ released: number }>('SELECT released FROM import_demand_quota WHERE user_id = $1', [userId])).rows[0]!.released;
    // Six hours and a quarter later the sweep has closed every one of them (sent past 6 h, known).
    for (let i = 0; i < 26; i += 1) {
      await sweepDemand(deps);
      sim = new Date(sim.getTime() + 15 * 60_000);
    }
    const states = (await db.admin.query<{ state: string; n: number }>('SELECT state, count(*)::integer AS n FROM mfc_demand GROUP BY state')).rows;
    process.stdout.write(`U3-5 E3: 8,000 rows at 400/h: all sent after ${sentAll} runs (${(sentAll / 4).toFixed(2)} h); released that day ${released}\n`);
    expect(sentAll).toBeGreaterThan(0);
    expect(sentAll / 4).toBeLessThanOrEqual(21);
    expect(released).toBe(8_000);
    expect(states).toEqual([{ state: 'resolved', n: 8_000 }]);
  }, 300_000);

  it('E9: 100,000 demand rows: every hot query uses an index, and a sweep spends under 2 s in the database', async () => {
    await clear();
    const now = new Date('2031-05-01T12:00:00Z');
    await db.admin.query(
      `INSERT INTO mfc_demand (mfc_id, first_requested_on, last_requested_on, dispatched_at, dispatches, state, priority)
       SELECT (50000000 + g)::text, date '2031-05-01' - (g % 30), date '2031-05-01' - (g % 30),
              CASE WHEN g <= 300 THEN NULL ELSE $1::timestamptz - (g % 40) * interval '1 day' - (g % 24) * interval '1 hour' END,
              CASE WHEN g <= 300 THEN 0 WHEN g > 90000 THEN 3 ELSE 1 + (g % 3) END,
              CASE WHEN g <= 300 THEN 'pending' WHEN g <= 70000 THEN 'dispatched' WHEN g <= 90000 THEN 'resolved' ELSE 'exhausted' END,
              g % 3
         FROM generate_series(1, 100000) g`,
      [now.toISOString()],
    );
    // At the most a sweep allows (1,200 an hour: 2,400 picks looked ahead), the queue short after the
    // retries (300 + about 420 pending < 1,200), so step 3 runs too. A member at the 20,000 cap, half
    // of it in mfc_demand, with a full day; four other members of 20,000 rows; the spine knows every 20th id.
    const list = Array.from({ length: 20_000 }, (_, i) => String(i < 10_000 ? 50_000_000 + 1 + i * 2 : 51_000_000 + i));
    const userId = await member(list);
    for (let m = 0; m < 4; m += 1) {
      // Served today already, nothing left to ask (released below the quota): neither due nor full.
      const other = await member(Array.from({ length: 20_000 }, (_, i) => String(60_000_000 + m * 100_000 + i)));
      await db.admin.query("INSERT INTO import_demand_quota (user_id, day, released) VALUES ($1, '2031-05-01', 0)", [other]);
    }
    await db.admin.query("INSERT INTO import_demand_quota (user_id, day, released) VALUES ($1, '2031-05-01', 2000)", [userId]);
    for (let g = 1; g <= 100_000; g += 20) known.add(String(50_000_000 + g));
    await db.admin.query('ANALYZE mfc_demand');
    await db.admin.query('ANALYZE import_row_base');

    const at = now.toISOString();
    const knownIds = Array.from({ length: 2_000 }, (_, i) => String(50_000_000 + 1 + i * 20));
    const dueIds = Array.from({ length: 1_000 }, (_, i) => String(50_040_001 + i * 25));
    const cases: [string, string, unknown[]][] = [
      ['PICK (2 h ahead)', PICK, [2_400]],
      ['DUE', DUE, [at, CLOSE_DUE_CAP]],
      ['RECENT', RECENT, [at, CLOSE_RECENT_CAP]],
      ['PENDING', PENDING, [1_200]],
      ['CLOSE', CLOSE, [at, knownIds, dueIds]],
      ['FULL', FULL, ['2031-05-01', 2_000, 20_000]],
      ['EXTRA_CANDIDATES', EXTRA_CANDIDATES, [userId, PH_LOW, PH_HIGH, 2_000]],
    ];
    const scans = (node: Record<string, unknown>): string[] => [
      ...(node['Node Type'] === 'Seq Scan' ? [String(node['Relation Name'])] : []),
      ...((node['Plans'] as Record<string, unknown>[] | undefined) ?? []).flatMap(scans),
    ];
    let planned = 0;
    const report: string[] = [];
    const client = await db.admin.connect();
    try {
      for (const [name, sql, values] of cases) {
        await client.query('BEGIN');
        const plan = (await client.query<{ 'QUERY PLAN': [{ Plan: Record<string, unknown>; 'Execution Time': number }] }>(`EXPLAIN (ANALYZE, FORMAT JSON) ${sql}`, values)).rows[0]!['QUERY PLAN'][0];
        await client.query('ROLLBACK');
        planned += plan['Execution Time'];
        const seq = scans(plan.Plan).filter((r) => r === 'mfc_demand' || r === 'import_row_base' || r === 'mfc_known');
        report.push(`${name}: ${plan['Execution Time'].toFixed(1)} ms, seq scans on hot tables: [${seq.join(', ')}]`);
      }
    } finally {
      client.release();
    }
    process.stdout.write(`U3-5 E9 plans:\n  ${report.join('\n  ')}\n`);

    // One whole sweep, every statement timed on its connection (the spine calls are not statements).
    let dbMs = 0;
    const timedPool = new Proxy(db.app, {
      get(target, prop) {
        if (prop !== 'connect') return Reflect.get(target, prop) as unknown;
        return async () => {
          const c = await target.connect();
          return new Proxy(c, {
            get(cc, p) {
              if (p !== 'query') {
                const v = Reflect.get(cc, p) as unknown;
                return typeof v === 'function' ? (v as (...a: unknown[]) => unknown).bind(cc) : v;
              }
              return async (text: string, values?: unknown[]) => {
                const t0 = performance.now();
                try {
                  return await cc.query(text, values);
                } finally {
                  dbMs += performance.now() - t0;
                }
              };
            },
          });
        };
      },
    });
    const counts = await sweepDemand({ db: timedPool, spineRead: new SpineReadClient(spine.baseUrl), log: quiet, lockTimeoutMs: 5_000, dispatchPerHour: 1_200, now: () => now, day: () => '2031-05-01' });
    process.stdout.write(`U3-5 E9 sweep: ${dbMs.toFixed(0)} ms in the database; ${JSON.stringify(counts)}\n`);
    for (const line of report) expect(line).toMatch(/\[\]$/);
    expect(planned).toBeLessThan(2_000);
    expect(dbMs).toBeLessThan(2_000);
    expect(counts.close).toBe('done');
    expect(counts.extra_members).toBe(1);
    expect(counts.extra_added).toBeGreaterThan(0);
    await clear();
  }, 300_000);
});
