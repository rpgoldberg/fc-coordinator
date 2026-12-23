// IMPORT-FILL U3-4: KNOWN IDS (migrations/0013_mfc_known.sql). The coordinator records each MFC id N
// it has seen the spine resolve to a real head R, for a member who holds ph(N), BEFORE any device can
// hold card R for ph(N) (INV-K). Push then maps a late edit under R to ph(N) with no spine call, an
// answer is decided with no spine when the spine is down (CHAL2 S-a) and with one batched lookup when
// it is up (CHAL2 S-b), and the daily top-up stops looking up ids it already knows. Through the real
// app on a real migrated Postgres, against a fake SpineRead. Never prod.
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { create } from '@bufbuild/protobuf';
import { Code, ConnectError } from '@connectrpc/connect';
import { PushOutcome, SyncOp, canonicalVersion, type SyncEvent } from '@figurecollecting/fc-api-contract';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { sweepDemand } from '../../src/import/demand-topup.js';
import { placeholdersOfKnown, recordKnown } from '../../src/import/known.js';
import { PH_FORMAT } from '../../src/import/placeholder.js';
import { KNOWN_PASSES } from '../../src/import/service.js';
import { ph } from '../../src/import/placeholder.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import type { SqlClient } from '../../src/sync/store.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { lockTried } from '../helpers/lockTries.js';
import { DISPLAY, ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
import { startSyncDatabase, type SyncDatabase } from '../helpers/syncDatabase.js';
import { CapturedLog } from '../helpers/syncLog.js';
import { headFor, mfcCsv, type FixtureRow } from './fixture.js';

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
/** The ids the fake spine resolves, to their heads; every other id is a miss. */
const known = new Map<string, string>();
/** The fake spine fails every call while set; it counts every call and every MFC ref. */
let down = false;
/** A lookup naming one of these ids fails. */
const downFor = new Set<string>();
let calls = 0;
/** The app's log lines (JSON). */
const appLog = new CapturedLog();
const refsAsked: string[] = [];
/** GetProducts' known-ids writes go through here: counted, and failed while `failKnown`. */
let knownQueries = 0;
let failKnown = false;
const knownDb: SqlClient = {
  query: async <R>(text: string, values?: readonly unknown[]) => {
    knownQueries += 1;
    if (failKnown) throw Object.assign(new Error('permission denied for table mfc_known'), { code: '42501' });
    return db.app.query(text, values as unknown[]) as unknown as Promise<{ rows: R[] }>;
  },
};

beforeAll(async () => {
  db = await startSyncDatabase();
  spine = await startFakeSpineRead({
    keys: new Map(),
    respondProducts: ({ request }) => {
      calls += 1;
      if (down) throw new ConnectError('down', Code.Unavailable);
      const ids = request.refs.flatMap((r) => (r.ref.case === 'sourceItem' ? [r.ref.value.nativeId] : []));
      if (ids.some((id) => downFor.has(id))) throw new ConnectError('down', Code.Unavailable);
      if (request.pageToken === '') refsAsked.push(...ids);
      const byHead = new Map<string, object[]>();
      for (const r of request.refs) {
        const head = r.ref.case === 'sourceItem' ? known.get(r.ref.value.nativeId) : r.ref.case === 'productId' && [...known.values()].includes(r.ref.value) ? r.ref.value : undefined;
        const as = r.ref.case === 'sourceItem' ? { sourceItem: { site: 'mfc', nativeId: r.ref.value.nativeId } } : { productId: r.ref.value };
        if (head !== undefined) byHead.set(head, [...(byHead.get(head) ?? []), as]);
      }
      return create(GetProductsResponseSchema, {
        productsJson: JSON.stringify({
          products: [...byHead.keys()].map((head) => ({ productId: head, requestedAs: byHead.get(head)! })),
          unresolved: ids.filter((i) => !known.has(i)).map((nativeId) => ({ sourceItem: { site: 'mfc', nativeId } })),
          coverage: {},
        }),
        nextPageToken: '',
      });
    },
  });
  const spineRead = new SpineReadClient(spine.baseUrl);
  h = await startSyncApp(db.app, undefined, undefined, undefined, {
    import: { db: db.app, spineRead, occIdKey: KEY },
    catalog: { spineRead, mediaBaseUrl: null, known: knownDb },
  }, appLog.sink);
}, 240_000);

afterAll(async () => {
  await h?.close();
  await spine?.close();
  await db?.close();
});

let next = 8_310_000;
const fresh = () => String((next += 1));
const row = (id: string, extra: Partial<FixtureRow> = {}): FixtureRow => ({ id, status: 'Owned', count: '1', score: '', wishability: '0', note: '', ...extra });
let counter = 0;
const edit = (c: SyncCaller, facetKey: string, body: object, basis: string) => ({
  facetKey,
  version: canonicalVersion({ instant: new Date(), counter: (counter += 1), deviceId: c.deviceId }),
  op: SyncOp.UPSERT,
  payload: JSON.stringify({ ...body, ...DISPLAY }),
  basis,
});
async function drain(caller: SyncCaller): Promise<{ events: SyncEvent[]; cursor: string }> {
  const events: SyncEvent[] = [];
  let cursor = '';
  for (;;) {
    const page = ok(await caller.delta({ cursor, limit: 1000 }));
    events.push(...page.events);
    cursor = page.nextCursor;
    if (!page.hasMore) return { events, cursor };
  }
}
const fold = (events: readonly SyncEvent[]) => new Map(events.map((e) => [e.facetKey, e]));
const payloadOf = <T>(e: SyncEvent | undefined): T | null => (e === undefined || e.op !== SyncOp.UPSERT ? null : (JSON.parse(e.payload) as T));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const outcomes = (res: Awaited<ReturnType<SyncCaller['push']>>) => (res.ok ? res.message.results.map((r) => PushOutcome[r.outcome]) : `ERR ${res.code}`);
const phRef = (id: string) => ({ ref: { case: 'headId' as const, value: ph('mfc', id) } });
const headRef = (head: string) => ({ ref: { case: 'headId' as const, value: head } });
const mfcRef = (id: string) => ({ ref: { case: 'sourceItem' as const, value: { site: 'mfc', nativeId: id } } });
const refName = (r: { ref: { case?: string; value?: unknown } }) =>
  r.ref.case === 'headId' ? `head:${r.ref.value as string}` : `mfc:${(r.ref.value as { nativeId: string }).nativeId}`;
/** mfc_known rows for these ids, as "id head". */
const knownRows = async (...ids: string[]) =>
  (
    await db.admin.query<{ r: string }>(
      `SELECT mfc_id || ' ' || head_id AS r FROM mfc_known WHERE mfc_id = ANY($1::text[]) ORDER BY mfc_id`,
      [ids],
    )
  ).rows.map((x) => x.r);
/** A member holding ph(id) for each of `misses` (unknown to the spine at their import). */
async function holder(misses: string[], hits: string[] = []): Promise<SyncCaller> {
  const u = await SyncCaller.enrol(h);
  for (const id of hits) known.set(id, headFor(id));
  ok(await u.importMfcExport({ csvText: mfcCsv([...misses, ...hits].map((id) => row(id))), exportDate: '2026-12-01' }));
  return u;
}

describe('D6: what mfc_known holds', () => {
  it('an id and a real head, nothing else: no user, no date, no timestamp, no sequence', async () => {
    const cols = await db.admin.query<{ c: string }>(
      `SELECT column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(column_default, '-') AS c
         FROM information_schema.columns WHERE table_name = 'mfc_known' ORDER BY ordinal_position`,
    );
    expect(cols.rows.map((r) => r.c)).toEqual(['mfc_id text NO -', 'head_id uuid NO -']);
    const seqs = await db.admin.query<{ n: string }>(
      `SELECT count(*) AS n FROM pg_depend d JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S' WHERE d.refobjid = 'mfc_known'::regclass`,
    );
    expect(seqs.rows[0]!.n).toBe('0');
    const idx = await db.admin.query<{ i: string }>(`SELECT indexdef AS i FROM pg_indexes WHERE tablename = 'mfc_known' ORDER BY indexname`);
    expect(idx.rows.map((r) => r.i)).toEqual([
      'CREATE INDEX mfc_known_head_idx ON public.mfc_known USING btree (head_id)',
      'CREATE UNIQUE INDEX mfc_known_pkey ON public.mfc_known USING btree (mfc_id)',
    ]);
  });

  it('the app role reads and writes it; an id off the dispatch shape and a placeholder head are refused', async () => {
    const R = headFor('9');
    await db.app.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', ['8300000001', R]);
    expect(await knownRows('8300000001')).toEqual([`8300000001 ${R}`]);
    await expect(db.app.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', ['0123', R])).rejects.toMatchObject({ code: '23514' });
    await expect(db.app.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', ['8300000002', ph('mfc', '5')])).rejects.toMatchObject({ code: '23514' });
    await db.app.query('DELETE FROM mfc_known WHERE mfc_id = $1', ['8300000001']);
  });
});

describe('D2 INV-K: GetProducts records N -> R before it answers with card R for ph(N)', () => {
  it('maps ph(N) to R: mfc_known(N, R) is committed before the response (a held key lock holds the answer back)', async () => {
    const a = fresh();
    const u = await holder([a]);
    known.set(a, headFor(a));
    const blocker = await db.admin.connect();
    let answered = false;
    let call: ReturnType<SyncCaller['getProducts']>;
    try {
      await blocker.query('BEGIN');
      await blocker.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', [a, headFor('blocker')]);
      call = u.getProducts({ refs: [phRef(a)] });
      void call.then(() => (answered = true));
      await sleep(600);
      expect(answered).toBe(false);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
    const res = ok(await call);
    expect(res.products.map((p) => [p.headId, p.requestedAs.map(refName)])).toEqual([[headFor(a), [`head:${ph('mfc', a)}`]]]);
    expect(await knownRows(a)).toEqual([`${a} ${headFor(a)}`]);
  });

  it('the write fails: ph(N) is answered unresolved and the rest of the call is answered as the spine said', async () => {
    const a = fresh();
    const hit = fresh();
    const u = await holder([a], [hit]);
    known.set(a, headFor(a));
    failKnown = true;
    let res;
    try {
      res = ok(await u.getProducts({ refs: [phRef(a), headRef(headFor(hit))] }));
    } finally {
      failKnown = false;
    }
    expect(res.products.map((p) => [p.headId, p.requestedAs.map(refName)])).toEqual([[headFor(hit), [`head:${headFor(hit)}`]]]);
    expect(res.unresolved.map(refName)).toEqual([`head:${ph('mfc', a)}`]);
    expect(await knownRows(a)).toEqual([]);
    // The next ask records it and shows the card.
    expect(ok(await u.getProducts({ refs: [phRef(a)] })).products.map((p) => p.headId)).toEqual([headFor(a)]);
    expect(await knownRows(a)).toEqual([`${a} ${headFor(a)}`]);
  });

  it('a forged ph(M) or (mfc, M) the caller does not hold records nothing; the holder\'s own ask does', async () => {
    const m = fresh();
    const owner = await holder([m]);
    const stranger = await holder([fresh()]);
    known.set(m, headFor(m));
    expect(ok(await stranger.getProducts({ refs: [phRef(m), mfcRef(m)] })).products.map((p) => p.headId)).toEqual([headFor(m)]);
    expect(await knownRows(m)).toEqual([]);
    ok(await owner.getProducts({ refs: [mfcRef(m)] }));
    expect(await knownRows(m)).toEqual([`${m} ${headFor(m)}`]);
  });

  it('no placeholder ref, or one with no card: no query; a repeat writes no row version', async () => {
    const a = fresh();
    const miss = fresh();
    const hit = fresh();
    const u = await holder([a, miss], [hit]);
    known.set(a, headFor(a));
    // An (mfc, id) ref off the dispatch shape can name no placeholder: its card is answered, nothing asked.
    known.set('0831', headFor('0831'));
    const before = knownQueries;
    ok(await u.getProducts({ refs: [headRef(headFor(hit))] }));
    ok(await u.getProducts({ refs: [phRef(miss), mfcRef(miss)] }));
    expect(ok(await u.getProducts({ refs: [mfcRef('0831')] })).products.map((p) => p.headId)).toEqual([headFor('0831')]);
    expect(knownQueries - before).toBe(0);
    ok(await u.getProducts({ refs: [phRef(a)] }));
    expect(knownQueries - before).toBe(1);
    const xmin = async () => (await db.admin.query<{ x: string }>('SELECT xmin::text AS x FROM mfc_known WHERE mfc_id = $1', [a])).rows[0]!.x;
    const first = await xmin();
    ok(await u.getProducts({ refs: [phRef(a), mfcRef(a)] }));
    expect(knownQueries - before).toBe(2);
    expect(await xmin()).toBe(first);
  });

  it('the spine moves N to another head: the next ask moves head_id (a new row version); the same head again writes none', async () => {
    const a = fresh();
    const u = await holder([a]);
    known.set(a, headFor(a));
    ok(await u.getProducts({ refs: [phRef(a)] }));
    const xmin = async () => (await db.admin.query<{ x: string }>('SELECT xmin::text AS x FROM mfc_known WHERE mfc_id = $1', [a])).rows[0]!.x;
    const first = await xmin();
    known.set(a, headFor(`${a}-merged`));
    ok(await u.getProducts({ refs: [phRef(a)] }));
    expect(await knownRows(a)).toEqual([`${a} ${headFor(`${a}-merged`)}`]);
    const moved = await xmin();
    expect(moved).not.toBe(first);
    ok(await u.getProducts({ refs: [phRef(a)] }));
    expect(await xmin()).toBe(moved);
  });
});

describe('placeholdersOfKnown: Push\'s mapping from a real head to the member\'s placeholders', () => {
  it('two ids the spine merged into one R give both placeholders; a base naming another id\'s placeholder, another member\'s base, a placeholder or junk head give none', async () => {
    const u = await SyncCaller.enrol(h);
    const other = await SyncCaller.enrol(h);
    const [n1, n2, n3, n4] = [fresh(), fresh(), fresh(), fresh()];
    const R = headFor(`${n1}-merged`);
    await db.admin.query('INSERT INTO app_user (id) VALUES ($1), ($2) ON CONFLICT DO NOTHING', [u.userId, other.userId]);
    const base = (user: string, id: string, head: string) =>
      db.admin.query("INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number) VALUES ($1, $2, $3, 'owned', 1, '{}', 1)", [user, id, head]);
    await base(u.userId, n1, ph('mfc', n1));
    await base(u.userId, n2, ph('mfc', n2));
    await base(u.userId, n3, ph('mfc', n4));
    await base(other.userId, n4, ph('mfc', n4));
    for (const id of [n1, n2, n3, n4]) await db.admin.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', [id, R]);
    const got = await placeholdersOfKnown(db.app, u.userId, [R, R, ph('mfc', n1), 'not-a-uuid']);
    expect([...got].map(([r, phs]) => [r, [...phs].sort()])).toEqual([[R, [ph('mfc', n1), ph('mfc', n2)].sort()]]);
    expect(await placeholdersOfKnown(db.app, u.userId, [ph('mfc', n1), 'not-a-uuid'])).toEqual(new Map());
  });
});

describe('D3: the import records what it resolves, for the member\'s own placeholders only', () => {
  it('a kept placeholder and a dropped one the spine now knows are recorded; a real row base is not', async () => {
    const a = fresh();
    const d = fresh();
    const hit = fresh();
    const u = await holder([a, d], [hit]);
    expect(await knownRows(a, d, hit)).toEqual([]);
    known.set(a, headFor(a));
    known.set(d, headFor(d));
    await sleep(1_100);
    // d is dropped from the export: its placeholder base is still looked up, and recorded.
    ok(await u.importMfcExport({ csvText: mfcCsv([row(a), row(hit)]), exportDate: '2026-12-02' }));
    expect(await knownRows(a, d, hit)).toEqual([`${a} ${headFor(a)}`, `${d} ${headFor(d)}`]);
  });

  it('a member importing an id the spine already knows holds no placeholder for it: nothing recorded', async () => {
    const b = fresh();
    known.set(b, headFor(b));
    await holder([], [b]);
    expect(await knownRows(b)).toEqual([]);
  });
});

/** Hold the member's write lock (the one every import and Push takes) in an open admin transaction. */
async function holdUserLock(userId: string) {
  const holder = await db.admin.connect();
  await holder.query('BEGIN');
  await holder.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [0x73796e63, userId]);
  return holder;
}
/** Until some session waits on an advisory lock: a Push or the sweep, which queue for it (an import does not: lockTried). */
async function lockWaited(): Promise<void> {
  for (let i = 0; i < 200; i += 1) {
    const { rows } = await db.admin.query<{ n: string }>("SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND NOT granted");
    if (rows[0]!.n !== '0') return;
    await sleep(20);
  }
  throw new Error('nothing waited on the member lock');
}
const memberRows = async (userId: string) =>
  (
    await db.admin.query<{ r: string }>(
      `SELECT (SELECT count(*) FROM import_run WHERE user_id = $1) || ' runs ' || (SELECT count(*) FROM feed_event WHERE user_id = $1) || ' events ' ||
              (SELECT count(*) FROM import_row_base WHERE user_id = $1) || ' bases ' || (SELECT count(*) FROM import_frame WHERE user_id = $1) || ' frames' AS r`,
      [userId],
    )
  ).rows[0]!.r;

describe('the import\'s pre-write: a race, and failures before and after it', () => {
  it('RACE: a placeholder base committed between the pre-write and the lock is recorded before the import maps it to R', async () => {
    const n = fresh();
    const hit = fresh();
    const u = await holder([], [hit]);
    known.set(n, headFor(n));
    const lock = await holdUserLock(u.userId);
    let importing: ReturnType<SyncCaller['importMfcExport']>;
    try {
      importing = u.importMfcExport({ csvText: mfcCsv([row(n), row(hit)]), exportDate: '2026-12-02' });
      await lockTried(db.admin, lock);
      // Another import of the member, which looked n up before the spine knew it, commits ph(n) as its row base.
      await lock.query("INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number) VALUES ($1, $2, $3, 'owned', 1, '{}', 1)", [u.userId, n, ph('mfc', n)]);
      await lock.query('COMMIT');
    } finally {
      lock.release();
    }
    ok(await importing);
    expect(await knownRows(n)).toEqual([`${n} ${headFor(n)}`]);
  }, 60_000);

  it('a pre-write that never lands (a trigger drops the row): UNAVAILABLE after KNOWN_PASSES passes, nothing of the member written', async () => {
    const a = fresh();
    const u = await holder([a]);
    known.set(a, headFor(a));
    const before = await memberRows(u.userId);
    const calls0 = calls;
    await db.admin.query('CREATE FUNCTION u34_drop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$');
    await db.admin.query('CREATE TRIGGER u34_drop BEFORE INSERT ON mfc_known FOR EACH ROW EXECUTE FUNCTION u34_drop()');
    let res;
    try {
      res = await u.importMfcExport({ csvText: mfcCsv([row(a)]), exportDate: '2026-12-02' });
    } finally {
      await db.admin.query('DROP TRIGGER u34_drop ON mfc_known');
      await db.admin.query('DROP FUNCTION u34_drop()');
    }
    expect(res.ok ? 'ok' : res.code).toBe('unavailable');
    expect(calls - calls0).toBe(KNOWN_PASSES);
    expect(await memberRows(u.userId)).toBe(before);
    expect(await knownRows(a)).toEqual([]);
  }, 60_000);

  it('the pre-write fails: an import that resolves a placeholder fails whole and writes nothing; one with no placeholder is not touched', async () => {
    const a = fresh();
    const hit = fresh();
    const u = await holder([a], [hit]);
    const plain = await holder([], [fresh()]);
    known.set(a, headFor(a));
    const before = await memberRows(u.userId);
    await db.admin.query('REVOKE INSERT, UPDATE ON mfc_known FROM coordinator');
    let failed;
    let other;
    try {
      failed = await u.importMfcExport({ csvText: mfcCsv([row(a), row(hit)]), exportDate: '2026-12-02' });
      other = await plain.importMfcExport({ csvText: mfcCsv([row(hit)]), exportDate: '2026-12-02' });
    } finally {
      await db.admin.query('GRANT INSERT, UPDATE ON mfc_known TO coordinator');
    }
    expect(failed.ok ? 'ok' : failed.code).toBe('internal');
    expect(await memberRows(u.userId)).toBe(before);
    expect(await knownRows(a)).toEqual([]);
    expect(other.ok).toBe(true);
  }, 60_000);

  it('the pre-write lands and the import then fails (its lock wait times out): the known row stays, nothing of the member is written', async () => {
    const a = fresh();
    const u = await holder([a]);
    known.set(a, headFor(a));
    const before = await memberRows(u.userId);
    const lock = await holdUserLock(u.userId);
    let res;
    try {
      res = await u.importMfcExport({ csvText: mfcCsv([row(a)]), exportDate: '2026-12-02' });
    } finally {
      await lock.query('ROLLBACK');
      lock.release();
    }
    expect(res.ok ? 'ok' : res.code).toBe('unavailable');
    expect(await knownRows(a)).toEqual([`${a} ${headFor(a)}`]);
    expect(await memberRows(u.userId)).toBe(before);
  }, 60_000);
});

/** The member's feed events after `seq` that name `head` anywhere (key or payload). */
const naming = async (userId: string, seq: string, head: string) =>
  Number(
    (await db.admin.query<{ n: string }>('SELECT count(*) AS n FROM feed_event WHERE user_id = $1 AND seq > $2 AND (facet_key LIKE $3 OR payload LIKE $3)', [userId, seq, `%${head}%`]))
      .rows[0]!.n,
  );
const feedTop = async (userId: string) => (await db.admin.query<{ s: string }>('SELECT coalesce(max(seq), 0)::text AS s FROM feed_event WHERE user_id = $1', [userId])).rows[0]!.s;
const quietLog = { info: () => {}, warn: () => {}, error: () => {} };

describe('the top-up\'s pre-write: a race, a failure, and a failure after it', () => {
  /** A member whose placeholders are top-up candidates again (their queue rows and today's quota cleared). */
  async function candidates(ids: string[]): Promise<SyncCaller> {
    const u = await holder(ids);
    await db.admin.query('DELETE FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [ids]);
    await db.admin.query('DELETE FROM import_demand_quota WHERE user_id = $1', [u.userId]);
    return u;
  }
  const demandOf = async (ids: string[]) => (await db.admin.query<{ mfc_id: string }>('SELECT mfc_id FROM mfc_demand WHERE mfc_id = ANY($1::text[]) ORDER BY mfc_id', [ids])).rows.map((r) => r.mfc_id);
  const quotaRows = async (userId: string) => (await db.admin.query<{ n: string }>('SELECT count(*) AS n FROM import_demand_quota WHERE user_id = $1', [userId])).rows[0]!.n;

  it('TOP-UP RACE: ph(n) committed between the pre-write and the lock: the top-up writes nothing naming R; the device gets R only from GetProducts, which records n first', async () => {
    const [k, miss] = [fresh(), fresh()];
    const u = await candidates([k, miss]);
    const n = fresh();
    known.set(k, headFor(k));
    known.set(n, headFor(n));
    const top = await feedTop(u.userId);
    const lock = await holdUserLock(u.userId);
    let sweeping: Promise<unknown>;
    try {
      sweeping = sweepDemand({ db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: quietLog, day: () => '2041-05-01', lockTimeoutMs: 20_000 });
      await lockWaited();
      await lock.query("INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number) VALUES ($1, $2, $3, 'owned', 1, '{}', 1)", [u.userId, n, ph('mfc', n)]);
      await lock.query('COMMIT');
    } finally {
      lock.release();
    }
    await sweeping;
    // The top-up's transaction writes demand rows for unknown ids and the quota: never a head, never the feed.
    expect(await demandOf([k, miss, n])).toEqual([miss]);
    expect(await feedTop(u.userId)).toBe(top);
    expect(await knownRows(k, n)).toEqual([`${k} ${headFor(k)}`]);
    expect(ok(await u.getProducts({ refs: [phRef(n)] })).products.map((p) => p.headId)).toEqual([headFor(n)]);
    expect(await knownRows(n)).toEqual([`${n} ${headFor(n)}`]);
  }, 60_000);

  it('TOP-UP FAILURE: the pre-write fails: the member is still topped up, nothing is recorded, and the failure is counted', async () => {
    const [k, miss, k2] = [fresh(), fresh(), fresh()];
    const u = await candidates([k, miss]);
    await candidates([k2]);
    known.set(k, headFor(k));
    known.set(k2, headFor(k2));
    const lines: object[] = [];
    await db.admin.query('REVOKE INSERT, UPDATE ON mfc_known FROM coordinator');
    let counts;
    try {
      counts = await sweepDemand({ db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: { ...quietLog, warn: (o: object) => lines.push(o) }, day: () => '2041-05-02' });
    } finally {
      await db.admin.query('GRANT INSERT, UPDATE ON mfc_known TO coordinator');
    }
    expect(await demandOf([k, miss])).toEqual([miss]);
    expect(await quotaRows(u.userId)).toBe('1');
    expect(await knownRows(k)).toEqual([]);
    expect(counts).toMatchObject({ skipped: 0 });
    // Both members failed to record; the cause is logged once a sweep, with counts and never an id.
    expect(counts!.known_failed).toBeGreaterThanOrEqual(2);
    expect(lines.filter((l) => (l as { event?: string }).event === 'demand.topup.known_failed')).toHaveLength(1);
    expect(JSON.stringify(lines)).not.toContain(k);
  }, 60_000);

  it('TOP-UP, pre-write lands then its transaction fails (lock wait times out): the known row stays, nothing of the member is written', async () => {
    const [k, miss] = [fresh(), fresh()];
    const u = await candidates([k, miss]);
    known.set(k, headFor(k));
    const before = await memberRows(u.userId);
    const lock = await holdUserLock(u.userId);
    let counts;
    try {
      counts = await sweepDemand({ db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: quietLog, day: () => '2041-05-03', lockTimeoutMs: 300 });
    } finally {
      await lock.query('ROLLBACK');
      lock.release();
    }
    expect(counts.skipped).toBeGreaterThanOrEqual(1);
    expect(await knownRows(k)).toEqual([`${k} ${headFor(k)}`]);
    expect(await demandOf([k, miss])).toEqual([]);
    expect(await quotaRows(u.userId)).toBe('0');
    expect(await memberRows(u.userId)).toBe(before);
  }, 60_000);
});

describe('the answer\'s lookup pre-write: a race, a failure, and a failure after it', () => {
  /** A member with a pending figure item on ph(a), and the spine then learning a; nobody asked GetProducts. */
  async function itemOnPlaceholder() {
    const u = await SyncCaller.enrol(h);
    const a = fresh();
    const hit = fresh();
    known.set(hit, headFor(hit));
    ok(await u.importMfcExport({ csvText: mfcCsv([row(a, { score: '7/10' }), row(hit)]), exportDate: '2026-12-01' }));
    const { cursor } = await drain(u);
    ok(await u.push({ clientId: randomUUID(), events: [edit(u, `uf/${ph('mfc', a)}/score`, { score: 9 }, cursor)] }));
    await sleep(1_100);
    const second = ok(await u.importMfcExport({ csvText: mfcCsv([row(a, { score: '8/10' }), row(hit)]), exportDate: '2026-12-02' }));
    const item = second.review.flatMap((g) => g.items).find((i) => i.headId === ph('mfc', a))!;
    known.set(a, headFor(a));
    const { cursor: c2 } = await drain(u);
    return { u, a, item, c2, answer: () => edit(u, `res/mfc/${item.headId}`, { item: 'figure', rev: item.rev, choice: 'take' }, c2) };
  }

  it('ANSWER RACE: ph(a)\'s base committed between the lookup\'s pre-write (which skipped a) and the lock: the answer decides with R unrecorded but writes nothing naming R', async () => {
    const { u, a, answer } = await itemOnPlaceholder();
    const base = (await db.admin.query('DELETE FROM import_row_base WHERE user_id = $1 AND mfc_id = $2 RETURNING kind, count, fields, import_number', [u.userId, a])).rows[0] as {
      kind: string;
      count: number;
      fields: object;
      import_number: number;
    };
    const top = await feedTop(u.userId);
    const lock = await holdUserLock(u.userId);
    let pushing: ReturnType<SyncCaller['push']>;
    try {
      pushing = u.push({ clientId: randomUUID(), events: [answer()] });
      await lockWaited();
      await lock.query('INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number) VALUES ($1, $2, $3, $4, $5, $6, $7)', [
        u.userId,
        a,
        ph('mfc', a),
        base.kind,
        base.count,
        base.fields,
        base.import_number,
      ]);
      await lock.query('COMMIT');
    } finally {
      lock.release();
    }
    expect(outcomes(await pushing)).toEqual(['APPLIED']);
    expect(await knownRows(a)).toEqual([]);
    expect(await naming(u.userId, top, headFor(a))).toBe(0);
    // R reaches a device only through GetProducts, which records a first.
    expect(ok(await u.getProducts({ refs: [phRef(a)] })).products.map((p) => p.headId)).toEqual([headFor(a)]);
    expect(await knownRows(a)).toEqual([`${a} ${headFor(a)}`]);
  }, 60_000);

  it('ANSWER FAILURE: the lookup\'s pre-write fails: the answer is still decided with the spine\'s R, writes nothing naming R, and records nothing', async () => {
    const { u, a, answer } = await itemOnPlaceholder();
    const top = await feedTop(u.userId);
    const mark = appLog.mark();
    await db.admin.query('REVOKE INSERT, UPDATE ON mfc_known FROM coordinator');
    let res;
    try {
      res = await u.push({ clientId: randomUUID(), events: [answer()] });
    } finally {
      await db.admin.query('GRANT INSERT, UPDATE ON mfc_known TO coordinator');
    }
    expect(outcomes(res)).toEqual(['APPLIED']);
    expect(await knownRows(a)).toEqual([]);
    expect(await naming(u.userId, top, headFor(a))).toBe(0);
    // N7: the failure is logged by its cause, as the import and the top-up log theirs; never an id.
    const lines = appLog.raw.slice(mark).filter((l) => l.includes('answers.known_failed'));
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ level: 'warn', event: 'answers.known_failed', sqlstate: '42501' });
    expect(lines[0]).not.toContain(a);
    expect(lines[0]).not.toContain(u.userId);
  }, 60_000);

  it('ANSWER, pre-write lands then the Push\'s transaction fails (lock wait times out): the known row stays, nothing of the member is written', async () => {
    const { u, a, answer } = await itemOnPlaceholder();
    const before = await memberRows(u.userId);
    const lock = await holdUserLock(u.userId);
    let res;
    try {
      res = await u.push({ clientId: randomUUID(), events: [answer()] });
    } finally {
      await lock.query('ROLLBACK');
      lock.release();
    }
    expect(outcomes(res)).toBe('ERR unavailable');
    expect(await knownRows(a)).toEqual([`${a} ${headFor(a)}`]);
    expect(await memberRows(u.userId)).toBe(before);
  }, 60_000);
});

describe('D4 (CHAL2 P1): the spine down, an answer on a placeholder item is decided from what the coordinator knows', () => {
  it('one Push of [an unrelated note edit, KEEP on the ph item] is APPLIED whole, and the note is written', async () => {
    const u = await SyncCaller.enrol(h);
    const a = fresh();
    const hit = fresh();
    known.set(hit, headFor(hit));
    ok(await u.importMfcExport({ csvText: mfcCsv([row(a, { score: '7/10' }), row(hit)]), exportDate: '2026-12-01' }));
    const { cursor } = await drain(u);
    ok(await u.push({ clientId: randomUUID(), events: [edit(u, `uf/${ph('mfc', a)}/score`, { score: 9 }, cursor)] }));
    await sleep(1_100);
    const second = ok(await u.importMfcExport({ csvText: mfcCsv([row(a, { score: '8/10' }), row(hit)]), exportDate: '2026-12-02' }));
    const item = second.review.flatMap((g) => g.items).find((i) => i.facetKey.startsWith('imp/mfc/figure/'))!;
    expect(item.headId).toBe(ph('mfc', a));
    const { cursor: c2 } = await drain(u);
    down = true;
    let batched;
    try {
      batched = await u.push({
        clientId: randomUUID(),
        events: [edit(u, `uf/${headFor(hit)}/note`, { note: 'unrelated' }, c2), edit(u, `res/mfc/${item.headId}`, { item: 'figure', rev: item.rev, choice: 'keep' }, c2)],
      });
    } finally {
      down = false;
    }
    const all = fold((await drain(u)).events);
    expect(outcomes(batched)).toEqual(['APPLIED', 'APPLIED']);
    expect(payloadOf<{ note: string }>(all.get(`uf/${headFor(hit)}/note`))?.note).toBe('unrelated');
    expect(all.get(`imp/mfc/figure/${ph('mfc', a)}`)?.op).toBe(SyncOp.DELETE);
  }, 240_000);
});

describe('D5 (CHAL2 P2): the answers of one Push ask the spine once', () => {
  it('200 answer keys on placeholder heads the member never had: at most 1 spine call, all STALE', async () => {
    const u = await SyncCaller.enrol(h);
    const hit = fresh();
    known.set(hit, headFor(hit));
    ok(await u.importMfcExport({ csvText: mfcCsv([row(hit)]), exportDate: '2026-12-01' }));
    const { cursor } = await drain(u);
    const before = calls;
    const res = await u.push({
      clientId: randomUUID(),
      events: Array.from({ length: 200 }, (_, i) => edit(u, `res/mfc/${ph('mfc', String(70_000_000 + i))}`, { item: 'figure', rev: 'x', choice: 'keep' }, cursor)),
    });
    expect(calls - before).toBeLessThanOrEqual(1);
    expect([...new Set(outcomes(res))]).toEqual(['STALE']);
    expect(refsAsked.length).toBeGreaterThan(0);
  }, 240_000);
});

describe('D7: the daily top-up never looks up an id mfc_known holds, and records what it resolves', () => {
  it('two known ids are never asked; one the spine learned is asked once, recorded, and not asked the next day', async () => {
    const mine = [fresh(), fresh(), fresh(), fresh(), fresh(), fresh()];
    const u = await holder(mine);
    const [k1, k2, learned] = mine as [string, string, string];
    // The next days' candidates: the import's queue rows and its day are cleared (as if the quota had held them back).
    await db.admin.query('DELETE FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [mine]);
    await db.admin.query('DELETE FROM import_demand_quota WHERE user_id = $1', [u.userId]);
    for (const id of [k1, k2, learned]) known.set(id, headFor(id));
    // The device asked for k1 and k2: they are known.
    ok(await u.getProducts({ refs: [phRef(k1), phRef(k2)] }));
    expect(await knownRows(k1, k2)).toEqual([`${k1} ${headFor(k1)}`, `${k2} ${headFor(k2)}`]);
    const log = { info: () => {}, warn: () => {}, error: () => {} };
    const spineRead = new SpineReadClient(spine.baseUrl);
    const sweep = async (day: string) => {
      const from = refsAsked.length;
      await sweepDemand({ db: db.app, spineRead, log, day: () => day });
      return refsAsked.slice(from).filter((id) => mine.includes(id)).sort();
    };
    expect(await sweep('2041-03-01')).toEqual([...mine].filter((id) => id !== k1 && id !== k2).sort());
    expect(await knownRows(learned)).toEqual([`${learned} ${headFor(learned)}`]);
    // The three unknown ones were queued; the next day nothing of the member's is asked again.
    await db.admin.query('DELETE FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [mine]);
    expect(await sweep('2041-03-02')).toEqual(mine.slice(3).sort());
  }, 240_000);

  it('N7: a later lookup chunk failing keeps what the earlier chunks learned (the member is skipped, retried next sweep)', async () => {
    const mine = Array.from({ length: 520 }, () => fresh());
    const u = await holder(mine);
    await db.admin.query('DELETE FROM mfc_demand WHERE mfc_id = ANY($1::text[])', [mine]);
    await db.admin.query('DELETE FROM import_demand_quota WHERE user_id = $1', [u.userId]);
    const [k, late] = [mine[0]!, mine[510]!];
    known.set(k, headFor(k));
    downFor.add(late);
    let counts;
    try {
      counts = await sweepDemand({ db: db.app, spineRead: new SpineReadClient(spine.baseUrl), log: { info: () => {}, warn: () => {}, error: () => {} }, day: () => '2041-06-01' });
    } finally {
      downFor.delete(late);
    }
    expect(counts.skipped).toBeGreaterThanOrEqual(1);
    expect(await knownRows(k)).toEqual([`${k} ${headFor(k)}`]);
    expect((await db.admin.query('SELECT 1 FROM import_demand_quota WHERE user_id = $1', [u.userId])).rows).toEqual([]);
  }, 240_000);
});

describe('CHAL1 S2: a repeat leaves no trace on mfc_known (no row version, no row lock)', () => {
  const sys = async (ids: string[]) =>
    (await db.admin.query<{ r: string }>('SELECT mfc_id || \' \' || xmin || \' \' || xmax || \' \' || ctid AS r FROM mfc_known WHERE mfc_id = ANY($1::text[]) ORDER BY mfc_id', [ids])).rows.map(
      (x) => x.r,
    );

  it('repeats by the same member (GetProducts, (mfc,N), an import) and by another holder: xmin, xmax and ctid of every row unchanged, xmax 0', async () => {
    const ids = [fresh(), fresh(), fresh()];
    const a = await holder(ids);
    const b = await holder(ids.slice(0, 2));
    for (const id of ids) known.set(id, headFor(id));
    ok(await a.getProducts({ refs: ids.map(phRef) }));
    const first = await sys(ids);
    expect(first).toHaveLength(3);
    expect(first.every((r) => r.split(' ')[2] === '0')).toBe(true);
    ok(await a.getProducts({ refs: ids.map(phRef) }));
    ok(await a.getProducts({ refs: ids.map(mfcRef) }));
    ok(await b.getProducts({ refs: ids.slice(0, 2).map(phRef) }));
    await sleep(1_100);
    ok(await a.importMfcExport({ csvText: mfcCsv(ids.map((id) => row(id))), exportDate: '2026-12-03' }));
    expect(await sys(ids)).toEqual(first);
  }, 60_000);

  it('two members record the same new id at once: one row with the spine\'s head, both answered with the card', async () => {
    const n = fresh();
    const a = await holder([n]);
    const b = await holder([n]);
    known.set(n, headFor(n));
    const [ra, rb] = await Promise.all([a.getProducts({ refs: [phRef(n)] }), b.getProducts({ refs: [phRef(n)] })]);
    expect([ok(ra), ok(rb)].map((r) => r.products.map((p) => p.headId))).toEqual([[headFor(n)], [headFor(n)]]);
    expect(await knownRows(n)).toEqual([`${n} ${headFor(n)}`]);
  }, 60_000);
});

describe('CHAL1 N1: one definition of a placeholder head decides for the code and for 0013\'s CHECK', () => {
  it('a real head that merely starts fc1d0001- is recorded, answered and imported; a head in the placeholder format is dropped by the code and refused by the CHECK', async () => {
    const [a, b] = [fresh(), fresh()];
    const u = await holder([a, b]);
    const v4 = 'fc1d0001-1234-4abc-8def-0123456789ab';
    known.set(a, v4);
    known.set(b, headFor(b));
    const res = ok(await u.getProducts({ refs: [phRef(a), phRef(b)] }));
    expect(res.products.map((p) => p.headId).sort()).toEqual([v4, headFor(b)].sort());
    expect(await knownRows(a, b)).toEqual([`${a} ${v4}`, `${b} ${headFor(b)}`].sort());
    await sleep(1_100);
    ok(await u.importMfcExport({ csvText: mfcCsv([row(a), row(b)]), exportDate: '2026-12-02' }));
    known.delete(a);
    // The other way: a head in the placeholder format (not a canonical id) is never recorded, and the CHECK refuses it.
    const phShaped = 'fc1d0001-0000-8000-8000-000000000000';
    expect(await recordKnown(db.app, u.userId, [[a, phShaped]])).toBe(0);
    await expect(db.app.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', [fresh(), phShaped])).rejects.toMatchObject({ code: '23514' });
    await expect(db.app.query('INSERT INTO mfc_known (mfc_id, head_id) VALUES ($1, $2)', [fresh(), ph('mfc', '5')])).rejects.toMatchObject({ code: '23514' });
    // The CHECK is the code's own pattern.
    const def = (await db.admin.query<{ d: string }>("SELECT pg_get_constraintdef(oid) AS d FROM pg_constraint WHERE conname = 'mfc_known_head_real'")).rows[0]!.d;
    expect(def).toContain(PH_FORMAT.source);
  }, 60_000);
});
