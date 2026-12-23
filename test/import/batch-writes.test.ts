// IMPORT-FILL U3-2: the import's set-based writes (src/sync/store.ts applyEvents) seen from outside.
// B2: an import of more events than one applyEvents statement writes is still ONE transaction on the
// feed: opened once, and Delta marks only its last event, the marker, with commit_cursor. A list whose
// rows repeat the same figure imports in one go. A Push that holds the member's lock first is applied,
// and the import that waited for it then leaves the member's label alone (B3). Real app, real migrated
// Postgres, fake SpineRead. Never prod.
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { create } from '@bufbuild/protobuf';
import { PushOutcome, SyncOp, canonicalVersion, type SyncEvent } from '@figurecollecting/fc-api-contract';
import { GetProductsResponseSchema } from '@figurecollecting/ingest-contract/read';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ph } from '../../src/import/placeholder.js';
import { SpineReadClient } from '../../src/spine/spineReadClient.js';
import { APPLY_CHUNK } from '../../src/sync/store.js';
import { startFakeSpineRead, type FakeSpineRead } from '../helpers/fakeSpineRead.js';
import { lockTried } from '../helpers/lockTries.js';
import { DISPLAY, ok, startSyncApp, SyncCaller, type SyncApp } from '../helpers/syncClient.js';
import { startSyncDatabase, type SyncDatabase } from '../helpers/syncDatabase.js';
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
/** Ids the fake spine knows; `sameAs` answers one id with another id's head. Every other id is unknown. */
const known = new Set<string>();
const sameAs = new Map<string, string>();

beforeAll(async () => {
  db = await startSyncDatabase();
  spine = await startFakeSpineRead({
    keys: new Map(),
    respondProducts: ({ request }) => {
      const ids = request.refs.map((r) => (r.ref.case === 'sourceItem' ? r.ref.value.nativeId : ''));
      const byHead = new Map<string, string[]>();
      for (const id of ids.filter((i) => known.has(i))) {
        const head = headFor(sameAs.get(id) ?? id);
        byHead.set(head, [...(byHead.get(head) ?? []), id]);
      }
      return create(GetProductsResponseSchema, {
        productsJson: JSON.stringify({
          products: [...byHead].map(([productId, as]) => ({ productId, requestedAs: as.map((nativeId) => ({ sourceItem: { site: 'mfc', nativeId } })) })),
          unresolved: ids.filter((i) => !known.has(i)).map((nativeId) => ({ sourceItem: { site: 'mfc', nativeId } })),
          coverage: {},
        }),
        nextPageToken: '',
      });
    },
  });
  h = await startSyncApp(db.app, undefined, undefined, undefined, { import: { db: db.app, spineRead: new SpineReadClient(spine.baseUrl), occIdKey: KEY } });
}, 240_000);

afterAll(async () => {
  await h?.close();
  await spine?.close();
  await db?.close();
});

const row = (id: string, status: FixtureRow['status'], extra: Partial<FixtureRow> = {}): FixtureRow => ({
  id,
  status,
  count: '1',
  score: '',
  wishability: '0',
  note: '',
  ...extra,
});

async function drain(c: SyncCaller, cursor = ''): Promise<{ events: SyncEvent[]; cursor: string }> {
  const events: SyncEvent[] = [];
  for (;;) {
    const page = ok(await c.delta({ cursor, limit: 1000 }));
    events.push(...page.events);
    cursor = page.nextCursor;
    if (!page.hasMore) return { events, cursor };
  }
}

/** Every facet_state row of the member differs from its key's newest feed event in nothing. */
async function stateIsLastEvent(userId: string): Promise<number> {
  const { rows } = await db.admin.query<{ n: number; bad: number }>(
    `SELECT count(*)::integer AS n,
            count(*) FILTER (WHERE s.seq IS DISTINCT FROM f.seq OR s.version IS DISTINCT FROM f.version
                               OR s.op IS DISTINCT FROM f.op OR s.payload IS DISTINCT FROM f.payload)::integer AS bad
       FROM facet_state s
       LEFT JOIN LATERAL (SELECT seq, version, op, payload FROM feed_event e
                           WHERE e.user_id = s.user_id AND e.facet_key = s.facet_key ORDER BY seq DESC LIMIT 1) f ON true
      WHERE s.user_id = $1`,
    [userId],
  );
  expect(rows[0]!.bad, 'facet_state rows that are not their key\'s last feed event').toBe(0);
  return rows[0]!.n;
}

/** The lock lockUser takes for a member (src/sync/store.ts), held by an admin session in tests. */
const LOCK = 'pg_advisory_lock(1937337955, hashtext($1))';

async function waiters(): Promise<number> {
  const { rows } = await db.admin.query<{ n: number }>("SELECT count(*)::integer AS n FROM pg_locks WHERE locktype = 'advisory' AND NOT granted");
  return rows[0]!.n;
}

describe('U3-2: the import\'s set-based writes, from outside', () => {
  it('B2: an import of more events than one statement writes is one transaction: opened once, commit_cursor on the marker only', async () => {
    const a = await SyncCaller.enrol(h);
    const b = await SyncCaller.sibling(h, a);
    const before = await drain(b);
    // 1,500 new figures, every one a placeholder with a label: well over APPLY_CHUNK events.
    const rows = Array.from({ length: 1_500 }, (_, i) => row(String(51_000_000 + i), i % 3 === 0 ? 'Wished' : 'Owned', { score: i % 4 === 0 ? '7/10' : '' }));
    const res = ok(await a.importMfcExport({ csvText: mfcCsv(rows), exportDate: '2026-12-01' }));
    expect(res.added).toBe(1_500);
    expect(res.facetsWritten).toBeGreaterThan(APPLY_CHUNK);

    const after = await drain(b, before.cursor);
    expect(after.events).toHaveLength(res.facetsWritten);
    const committing = after.events.map((e, i) => [i, e.commitCursor] as const).filter(([, c]) => c !== '');
    expect(committing).toEqual([[after.events.length - 1, after.cursor]]);
    expect(after.events.at(-1)!.facetKey).toBe('imp/mfc/import');
    const opens = await db.admin.query<{ n: number }>('SELECT count(*)::integer AS n FROM feed_event WHERE user_id = $1 AND opens_txn', [a.userId]);
    expect(opens.rows[0]!.n).toBe(1);
    expect(await stateIsLastEvent(a.userId)).toBe(res.facetsWritten);
  }, 120_000);

  it('a list whose rows repeat the same figure: the same id on three lines, two ids of one figure, new and known, imports in one go', async () => {
    const a = await SyncCaller.enrol(h);
    const [p, q, r, s] = ['52000001', '52000002', '52000003', '52000004'];
    // q and r are one figure to the spine; p and s are unknown, so placeholders.
    known.add(q!).add(r!);
    sameAs.set(r!, q!);
    const rows = [
      row(p!, 'Owned', { count: '2', note: 'first' }),
      row(q!, 'Owned', { score: '9/10' }),
      row(p!, 'Wished', { wishability: '3' }),
      row(r!, 'Ordered', { count: '2' }),
      row(s!, 'Owned'),
      row(p!, 'Owned', { count: '5' }),
      row(s!, 'Owned', { note: 'again' }),
      ...Array.from({ length: 200 }, (_, i) => row(String(52_100_000 + i), 'Owned')),
    ];
    const res = ok(await a.importMfcExport({ csvText: mfcCsv(rows), exportDate: '2026-12-01' }));
    // The first line of an id counts; its repeats are reported, not imported.
    expect(res.unresolved.map((u) => [u.mfcId, u.reason])).toEqual([
      [p, 'duplicate_id'],
      [p, 'duplicate_id'],
      [s, 'duplicate_id'],
    ]);
    // Rows added: p, q, r, s and the 200; copies: p 2, q 1 and r 2 on one figure, s 1, the 200.
    expect(res).toMatchObject({ added: 204, occurrencesAdded: 206 });
    // The figure of q and r is written under its head, each key once: a figure listed twice.
    const figures = await db.admin.query<{ n: number }>(
      `SELECT count(DISTINCT facet_key)::integer AS n FROM feed_event WHERE user_id = $1 AND facet_key LIKE $2`,
      [a.userId, `uf/${headFor(q!)}/%`],
    );
    expect(figures.rows[0]!.n).toBeGreaterThan(0);
    const dupes = await db.admin.query<{ n: number }>(
      'SELECT count(*)::integer AS n FROM (SELECT facet_key FROM feed_event WHERE user_id = $1 GROUP BY 1 HAVING count(*) > 1) d',
      [a.userId],
    );
    expect(dupes.rows[0]!.n).toBe(0);
    expect(await stateIsLastEvent(a.userId)).toBe(res.facetsWritten);
    const placed = await db.admin.query<{ head_id: string; count: number }>(
      'SELECT head_id::text, count FROM import_row_base WHERE user_id = $1 AND mfc_id = ANY($2::text[]) ORDER BY mfc_id',
      [a.userId, [p, q, r, s]],
    );
    expect(placed.rows).toEqual([
      { head_id: ph('mfc', p!), count: 2 },
      { head_id: headFor(q!), count: 1 },
      { head_id: headFor(q!), count: 2 },
      { head_id: ph('mfc', s!), count: 1 },
    ]);
  }, 120_000);

  it('race, the Push first: a Push that holds the lock before the import is applied, and the import then leaves the member\'s label alone (B3)', async () => {
    const a = await SyncCaller.enrol(h);
    const b = await SyncCaller.sibling(h, a);
    const id = '53000001';
    const label = `uf/${ph('mfc', id)}/label`;
    const rows = [row(id, 'Owned'), ...Array.from({ length: 300 }, (_, i) => row(String(53_100_000 + i), 'Owned'))];
    const { cursor } = await drain(b);
    const hold = await db.admin.connect();
    try {
      await hold.query(`SELECT ${LOCK}`, [a.userId]);
      const pushing = b.push({
        clientId: randomUUID(),
        events: [{ facetKey: label, version: canonicalVersion({ instant: new Date(), counter: 0, deviceId: b.deviceId }), op: SyncOp.UPSERT, payload: JSON.stringify({ name: 'Mine', ...DISPLAY }), basis: cursor }],
      });
      for (let i = 0; i < 400 && (await waiters()) < 1; i += 1) await new Promise((r) => setTimeout(r, 5));
      const importing = a.importMfcExport({ csvText: mfcCsv(rows), exportDate: '2026-12-01' });
      // The Push queues for the lock; the import is turned away and tries again.
      await lockTried(db.admin, hold);
      expect(await waiters()).toBe(1);
      await hold.query('SELECT pg_advisory_unlock(1937337955, hashtext($1))', [a.userId]);
      const [pushed, imported] = await Promise.all([pushing, importing]);
      expect(ok(pushed).results.map((r) => r.outcome)).toEqual([PushOutcome.APPLIED]);
      const res = ok(imported);
      expect(res.added).toBe(301);
      // The Push committed first: its event is below the import's, and the import wrote no label over it.
      const events = await db.admin.query<{ facet_key: string; payload: string; opens_txn: boolean }>(
        'SELECT facet_key, payload, opens_txn FROM feed_event WHERE user_id = $1 ORDER BY seq',
        [a.userId],
      );
      expect(events.rows[0]).toMatchObject({ facet_key: label, opens_txn: true });
      expect(events.rows.filter((e) => e.facet_key === label).map((e) => JSON.parse(e.payload) as object)).toEqual([{ name: 'Mine', ...DISPLAY }]);
      expect(events.rows.filter((e) => e.facet_key.endsWith('/label'))).toHaveLength(301);
      expect(events.rows.filter((e) => e.opens_txn)).toHaveLength(2);
      expect(await stateIsLastEvent(a.userId)).toBe(res.facetsWritten + 1);
    } finally {
      await hold.query('SELECT pg_advisory_unlock_all()');
      hold.release();
    }
  }, 120_000);
});
