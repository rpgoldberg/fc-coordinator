// SQL over migrations/0003_sync.sql, 0004_sync_transactions.sql and 0010_account_pref_retention.sql. Each function runs on the
// client it is handed, so Push can hold one transaction across them. Versions are ordered by the contract's compareVersion in
// this process, never by SQL < or > (a locale collation is not bytewise).
import { ACCOUNT_PREFS, accountPrefKey, canonicalInstant, compareVersion, parseVersion } from '@figurecollecting/fc-api-contract';
import { batches, inSlices, type Steps } from '../platform/slices.js';

/** sync.proto rule 6 RETENTION: the keys whose replaced value the server erases (pref/theme, pref/case, pref/recents). */
export const ERASED_WHEN_REPLACED: ReadonlySet<string> = new Set(ACCOUNT_PREFS.map(accountPrefKey));

export interface SqlClient {
  query<R>(text: string, values?: readonly unknown[]): Promise<{ rows: R[] }>;
}

export interface TxClient extends SqlClient {
  /** Pass an error to discard a connection whose state is unknown. */
  release(err?: Error | boolean): void;
}

export interface SyncPool extends SqlClient {
  connect(): Promise<TxClient>;
}

export type FacetOp = 'upsert' | 'delete';

export interface Facet {
  facetKey: string;
  version: string;
  op: FacetOp;
  /** JSON text exactly as pushed; '' for a tombstone. */
  payload: string;
}

export interface FeedEvent extends Facet {
  seq: bigint;
  /** The last event of its server transaction (sync.proto rule 7): Delta gives it commit_cursor. */
  commits: boolean;
}

interface FacetRow {
  facet_key: string;
  version: string;
  op: FacetOp;
  payload: string;
}

const toFacet = (row: FacetRow): Facet => ({
  facetKey: row.facet_key,
  version: row.version,
  op: row.op,
  payload: row.payload,
});

/**
 * One server transaction's writes to one user's feed (sync.proto rule 7): its first event opens
 * it (feed_event.opens_txn) and Delta marks its last. Its writer holds lockUser, so its events
 * are consecutive in the user's feed. One per Push; the import takes one the same way.
 */
export class FeedTransaction {
  private opened = false;

  /** Whether the event about to be written opens this transaction: only the first one does. */
  opens(): boolean {
    const first = !this.opened;
    this.opened = true;
    return first;
  }
}

/** 'sync' in ASCII. The two-int key space never meets migrate.sh's single-bigint lock. */
const LOCK_NAMESPACE = 0x73796e63;

/** Run `fn` in one transaction on one connection. */
export async function transaction<T>(pool: SyncPool, fn: (tx: TxClient) => Promise<T>): Promise<T> {
  const tx = await pool.connect();
  let broken: Error | undefined;
  try {
    await tx.query('BEGIN');
    const value = await fn(tx);
    await tx.query('COMMIT');
    return value;
  } catch (err) {
    try {
      await tx.query('ROLLBACK');
    } catch (rollbackError) {
      broken = rollbackError as Error;
    }
    throw err;
  } finally {
    tx.release(broken);
  }
}

/** Bound every lock wait in this transaction; past it Postgres raises 55P03 (lock_not_available). */
export async function boundLockWaits(tx: SqlClient, ms: number): Promise<void> {
  await tx.query("SELECT set_config('lock_timeout', $1, true)", [`${ms}ms`]);
}

/** SQLSTATE lock_not_available: a wait passed boundLockWaits. */
export const LOCK_NOT_AVAILABLE = '55P03';

/**
 * Serialise every writer of one user's feed until commit. seq is taken inside this lock, so per
 * user seq order is commit order and a Delta reader cannot pass a seq that commits later.
 */
export async function lockUser(tx: SqlClient, userId: string): Promise<void> {
  await tx.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [LOCK_NAMESPACE, userId]);
}

/** lockUser without waiting: whether the lock was free, and is now this transaction's. */
export async function tryLockUser(tx: SqlClient, userId: string): Promise<boolean> {
  const { rows } = await tx.query<{ got: boolean }>('SELECT pg_try_advisory_xact_lock($1, hashtext($2)) AS got', [LOCK_NAMESPACE, userId]);
  return rows[0]!.got;
}

/** The Postgres clock as a canonical bare instant, and in epoch microseconds. */
export async function serverNow(db: SqlClient): Promise<{ iso: string; micros: bigint }> {
  // to_json renders ISO 8601 whatever the session DateStyle.
  const { rows } = await db.query<{ now: string }>("SELECT to_json(clock_timestamp()) #>> '{}' AS now");
  const iso = canonicalInstant(rows[0]!.now);
  return { iso, micros: parseVersion(iso)!.micros };
}

export async function readFacet(db: SqlClient, userId: string, facetKey: string, forUpdate = false): Promise<Facet | undefined> {
  const { rows } = await db.query<FacetRow>(
    `SELECT facet_key, version, op, payload FROM facet_state WHERE user_id = $1 AND facet_key = $2${forUpdate ? ' FOR UPDATE' : ''}`,
    [userId, facetKey],
  );
  return rows[0] === undefined ? undefined : toFacet(rows[0]);
}

/**
 * The one place a pushed version meets the stored one. The caller holds lockUser in a
 * transaction, and writes every event of it in `feed`. Last writer wins per facet: equal or
 * older is not applied.
 */
export async function applyEvent(
  tx: SqlClient,
  userId: string,
  event: Facet,
  feed: FeedTransaction,
): Promise<{ applied: boolean; current: Facet }> {
  const stored = await readFacet(tx, userId, event.facetKey, true);
  if (stored !== undefined && compareVersion(event.version, stored.version) <= 0) {
    return { applied: false, current: stored };
  }
  // RETENTION (0010): the event about to be replaced, when it holds an account preference's value.
  const replaced =
    stored?.op === 'upsert' && ERASED_WHEN_REPLACED.has(event.facetKey)
      ? (await tx.query<{ seq: string }>('SELECT seq FROM facet_state WHERE user_id = $1 AND facet_key = $2', [userId, event.facetKey])).rows[0]!.seq
      : undefined;
  await tx.query(
    `WITH fed AS (
       INSERT INTO feed_event (user_id, facet_key, version, op, payload, opens_txn)
       VALUES ($1, $2, $3, $4, $5, $6)
       RETURNING seq, user_id, facet_key, version, op, payload
     )
     INSERT INTO facet_state (user_id, facet_key, version, op, payload, seq)
     SELECT user_id, facet_key, version, op, payload, seq FROM fed
     ON CONFLICT (user_id, facet_key) DO UPDATE
       SET version = EXCLUDED.version, op = EXCLUDED.op, payload = EXCLUDED.payload, seq = EXCLUDED.seq`,
    [userId, event.facetKey, event.version, event.op, event.payload, feed.opens()],
  );
  // The replaced value becomes a tombstone at its own version, in place.
  if (replaced !== undefined) await tx.query('SELECT erase_replaced_account_pref($1, $2, $3)', [userId, event.facetKey, replaced]);
  return { applied: true, current: event };
}

/**
 * The most events one applyEvents statement writes: bounds a statement's memory at any import size, and
 * how long writing out its parameters holds up every other request.
 */
export const APPLY_CHUNK = 2_500;
/** The most keys one applyEvents statement reads, for the same reasons. */
const READ_CHUNK = 10_000;

const bySeq = (a: bigint, b: bigint): number => (a < b ? -1 : a > b ? 1 : 0);

/** The keys of the events, once each; refuses an account preference. Pauses after each event. */
function* distinctKeys(events: readonly Facet[]): Steps<Set<string>> {
  const keys = new Set<string>();
  for (const e of events) {
    yield;
    if (ERASED_WHEN_REPLACED.has(e.facetKey)) throw new Error('applyEvents does not write an account preference: use applyEvent');
    keys.add(e.facetKey);
  }
  return keys;
}

/**
 * The events that win over what is `stored` (and over an earlier one of the batch), in order, and
 * whether each is its key's last: facet_state takes that one only, once (a key twice in one
 * statement would be 21000). Pauses after each event.
 */
function* newerThan(stored: Map<string, string>, events: readonly Facet[]): Steps<{ written: Facet[]; final: boolean[] }> {
  const written: Facet[] = [];
  const last = new Map<string, number>();
  for (const e of events) {
    yield;
    const current = stored.get(e.facetKey);
    if (current !== undefined && compareVersion(e.version, current) <= 0) continue;
    stored.set(e.facetKey, e.version);
    last.set(e.facetKey, written.length);
    written.push(e);
  }
  return { written, final: written.map((e, i) => last.get(e.facetKey) === i) };
}

/**
 * applyEvent for many events of one server transaction, set-based (IMPORT-FILL U3-2): the same feed
 * events, in the same order, and the same facet_state as calling applyEvent for each in turn, in a
 * few statements instead of two per event. The caller holds lockUser.
 * - Every key read FOR UPDATE first; last writer wins in memory, in the given order, so a key
 *   repeated in the batch is written again only when the repeat is newer, as the loop would.
 * - seq: numbers taken from feed_event_seq and handed out sorted, in the given order. Never left to
 *   the order an INSERT ... SELECT happens to evaluate nextval in, which Postgres does not promise.
 * - opens_txn: on the first event written, only if it is the first of `feed`, as applyEvent.
 * - An account preference (ERASED_WHEN_REPLACED) is refused: its replaced value is erased, which only
 *   applyEvent does.
 * Returns how many events were written.
 */
export async function applyEvents(tx: SqlClient, userId: string, events: readonly Facet[], feed: FeedTransaction, chunk = APPLY_CHUNK): Promise<number> {
  if (events.length === 0) return 0;
  const stored = new Map<string, string>();
  for (const keys of batches([...(await inSlices(distinctKeys(events)))], READ_CHUNK)) {
    const { rows } = await tx.query<{ facet_key: string; version: string }>(
      'SELECT facet_key, version FROM facet_state WHERE user_id = $1 AND facet_key = ANY($2::text[]) FOR UPDATE',
      [userId, keys],
    );
    for (const r of rows) stored.set(r.facet_key, r.version);
  }
  const { written, final } = await inSlices(newerThan(stored, events));
  if (written.length === 0) return 0;
  // Each statement's numbers are all above the last one's, so the parts sorted are the whole sorted.
  const seqs: string[] = [];
  for (const part of batches(written, READ_CHUNK)) {
    const { rows } = await tx.query<{ seq: string }>("SELECT nextval('feed_event_seq')::text AS seq FROM generate_series(1, $1::integer)", [part.length]);
    for (const seq of rows.map((r) => BigInt(r.seq)).sort(bySeq)) seqs.push(String(seq));
  }
  const opens = written.map((_, i) => i === 0 && feed.opens());
  // One statement a chunk writes its feed events and the state of the keys whose last event it holds,
  // so each payload crosses the wire once. The state's reference to its event is checked at the end of
  // the statement, after the CTE's insert, as in applyEvent.
  for (let at = 0; at < written.length; at += chunk) {
    const part = written.slice(at, at + chunk);
    await tx.query(
      `WITH e AS (
         SELECT * FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::boolean[], $8::boolean[])
           AS e(seq, facet_key, version, op, payload, opens_txn, final)
       ), fed AS (
         INSERT INTO feed_event (seq, user_id, facet_key, version, op, payload, opens_txn)
         SELECT e.seq, $1, e.facet_key, e.version, e.op, e.payload, e.opens_txn FROM e
       )
       INSERT INTO facet_state (user_id, facet_key, version, op, payload, seq)
       SELECT $1, e.facet_key, e.version, e.op, e.payload, e.seq FROM e WHERE e.final
       ON CONFLICT (user_id, facet_key) DO UPDATE
         SET version = EXCLUDED.version, op = EXCLUDED.op, payload = EXCLUDED.payload, seq = EXCLUDED.seq`,
      [
        userId,
        seqs.slice(at, at + chunk),
        part.map((e) => e.facetKey),
        part.map((e) => e.version),
        part.map((e) => e.op),
        part.map((e) => e.payload),
        opens.slice(at, at + chunk),
        final.slice(at, at + chunk),
      ],
    );
  }
  return written.length;
}

/** An edit a Push answered HELD (import.proto HELD): kept, not applied, with its basis. */
export interface HeldEdit extends Facet {
  clientId: string;
  /** Its place in the Push. */
  ordinal: number;
  basisSeq: bigint;
}

/** Keep a held edit. The caller holds lockUser in the Push transaction. */
export async function keepHeld(tx: SqlClient, userId: string, edit: HeldEdit): Promise<void> {
  await tx.query(
    `INSERT INTO held_edit (user_id, client_id, ordinal, facet_key, version, op, payload, basis_seq)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [userId, edit.clientId, edit.ordinal, edit.facetKey, edit.version, edit.op, edit.payload, edit.basisSeq.toString()],
  );
}

/**
 * One page of a user's feed after `afterSeq`, in seq order. An event commits its transaction when
 * the user's next event opens one, or when there is no next event: one statement reads one
 * snapshot, and a transaction is in it whole or not at all. The extra row read for has_more is
 * that next event for the page's last.
 */
export async function readFeed(
  db: SqlClient,
  userId: string,
  afterSeq: bigint,
  limit: number,
): Promise<{ events: FeedEvent[]; hasMore: boolean }> {
  const { rows } = await db.query<FacetRow & { seq: string; opens_txn: boolean }>(
    `SELECT seq, facet_key, version, op, payload, opens_txn FROM feed_event
      WHERE user_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`,
    [userId, afterSeq.toString(), limit + 1],
  );
  return {
    events: rows.slice(0, limit).map((row, i) => ({
      ...toFacet(row),
      seq: BigInt(row.seq),
      commits: rows[i + 1]?.opens_txn ?? true,
    })),
    hasMore: rows.length > limit,
  };
}

/** The seq of a user's newest feed event; 0 for an empty feed. */
export async function feedHead(db: SqlClient, userId: string): Promise<bigint> {
  const { rows } = await db.query<{ head: string }>(
    'SELECT coalesce(max(seq), 0) AS head FROM feed_event WHERE user_id = $1',
    [userId],
  );
  return BigInt(rows[0]!.head);
}

/** The newest seq this database has issued to anyone; a cursor past it was never ours. */
export async function issuedHead(db: SqlClient): Promise<bigint> {
  const { rows } = await db.query<{ head: string }>(
    'SELECT CASE WHEN is_called THEN last_value ELSE 0 END AS head FROM feed_event_seq',
  );
  return BigInt(rows[0]!.head);
}

export async function recordCursor(
  db: SqlClient,
  userId: string,
  deviceId: string,
  ackedSeq: bigint,
  deliveredSeq: bigint,
): Promise<void> {
  await db.query(
    `INSERT INTO feed_cursor (user_id, device_id, acked_seq, delivered_seq) VALUES ($1, $2, $3, $4)
     ON CONFLICT (user_id, device_id) DO UPDATE
       SET acked_seq = EXCLUDED.acked_seq, delivered_seq = EXCLUDED.delivered_seq, updated_at = now()
     WHERE feed_cursor.delivered_seq IS DISTINCT FROM EXCLUDED.delivered_seq OR feed_cursor.acked_seq IS DISTINCT FROM EXCLUDED.acked_seq`,
    [userId, deviceId, ackedSeq.toString(), deliveredSeq.toString()],
  );
}

export async function readReceipt(
  tx: SqlClient,
  userId: string,
  clientId: string,
): Promise<{ requestSha256: Buffer; outcomes: Buffer } | undefined> {
  const { rows } = await tx.query<{ request_sha256: Buffer; outcomes: Buffer }>(
    'SELECT request_sha256, outcomes FROM mutation_receipt WHERE user_id = $1 AND client_id = $2',
    [userId, clientId],
  );
  const row = rows[0];
  return row === undefined ? undefined : { requestSha256: row.request_sha256, outcomes: row.outcomes };
}

export async function writeReceipt(
  tx: SqlClient,
  userId: string,
  clientId: string,
  requestSha256: Buffer,
  outcomes: Buffer,
): Promise<void> {
  await tx.query(
    'INSERT INTO mutation_receipt (user_id, client_id, request_sha256, outcomes) VALUES ($1, $2, $3, $4)',
    [userId, clientId, requestSha256, outcomes],
  );
}
