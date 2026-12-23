// SQL over migrations/0005_import.sql and 0006_import_reimport.sql, run inside the import's or the
// Push's transaction under lockUser.
import { batches, each, inSlices } from '../platform/slices.js';
import type { Facet, SqlClient } from '../sync/store.js';
import { PH_HIGH, PH_LOW } from './placeholder.js';
import type { Comps, CopyBase, FigureItem, ImportState, KeptCopy, Row } from './plan.js';
import type { CopyLinks } from './portion.js';
import type { FrameBefore } from './replay.js';
import type { Field } from './rows.js';

interface FacetRow {
  facet_key: string;
  version: string;
  op: 'upsert' | 'delete';
  payload: string;
}

type RowBaseRow = { mfc_id: string; head_id: string; kind: Row['kind']; count: number; fields: Row['fields'] };
type CopyBaseRow = { occ_id: string; head_id: string; kind: CopyBase['kind']; import_removed: boolean };
type FieldBaseRow = { head_id: string; field: Field; value: number | string | null };
type ItemRow = { head_id: string; rev: string; raised_import: number; side: string; comps: Comps };
type KeptRow = { occ_id: string; head_id: string; kind: KeptCopy['kind'] };

/** An ImportState while its rows come in. */
class Assembly implements ImportState {
  readonly facets = new Map<string, Facet>();
  readonly rowBases = new Map<string, Row>();
  readonly copyBases = new Map<string, CopyBase>();
  readonly fieldBases = new Map<string, Map<Field, number | string | null>>();
  readonly items = new Map<string, FigureItem>();
  readonly kept = new Map<string, KeptCopy>();

  addFacet(r: FacetRow): void {
    this.facets.set(r.facet_key, { facetKey: r.facet_key, version: r.version, op: r.op, payload: r.payload });
  }

  addRowBase(r: RowBaseRow): void {
    this.rowBases.set(r.mfc_id, { id: r.mfc_id, head: r.head_id, kind: r.kind, count: r.count, fields: r.fields });
  }

  addCopyBase(r: CopyBaseRow): void {
    this.copyBases.set(r.occ_id, { head: r.head_id, kind: r.kind, removed: r.import_removed });
  }

  addFieldBase(r: FieldBaseRow): void {
    this.fieldBases.set(r.head_id, (this.fieldBases.get(r.head_id) ?? new Map<Field, number | string | null>()).set(r.field, r.value));
  }

  addItem(r: ItemRow): void {
    this.items.set(r.head_id, { head: r.head_id, rev: r.rev, raised: r.raised_import, side: r.side, comps: r.comps });
  }

  addKept(r: KeptRow): void {
    this.kept.set(r.occ_id, { head: r.head_id, kind: r.kind });
  }
}

const ROW_BASES = 'SELECT mfc_id, head_id, kind, count, fields FROM import_row_base WHERE user_id = $1';
const COPY_BASES = 'SELECT occ_id, head_id, kind, import_removed FROM import_copy_base WHERE user_id = $1';
const FIELD_BASES = 'SELECT head_id, field, value FROM import_field_base WHERE user_id = $1';
const ITEMS = 'SELECT head_id, rev, raised_import, side, comps FROM import_figure_item WHERE user_id = $1';
const KEPT = 'SELECT occ_id, head_id, kind FROM import_kept_copy WHERE user_id = $1';

const FACETS = 'SELECT facet_key, version, op, payload FROM facet_state WHERE user_id = $1 AND facet_key = ANY($2::text[])';

const occKeys = (occ: string): string[] => ['head', 'status', 'origin', 'collection'].map((f) => `occ/${occ}/${f}`);
/** A figure's values and pending item. */
const figureKeys = (S: string): string[] => [...['score', 'note', 'wishability'].map((f) => `uf/${S}/${f}`), `imp/mfc/figure/${S}`];
const changeKey = (S: string): string => `imp/mfc/change/${S}`;
/** An import replaces change entries and never reads one: whether each is there, and its version. */
const CHANGES = "SELECT facet_key, version, op, '' AS payload FROM facet_state WHERE user_id = $1 AND facet_key = ANY($2::text[])";


/** The rows of the member's last import, by MFC id: the figures it may have to take back. */
export async function readRowBases(tx: SqlClient, userId: string): Promise<Map<string, Row>> {
  const st = new Assembly();
  const { rows } = await tx.query<RowBaseRow>(ROW_BASES, [userId]);
  await inSlices(each(rows, (r) => st.addRowBase(r)));
  return st.rowBases;
}

/** Heads, ids, copies or facet keys one statement names: its parameters are written out, and its rows parsed, in one go. */
const READ_BATCH = 10_000;

/** `sql` for each batch of `values`, each row given to `add`; a value may stand for several facet keys. */
async function batched<R extends object>(tx: SqlClient, userId: string, sql: string, values: Iterable<string>, add: (row: R) => void, keysOf = (value: string): string[] => [value]): Promise<void> {
  const keys = keysOf('').length;
  for (const some of batches(values, READ_BATCH, () => keys)) {
    const { rows } = await tx.query<R>(sql, [userId, some.flatMap((value) => keysOf(value))]);
    await inSlices(each(rows, add));
  }
}

/**
 * Every copy on record whose head or base is one of `heads` or whose origin is a row of `ids` (as
 * figureOccs finds those of one figure), and which of them it names. Undefined past `most` copies.
 */
export async function readCopyLinks(tx: SqlClient, userId: string, heads: ReadonlySet<string>, ids: ReadonlySet<string>, most: number): Promise<Map<string, CopyLinks> | undefined> {
  const out = new Map<string, CopyLinks>();
  const of = (occ: string): CopyLinks => {
    let links = out.get(occ);
    if (links === undefined) out.set(occ, (links = { heads: [] }));
    return links;
  };
  type Via = { occ: string; via: string };
  for (const [sql, values, add] of [
    [`SELECT split_part(facet_key, '/', 2) AS occ, occ_head AS via FROM facet_state WHERE user_id = $1 AND occ_head = ANY($2::text[])`, heads, (r: Via) => of(r.occ).heads.push(r.via)],
    [`SELECT split_part(facet_key, '/', 2) AS occ, occ_origin AS via FROM facet_state WHERE user_id = $1 AND occ_origin = ANY($2::text[])`, ids, (r: Via) => (of(r.occ).origin = r.via)],
    ['SELECT occ_id::text AS occ, head_id::text AS via FROM import_copy_base WHERE user_id = $1 AND head_id = ANY($2::uuid[])', heads, (r: Via) => of(r.occ).heads.push(r.via)],
  ] as const) {
    // Batch by batch, none answering more than decides it: one row id may stand for a hundred copies.
    for (const some of batches(values, READ_BATCH)) {
      await batched<Via>(tx, userId, `${sql} LIMIT ${most + 1}`, some, add);
      if (out.size > most) return undefined;
    }
  }
  return out;
}

/** Those of `heads` the member holds a value, an item, a change entry or a field base under. */
export async function headsWithValues(tx: SqlClient, userId: string, heads: Iterable<string>): Promise<Set<string>> {
  const out = new Set<string>();
  // One probe a head for its values, whatever fields they are: '0' is the character after '/'.
  await batched<{ head: string }>(
    tx,
    userId,
    `SELECT h.head FROM unnest($2::text[]) AS h(head)
       CROSS JOIN LATERAL (SELECT 1 FROM facet_state f WHERE f.user_id = $1 AND f.facet_key >= 'uf/' || h.head || '/' AND f.facet_key < 'uf/' || h.head || '0' LIMIT 1) AS one`,
    heads,
    (r) => void out.add(r.head),
  );
  await batched<{ facet_key: string }>(
    tx,
    userId,
    'SELECT facet_key FROM facet_state WHERE user_id = $1 AND facet_key = ANY($2::text[])',
    heads,
    (r) => void out.add(r.facet_key.slice(r.facet_key.lastIndexOf('/') + 1)),
    (hd) => [`imp/mfc/figure/${hd}`, changeKey(hd)],
  );
  await batched<{ head: string }>(tx, userId, 'SELECT DISTINCT head_id::text AS head FROM import_field_base WHERE user_id = $1 AND head_id = ANY($2::uuid[])', heads, (r) => void out.add(r.head));
  return out;
}

/** What an import holds whole: its pending figure items, and the copies the member chose to keep. */
export async function readItemsAndKept(tx: SqlClient, userId: string): Promise<Pick<ImportState, 'items' | 'kept'>> {
  const st = new Assembly();
  for (const r of (await tx.query<ItemRow>(ITEMS, [userId])).rows) st.addItem(r);
  for (const r of (await tx.query<KeptRow>(KEPT, [userId])).rows) st.addKept(r);
  return { items: st.items, kept: st.kept };
}

/** What a portion's decision reads of the figures `heads` and the copies `occs`: their facets, copy bases and field bases. */
export async function readPortion(tx: SqlClient, userId: string, heads: ReadonlySet<string>, occs: readonly string[]): Promise<Pick<ImportState, 'facets' | 'copyBases' | 'fieldBases'>> {
  const st = new Assembly();
  const addFacet = (r: FacetRow): void => st.addFacet(r);
  await batched<CopyBaseRow>(tx, userId, `${COPY_BASES} AND occ_id = ANY($2::uuid[])`, occs, (r) => st.addCopyBase(r));
  await batched<FieldBaseRow>(tx, userId, `${FIELD_BASES} AND head_id = ANY($2::uuid[])`, heads, (r) => st.addFieldBase(r));
  await batched(tx, userId, FACETS, occs, addFacet, occKeys);
  await batched(tx, userId, FACETS, heads, addFacet, figureKeys);
  await batched(tx, userId, CHANGES, heads, addFacet, (S) => [changeKey(S)]);
  return { facets: st.facets, copyBases: st.copyBases, fieldBases: st.fieldBases };
}

/** The current facets under `keys`, by key. */
export async function readFacets(tx: SqlClient, userId: string, keys: readonly string[]): Promise<Map<string, Facet>> {
  const st = new Assembly();
  await batched<FacetRow>(tx, userId, FACETS, keys, (r) => st.addFacet(r));
  return st.facets;
}

/**
 * Every copy whose head or base is S or whose origin is one of `ids` (the rows of S). occ_head and
 * occ_origin are migration 0009's generated columns: a copy's head_id (native_id) while its head
 * (origin) is an upsert, NULL otherwise, each with a partial index. S is a lowercase uuid (an answer
 * key's or a frame's), so the base is compared as a uuid and its index serves it.
 */
export async function figureOccs(tx: SqlClient, userId: string, S: string, ids: readonly string[]): Promise<string[]> {
  const { rows } = await tx.query<{ occ: string }>(
    `SELECT split_part(facet_key, '/', 2) AS occ FROM facet_state WHERE user_id = $1 AND occ_head = $2
     UNION
     SELECT split_part(facet_key, '/', 2) FROM facet_state WHERE user_id = $1 AND occ_origin = ANY($3::text[])
     UNION
     SELECT occ_id::text FROM import_copy_base WHERE user_id = $1 AND head_id = $2::uuid`,
    [userId, S, ids],
  );
  return rows.map((r) => r.occ);
}

/**
 * The state of one figure S, all an answer decides on: S's row bases, item, figure values and
 * items, and every copy whose head or base is S or whose origin is one of `ids` (the rows of S, so
 * an ordinal is never reused).
 */
export async function readFigureState(tx: SqlClient, userId: string, S: string, ids: readonly string[]): Promise<ImportState> {
  const occIds = await figureOccs(tx, userId, S, ids);
  const st = new Assembly();
  for (const r of (await tx.query<FacetRow>(FACETS, [userId, [...occIds.flatMap(occKeys), ...figureKeys(S), changeKey(S)]])).rows) st.addFacet(r);
  for (const r of (await tx.query<RowBaseRow>(`${ROW_BASES} AND head_id = $2`, [userId, S])).rows) st.addRowBase(r);
  for (const r of (await tx.query<CopyBaseRow>(`${COPY_BASES} AND occ_id = ANY($2::uuid[])`, [userId, occIds])).rows) st.addCopyBase(r);
  for (const r of (await tx.query<FieldBaseRow>(`${FIELD_BASES} AND head_id = $2`, [userId, S])).rows) st.addFieldBase(r);
  for (const r of (await tx.query<ItemRow>(`${ITEMS} AND head_id = $2`, [userId, S])).rows) st.addItem(r);
  for (const r of (await tx.query<KeptRow>(`${KEPT} AND head_id = $2`, [userId, S])).rows) st.addKept(r);
  return st;
}

/**
 * The MFC ids of the user's placeholder row bases (heads in the placeholder uuid range; the caller
 * keeps those that are exactly ph(id)). Read before the user's lock: the import asks the spine about
 * them all, so a figure the export no longer lists is still seen whole (./alias.ts).
 */
export async function placeholderBases(db: SqlClient, userId: string): Promise<{ id: string; head: string }[]> {
  const { rows } = await db.query<{ mfc_id: string; head: string }>(
    'SELECT mfc_id, head_id::text AS head FROM import_row_base WHERE user_id = $1 AND head_id BETWEEN $2::uuid AND $3::uuid',
    [userId, PH_LOW, PH_HIGH],
  );
  return rows.map((r) => ({ id: r.mfc_id, head: r.head }));
}

/**
 * For each of `heads`, the last import that settled it under its own frame (a frame row naming
 * another figure, `before.figure`, is that figure's): which head's field base MFC stated last.
 */
export async function lastSettled(db: SqlClient, userId: string, heads: readonly string[]): Promise<Map<string, number>> {
  if (heads.length === 0) return new Map();
  const { rows } = await db.query<{ head: string; n: number }>(
    `SELECT head_id::text AS head, max(import_number) AS n FROM import_frame
      WHERE user_id = $1 AND head_id = ANY($2::uuid[]) AND settled AND NOT coalesce(before ? 'figure', false) GROUP BY head_id`,
    [userId, heads],
  );
  return new Map(rows.map((r) => [r.head, Number(r.n)]));
}

/** The user's last import number; 0 before the first. */
export async function lastImportNumber(tx: SqlClient, userId: string): Promise<number> {
  const { rows } = await tx.query<{ n: number }>('SELECT coalesce(max(import_number), 0) AS n FROM import_run WHERE user_id = $1', [userId]);
  return rows[0]!.n;
}

export interface RunRecord {
  importNumber: number;
  exportDate: string;
  version: string;
  markerSeq: bigint;
  /** In order; taken out as they are written. */
  frames: Frame[];
}

/**
 * A framed figure, kept as the JSON it is stored as. A frame refers to its import's row, that row to
 * the marker event, the last one, and none is ever updated: so frames wait for the end of the import.
 */
export interface Frame {
  head: string;
  /** Whether the import wrote to it or moved a base of it. */
  settled: boolean;
  /** The figure as it stood just before the import: FrameBefore. */
  before: string;
  /** For SAVE_BATCH: three rows, and one more for each copy it lists. */
  weight: number;
}

export const frameRow = (head: string, settled: boolean, before: FrameBefore): Frame => ({ head, settled, before: JSON.stringify(before), weight: 3 + before.occs.length });

/**
 * The most rows one statement carries: its parameters are written out in one go, which holds up every
 * other request. A frame counts as three rows and one more for each copy it lists.
 */
const SAVE_BATCH = 5_000;

/** Record an import and the figures it framed, each with whether it settled it. */
export async function recordRun(tx: SqlClient, userId: string, run: RunRecord): Promise<void> {
  await tx.query('INSERT INTO import_run (user_id, import_number, export_date, version, marker_seq) VALUES ($1, $2, $3, $4, $5)', [
    userId,
    run.importNumber,
    run.exportDate,
    run.version,
    run.markerSeq.toString(),
  ]);
  const taken = function* (): Generator<Frame> {
    run.frames.reverse();
    for (let f = run.frames.pop(); f !== undefined; f = run.frames.pop()) yield f;
  };
  for (const frames of batches(taken(), SAVE_BATCH, (f) => f.weight)) {
    await tx.query(
      `INSERT INTO import_frame (user_id, import_number, head_id, settled, before)
       SELECT $1, $2, f.h, f.h = ANY($4::uuid[]), f.before FROM unnest($3::uuid[], $5::jsonb[]) AS f(h, before)`,
      [userId, run.importNumber, frames.map((f) => f.head), frames.filter((f) => f.settled).map((f) => f.head), frames.map((f) => f.before)],
    );
  }
}

export interface BaseMoves {
  rows: readonly Row[];
  rowsGone: readonly string[];
  copies: ReadonlyMap<string, CopyBase>;
  /** Copies whose base goes: a copy a revision's replay never based. */
  copiesGone?: readonly string[];
  fields: readonly { head: string; field: Field; value: number | string | null }[];
  items: { set: readonly FigureItem[]; end: readonly string[] };
  kept: { add: ReadonlyMap<string, KeptCopy>; gone: readonly string[] };
}

/** Move the bases a settlement or an answer moved, the pending figure items and the knowing keeps. */
export async function saveBases(tx: SqlClient, userId: string, importNumber: number, bases: BaseMoves): Promise<void> {
  for (const rows of batches(bases.rows, SAVE_BATCH)) {
    await tx.query(
      `INSERT INTO import_row_base (user_id, mfc_id, head_id, kind, count, fields, import_number)
       SELECT $1, r.mfc_id, r.head_id, r.kind, r.count, r.fields, $2
         FROM unnest($3::text[], $4::uuid[], $5::text[], $6::int[], $7::jsonb[]) AS r(mfc_id, head_id, kind, count, fields)
       ON CONFLICT (user_id, mfc_id) DO UPDATE
         SET head_id = EXCLUDED.head_id, kind = EXCLUDED.kind, count = EXCLUDED.count, fields = EXCLUDED.fields, import_number = EXCLUDED.import_number`,
      [
        userId,
        importNumber,
        rows.map((r) => r.id),
        rows.map((r) => r.head),
        rows.map((r) => r.kind),
        rows.map((r) => r.count),
        rows.map((r) => JSON.stringify(r.fields)),
      ],
    );
  }
  if (bases.rowsGone.length > 0) {
    await tx.query('DELETE FROM import_row_base WHERE user_id = $1 AND mfc_id = ANY($2::text[])', [userId, bases.rowsGone]);
  }
  for (const copies of batches([...bases.copies], SAVE_BATCH)) {
    await tx.query(
      `INSERT INTO import_copy_base (user_id, occ_id, head_id, kind, import_removed)
       SELECT $1, c.occ_id, c.head_id, c.kind, c.removed FROM unnest($2::uuid[], $3::uuid[], $4::text[], $5::boolean[]) AS c(occ_id, head_id, kind, removed)
       ON CONFLICT (user_id, occ_id) DO UPDATE SET head_id = EXCLUDED.head_id, kind = EXCLUDED.kind, import_removed = EXCLUDED.import_removed`,
      [userId, copies.map(([occ]) => occ), copies.map(([, b]) => b.head), copies.map(([, b]) => b.kind), copies.map(([, b]) => b.removed)],
    );
  }
  if (bases.copiesGone !== undefined && bases.copiesGone.length > 0) {
    await tx.query('DELETE FROM import_copy_base WHERE user_id = $1 AND occ_id = ANY($2::uuid[])', [userId, bases.copiesGone]);
  }
  for (const fields of batches(bases.fields, SAVE_BATCH)) {
    await tx.query(
      `INSERT INTO import_field_base (user_id, head_id, field, value)
       SELECT $1, f.head_id, f.field, f.value FROM unnest($2::uuid[], $3::text[], $4::jsonb[]) AS f(head_id, field, value)
       ON CONFLICT (user_id, head_id, field) DO UPDATE SET value = EXCLUDED.value`,
      [userId, fields.map((f) => f.head), fields.map((f) => f.field), fields.map((f) => JSON.stringify(f.value))],
    );
  }
  for (const item of bases.items.set) {
    await tx.query(
      `INSERT INTO import_figure_item (user_id, head_id, rev, raised_import, side, comps) VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (user_id, head_id) DO UPDATE
         SET rev = EXCLUDED.rev, raised_import = EXCLUDED.raised_import, side = EXCLUDED.side, comps = EXCLUDED.comps`,
      [userId, item.head, item.rev, item.raised, item.side, JSON.stringify(item.comps)],
    );
  }
  if (bases.items.end.length > 0) {
    await tx.query('DELETE FROM import_figure_item WHERE user_id = $1 AND head_id = ANY($2::uuid[])', [userId, bases.items.end]);
  }
  await saveKept(tx, userId, bases.kept.add, bases.kept.gone);
}

/** Record the knowing keeps added, and drop those that end. */
export async function saveKept(tx: SqlClient, userId: string, add: ReadonlyMap<string, KeptCopy>, gone: readonly string[]): Promise<void> {
  for (const [occ, k] of add) {
    await tx.query(
      `INSERT INTO import_kept_copy (user_id, occ_id, head_id, kind) VALUES ($1, $2, $3, $4)
       ON CONFLICT (user_id, occ_id) DO UPDATE SET head_id = EXCLUDED.head_id, kind = EXCLUDED.kind`,
      [userId, occ, k.head, k.kind],
    );
  }
  if (gone.length > 0) {
    await tx.query('DELETE FROM import_kept_copy WHERE user_id = $1 AND occ_id = ANY($2::uuid[])', [userId, gone]);
  }
}

/** The latest export's rows, which the full discrepancy report compares the collection with. */
export async function saveExportRows(tx: SqlClient, userId: string, rows: readonly Row[]): Promise<void> {
  await tx.query('DELETE FROM import_export_row WHERE user_id = $1', [userId]);
  for (const some of batches(rows, SAVE_BATCH)) {
    await tx.query(
      `INSERT INTO import_export_row (user_id, mfc_id, head_id, kind, count)
       SELECT $1, r.mfc_id, r.head_id, r.kind, r.count FROM unnest($2::text[], $3::uuid[], $4::text[], $5::int[]) AS r(mfc_id, head_id, kind, count)`,
      [userId, some.map((r) => r.id), some.map((r) => r.head), some.map((r) => r.kind), some.map((r) => r.count)],
    );
  }
}

/** StatusResponse.pending_review: the figure items awaiting an answer and the edits held for review. */
export async function pendingReview(db: SqlClient, userId: string): Promise<bigint> {
  const { rows } = await db.query<{ n: string }>(
    `SELECT (SELECT count(*) FROM import_figure_item WHERE user_id = $1) + (SELECT count(*) FROM held_edit WHERE user_id = $1) AS n`,
    [userId],
  );
  return BigInt(rows[0]!.n);
}
