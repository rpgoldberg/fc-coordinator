// IMPORT-FILL unit 2A: a figure the spine does not know yet is imported at once, held under a
// PLACEHOLDER HEAD the coordinator mints from the MFC id (sync.proto LABELS: a head the writer mints).
// To the import it is a resolved figure: copies, statuses and figure values are written exactly as
// for a spine head. Once the spine learns the id, the member's row base keeps naming the placeholder
// (the BASE RULE), so a re-import is unchanged rather than refused as a move.
//
// THE HEAD: ph('mfc', N) is an RFC 9562 version 8 uuid, `fc1d0001-` then N (1 to 16 digits, the
// dispatch shape DEMAND_ID_SHAPE) in 56 bits around the version and variant nibbles:
// fc1d0001-HHHH-8HHH-8HHH-00000000HHHH. Spine product ids are v4 and app-minted heads v5, so neither is
// ever one. `unph` decodes only a head that re-encodes byte-equal; anything else is not a placeholder.
//
// THE BUDGET (one import cannot turn 2 MiB of junk ids into unbounded writes): at most
// PLACEHOLDER_BUDGET.newPerImport new placeholders and copiesPerImport placeholder copies an import,
// and at most perMember placeholder row bases a member. newPerImport = perMember (U3-2), so one
// import can bring a member to the cap. Where it bites it is spent Owned rows first, then Ordered,
// then Wished, each in export line order. A row beyond it stays unresolved no_product, exactly as
// before placeholders, and is not asked for.
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { USER_FACET_PAYLOAD_SCHEMAS } from '@figurecollecting/fc-api-contract';
import { finish, type Steps } from '../platform/slices.js';
import { DEMAND_ID_SHAPE, DEMAND_PRIORITY, type DemandAsk } from './demand.js';
import type { Row } from './plan.js';
import type { ExportRow } from './rows.js';
import type { Write } from './writes.js';

const TAG = 'fc1d0001';
/**
 * The placeholder FORMAT: every head of this shape is placeholder space, a real head never. 0013's CHECK
 * on mfc_known.head_id is this same pattern (test/import/known-ids.test.ts holds them equal). A spine
 * product id is a v4 uuid ('4' where this has '8'), so no real head can match it.
 */
export const PH_FORMAT = /^fc1d0001-([0-9a-f]{4})-8([0-9a-f]{3})-8([0-9a-f]{3})-00000000([0-9a-f]{4})$/;
const HEAD = PH_FORMAT;

/** The placeholder head of MFC item `id`; throws for an id off DEMAND_ID_SHAPE. */
export function ph(site: 'mfc', id: string): string {
  if (site !== 'mfc' || !DEMAND_ID_SHAPE.test(id)) throw new Error('no placeholder head for an id off the dispatch shape');
  const h = BigInt(id).toString(16).padStart(14, '0');
  return `${TAG}-${h.slice(0, 4)}-8${h.slice(4, 7)}-8${h.slice(7, 10)}-00000000${h.slice(10, 14)}`;
}

/** The MFC id a canonical placeholder head encodes, else null. */
export function unph(head: string): string | null {
  const m = HEAD.exec(head);
  if (m === null) return null;
  const id = BigInt(`0x${m[1]}${m[2]}${m[3]}${m[4]}`).toString();
  return DEMAND_ID_SHAPE.test(id) && ph('mfc', id) === head ? id : null;
}

/** Every placeholder head lies in this uuid range (uuid order is byte order); unph is the exact test. */
export const PH_LOW = 'fc1d0001-0000-8000-8000-000000000000';
export const PH_HIGH = 'fc1d0001-ffff-8fff-8fff-00000000ffff';

/** Whether `head` is the placeholder head of `id`. */
export const isPlaceholderOf = (head: string, id: string): boolean => unph(head) === id;

export interface Budget {
  newPerImport: number;
  copiesPerImport: number;
  perMember: number;
}
export const PLACEHOLDER_BUDGET: Budget = Object.freeze({ newPerImport: 20_000, copiesPerImport: 20_000, perMember: 20_000 });

export interface Unresolved {
  row: ExportRow;
  reason: string;
}

export interface Decided {
  /** The rows the plan decides, in line order: spine heads and placeholder heads. */
  rows: Row[];
  /** Ids unresolved for their Count or product: each one's row base stands. */
  keepIds: string[];
  unresolved: Unresolved[];
  /** Rows the spine resolved this import (a kept placeholder the spine now knows included). */
  spineResolved: number;
  /** The ids to ask MFC for, with their status, in line order: new placeholders and kept ones the spine does not know. */
  demand: DemandAsk[];
  /** The placeholders this import creates, for their labels. */
  created: { head: string; title: string | undefined }[];
}

/**
 * Decide every export row against the spine's answer and the member's row bases, under the user's
 * lock (the bases are read there). A row with a spine head and no placeholder base is resolved as
 * always; a row whose base names ph(id) keeps ph(id) (BASE RULE); a row with no spine head and no
 * base becomes ph(id) within the budget; a row with no spine head and a REAL base stands on it.
 */
export const decideRows = (rows: readonly ExportRow[], heads: ReadonlyMap<string, string>, bases: ReadonlyMap<string, Row>, budget: Budget = PLACEHOLDER_BUDGET): Decided =>
  finish(decideRowsSteps(rows, heads, bases, budget));

/** decideRows, pausing after each row. */
export function* decideRowsSteps(
  rows: readonly ExportRow[],
  heads: ReadonlyMap<string, string>,
  bases: ReadonlyMap<string, Row>,
  budget: Budget = PLACEHOLDER_BUDGET,
): Steps<Decided> {
  let members = [...bases.values()].filter((b) => isPlaceholderOf(b.head, b.id)).length;
  let created = 0;
  let copies = 0;

  type Verdict =
    | { miss: string }
    | { head: string; demand: boolean; spine: boolean; created?: boolean };
  const decide = (r: ExportRow): Verdict => {
    if (r.reason !== undefined) return { miss: r.reason };
    const id = r.id!;
    const count = r.count!;
    const head = heads.get(id);
    const base = bases.get(id);
    if (base !== undefined && isPlaceholderOf(base.head, id)) {
      const more = Math.max(0, count - base.count);
      if (copies + more > budget.copiesPerImport) return { miss: 'no_product' };
      copies += more;
      return { head: base.head, demand: head === undefined, spine: head !== undefined };
    }
    if (head !== undefined) return { head, demand: false, spine: true };
    if (base === undefined && DEMAND_ID_SHAPE.test(id) && created < budget.newPerImport && members < budget.perMember && copies + count <= budget.copiesPerImport) {
      created += 1;
      members += 1;
      copies += count;
      return { head: ph('mfc', id), demand: true, spine: false, created: true };
    }
    return { miss: 'no_product' };
  };

  // The budget is spent Owned first, then Ordered, then Wished, each in line order (U3-2), so where
  // it bites the member's own figures are the ones held; what is decided is reported in line order.
  const verdicts = new Map<ExportRow, Verdict>();
  for (const r of [...rows].sort((a, b) => DEMAND_PRIORITY[a.kind] - DEMAND_PRIORITY[b.kind])) {
    yield;
    verdicts.set(r, decide(r));
  }

  const out: Decided = { rows: [], keepIds: [], unresolved: [], spineResolved: 0, demand: [], created: [] };
  for (const r of rows) {
    yield;
    const v = verdicts.get(r)!;
    if ('miss' in v) {
      out.unresolved.push({ row: r, reason: v.miss });
      if (v.miss !== 'invalid_id' && v.miss !== 'duplicate_id') out.keepIds.push(r.id!);
      continue;
    }
    out.rows.push({ id: r.id!, head: v.head, kind: r.kind, count: r.count!, fields: r.fields });
    if (v.spine) out.spineResolved += 1;
    if (v.demand) out.demand.push({ id: r.id!, kind: r.kind });
    if (v.created === true) out.created.push({ head: v.head, title: r.title });
  }
  return out;
}

/** uf-label's name: 1 to 200 code points. Escaped at six bytes each it stays under the 3,300-byte cap. */
export const LABEL_MAX_CODE_POINTS = 200;

const require = createRequire(import.meta.url);
const labelSchema = new Ajv2020({ strict: true }).compile(
  JSON.parse(readFileSync(require.resolve(`@figurecollecting/fc-api-contract/${USER_FACET_PAYLOAD_SCHEMAS['uf/label']}`), 'utf8')) as object,
);
const CONTROL = /\p{Cc}/gu;

/**
 * The label of each placeholder this import created, from the export's Title: written only when
 * the title has text, no label facet exists for the head (the member's own, or one they deleted),
 * and the payload is valid uf-label; cut to 200 code points. Otherwise none, never a failure. A
 * title is never logged and never kept in a base.
 */
export const labelWrites = (created: Decided['created'], facets: ReadonlyMap<string, unknown>, exportDate: string): Write[] => finish(labelSteps(created, facets, exportDate));

export const labelKey = (head: string): string => `uf/${head}/label`;

/** labelWrites, pausing after each title. */
export function* labelSteps(created: Decided['created'], facets: ReadonlyMap<string, unknown>, exportDate: string): Steps<Write[]> {
  const out: Write[] = [];
  for (const { head, title } of created) {
    yield;
    const facetKey = labelKey(head);
    const name = [...(title ?? '').replace(CONTROL, ' ').trim()].slice(0, LABEL_MAX_CODE_POINTS).join('');
    if (name === '' || facets.has(facetKey)) continue;
    const body = { name, edited_at: `${exportDate}T00:00:00Z`, tz: 'UTC' };
    if (labelSchema(body)) out.push({ facetKey, op: 'upsert', payload: JSON.stringify(body) });
  }
  return out;
}
