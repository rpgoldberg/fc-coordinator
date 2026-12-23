// IMPORT-FILL unit 2(b): THE ALIAS, the import's side. Once the spine learns a placeholder's MFC id N
// (real head R), GetProducts answers ph(N) with R's card and every device groups ph(N) under it (the
// ER rule), so the app writes new copies and figure values under R while the member's row base keeps
// ph(N) for good (the BASE RULE). The import must then see that figure whole, {ph(N), R}, as it sees
// a member's figure whose N resolved to R from the start (the resolved TWIN): copies (count,
// ordinals, removal) and figure values (the newest version across the heads, the conflict check
// against it).
//
// THE GROUP of R: R and every ph(N) of a row or row base of this import whose N the spine resolves
// to R now and that the row names or the member holds anything under (ph(N) is computed from N, so
// no lookup finds it). An answer to an import item takes the group again when it is given, the
// spine asked fresh (./answers.ts): the app groups the heads as soon as the spine learns N, so the
// server must see the group the app sees when it decides. It is decided under ONE head, S: R when R is itself a head of the import's rows or row
// bases (N merged or redirected into another row's figure, both rows then decide as one figure),
// else the bytewise least ph(N). Every other head of the group aliases S.
//
// What changes is the import's VIEW only (aliasState): a copy whose head or base is in the group is a
// copy of S; S's figure value is the newest of the group's; S's field base is S's own, else a
// member's. Row bases keep the head they name (the BASE RULE); the plan maps rows to S for deciding
// and saves them with their own head. Nothing is ever re-keyed: the import writes under S, the app
// keeps writing where it does.
import { compareVersion } from '@figurecollecting/fc-api-contract';
import { finish, type Steps } from '../platform/slices.js';
import type { Facet } from '../sync/store.js';
import { FIELDS, bytewise, type Row, type Value } from './figure.js';
import type { ImportState } from './plan.js';
import { DEMAND_ID_SHAPE } from './demand.js';
import { ph, unph } from './placeholder.js';
import type { Field } from './rows.js';

/** Each head of an aliased figure other than S, to S. A head absent here is its own figure. */
export type Alias = ReadonlyMap<string, string>;

export const NO_ALIAS: Alias = new Map();

/** ph(mfc, id), or null for an id no placeholder can name. */
export function phOf(id: string): string | null {
  return DEMAND_ID_SHAPE.test(id) ? ph('mfc', id) : null;
}

/**
 * Every placeholder head the member holds anything under: a copy's head or base, a figure value, a
 * field base, a row base, an item or a change entry, a knowing keep. ph(N) is computed from N, so a
 * row N the spine resolves joins its placeholder's figure whenever this set names ph(N), whatever
 * head the row itself names (a row MFC dropped and re-listed after the spine learned N has none).
 */
export const heldPlaceholders = (st: ImportState): Set<string> => finish(heldSteps(st));

/** heldPlaceholders, pausing after each facet. */
export function* heldSteps(st: ImportState): Steps<Set<string>> {
  const out = new Set<string>();
  const add = (head: string | undefined): void => {
    if (head !== undefined && unph(head) !== null) out.add(head);
  };
  for (const [key, f] of st.facets) {
    yield;
    const m = /^(?:uf|imp\/mfc\/figure|imp\/mfc\/change)\/([^/]+)/.exec(key);
    if (m !== null) add(m[1]);
    else if (OCC_HEAD.test(key) && f.op === 'upsert') add((JSON.parse(f.payload) as { head_id?: string }).head_id);
  }
  for (const r of st.rowBases.values()) add(r.head);
  for (const b of st.copyBases.values()) add(b.head);
  for (const hd of st.fieldBases.keys()) add(hd);
  for (const hd of st.items.keys()) add(hd);
  for (const k of st.kept.values()) add(k.head);
  return out;
}

/**
 * The alias of this import: for each row or row base whose id N the spine resolves (`heads`) to R and
 * whose placeholder ph(N) the row names or the member holds anything under (`held`), the group of R,
 * decided under S as the header says.
 */
export const aliasOf = (rows: readonly Row[], bases: ReadonlyMap<string, Row>, heads: ReadonlyMap<string, string>, held: ReadonlySet<string> = new Set()): Map<string, string> =>
  finish(aliasOfSteps(rows, bases, heads, held));

/** aliasOf, pausing after each row. */
export function* aliasOfSteps(rows: readonly Row[], bases: ReadonlyMap<string, Row>, heads: ReadonlyMap<string, string>, held: ReadonlySet<string>): Steps<Map<string, string>> {
  const all = [...rows, ...bases.values()];
  const importHeads = new Set<string>();
  for (const r of all) {
    yield;
    importHeads.add(r.head);
  }
  const groups = new Map<string, Set<string>>();
  for (const r of all) {
    yield;
    // The spine's head now; for a row base the export dropped and so not asked about, the real head it
    // names (a placeholder re-listed after the learn and dropped again keeps its group).
    const real = heads.get(r.id) ?? (unph(r.head) === null ? r.head : undefined);
    const p = phOf(r.id);
    if (real === undefined || p === null || (r.head !== p && !held.has(p))) continue;
    let g = groups.get(real);
    if (g === undefined) groups.set(real, (g = new Set()));
    g.add(p);
  }
  const out = new Map<string, string>();
  for (const [real, phs] of groups) {
    const S = importHeads.has(real) ? real : [...phs].sort(bytewise)[0]!;
    for (const m of [real, ...phs]) if (m !== S) out.set(m, S);
  }
  return out;
}

/**
 * Every head an import may decide a figure under or read as one of it (aliasOf), and the MFC ids of
 * the rows and row bases: the head each names, the one the spine resolves its id to now (`heads`), and
 * its placeholder's.
 */
export function* figuresSteps(rows: readonly Row[], bases: ReadonlyMap<string, Row>, heads: ReadonlyMap<string, string>): Steps<{ heads: Set<string>; ids: Set<string> }> {
  const out = { heads: new Set<string>(), ids: new Set<string>() };
  for (const some of [rows, bases.values()]) {
    for (const r of some) {
      yield;
      out.ids.add(r.id);
      for (const hd of [r.head, heads.get(r.id), phOf(r.id)]) if (hd !== undefined && hd !== null) out.heads.add(hd);
    }
  }
  return out;
}

/** S's other heads, by S. */
export function membersOf(alias: Alias): Map<string, string[]> {
  const out = new Map<string, string[]>();
  for (const [m, S] of alias) out.set(S, [...(out.get(S) ?? []), m].sort(bytewise));
  return out;
}

const OCC_HEAD = /^occ\/[^/]+\/head$/;

/** The state as the import decides on it: every head of a group read as its S (see the header). */
export const aliasState = (st: ImportState, alias: Alias): ImportState => finish(aliasSteps(st, alias));

/** aliasState, pausing after each facet and each figure. */
export function* aliasSteps(st: ImportState, alias: Alias): Steps<ImportState> {
  if (alias.size === 0) return st;
  /** `x` with its head read as S, or `x` itself when its head is its own figure. */
  const asS = <T extends { head: string }>(x: T): T => {
    const S = alias.get(x.head);
    return S === undefined ? x : { ...x, head: S };
  };
  const facets = new Map<string, Facet>(st.facets);
  for (const [key, f] of st.facets) {
    yield;
    if (!OCC_HEAD.test(key) || f.op !== 'upsert') continue;
    const body = JSON.parse(f.payload) as { head_id: string };
    const S = alias.get(body.head_id);
    if (S !== undefined) facets.set(key, { ...f, payload: JSON.stringify({ ...body, head_id: S }) });
  }
  const fieldBases = new Map<string, ReadonlyMap<Field, Value | null>>(st.fieldBases);
  for (const [S, members] of membersOf(alias)) {
    yield;
    const heads = [S, ...members];
    const merged = new Map<Field, Value | null>();
    for (const field of FIELDS) {
      // The value the app shows: the higher version across the figure's heads (sync.proto ER MERGES).
      let newest: Facet | undefined;
      for (const hd of heads) {
        const f = st.facets.get(`uf/${hd}/${field}`);
        if (f !== undefined && (newest === undefined || compareVersion(f.version, newest.version) > 0)) newest = f;
      }
      if (newest !== undefined) facets.set(`uf/${S}/${field}`, { ...newest, facetKey: `uf/${S}/${field}` });
      // MFC's last statement for the figure: the base of the head an import settled last (st.settled),
      // S first on a tie or when none is known.
      const last = (hd: string): number => st.settled?.get(hd) ?? -1;
      const order = [...heads].sort((x, y) => last(y) - last(x));
      const from = order.find((hd) => st.fieldBases.get(hd)?.has(field) === true);
      if (from !== undefined) merged.set(field, st.fieldBases.get(from)!.get(field)!);
    }
    if (merged.size > 0) fieldBases.set(S, merged);
  }
  return {
    facets,
    rowBases: new Map([...st.rowBases].map(([id, r]) => [id, asS(r)])),
    copyBases: new Map([...st.copyBases].map(([occ, b]) => [occ, asS(b)])),
    fieldBases,
    items: st.items,
    kept: new Map([...st.kept].map(([occ, k]) => [occ, asS(k)])),
  };
}
