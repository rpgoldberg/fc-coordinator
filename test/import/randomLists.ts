// A member's list before and after, made up from a seed: a first import, the member's own edits, then
// an export that changed. The planner under test is passed in, so two planners can be given the same
// pair. Nothing here is anyone's real list.
import { createHash } from 'node:crypto';
import type { Facet } from '../../src/sync/store.js';
import { ph } from '../../src/import/placeholder.js';
import type { CopyBase, FigureItem, ImportState, KeptCopy, Plan, PlanInput, Row } from '../../src/import/plan.js';
import type { FrameBefore } from '../../src/import/replay.js';

export interface Planner {
  planImport(input: PlanInput): Plan;
  frameBefores(own: ImportState, figures: readonly string[], rows: readonly Row[], alias?: ReadonlyMap<string, string>): Map<string, FrameBefore>;
}

/** mulberry32: a small seeded generator, 0 to 1. */
function random(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const uuid = (name: string): string => {
  const h = createHash('sha256').update(name).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-8${h.slice(17, 20)}-${h.slice(20, 32)}`;
};
const V1 = '2026-10-01T10:00:00.000000Z#0000000001#00000000000000000000000000000000';
const V2 = '2026-10-02T10:00:00.000000Z#0000000001#0123456789abcdef0123456789abcdef';
const SHOWN = { edited_at: '2026-10-02T10:00:00Z', tz: 'UTC' };
const KINDS = ['owned', 'ordered', 'wished'] as const;
const STATUSES = ['owned', 'ordered', 'wished', 'former', null] as const;

/** What one pair gives: the first plan, then the second plan and its frames. JSON keeps every order. */
export function planPair(seed: number, { planImport, frameBefores }: Planner): string {
  const rnd = random(seed);
  const int = (n: number): number => Math.floor(rnd() * n);
  const pick = <T>(xs: readonly T[]): T => xs[int(xs.length)]!;
  const chance = (p: number): boolean => rnd() < p;
  // Most counts are small, as in a real list; some are large enough for several digits of ordinals.
  const count = (): number => (chance(0.08) ? 12 + int(12) : chance(0.1) ? 0 : 1 + int(3));
  const fields = (): Row['fields'] => ({
    ...(chance(0.3) ? { score: 1 + int(10) } : {}),
    ...(chance(0.2) ? { note: pick(['boxed', 'gift', 'a "quoted" note']) } : {}),
    ...(chance(0.2) ? { wishability: 1 + int(5) } : {}),
  });
  const occId = (id: string, ordinal: number): string => uuid(`${seed}:${id}:${ordinal}`);

  // Several rows may name one figure, as after a spine merge.
  const heads = Array.from({ length: 2 + int(6) }, (_, i) => uuid(`${seed}:head:${i}`));
  const rowOf = (i: number): Row => {
    const id = String(9_990 + i);
    return { id, head: chance(0.15) ? ph('mfc', id) : pick(heads), kind: pick(KINDS), count: count(), fields: fields() };
  };
  const before = Array.from({ length: 1 + int(12) }, (_, i) => rowOf(i));

  const facets = new Map<string, Facet>();
  const put = (facetKey: string, version: string, payload: object | null): void => {
    facets.set(facetKey, { facetKey, version, op: payload === null ? 'delete' : 'upsert', payload: payload === null ? '' : JSON.stringify(payload) });
  };
  const state = {
    facets,
    rowBases: new Map<string, Row>(),
    copyBases: new Map<string, CopyBase>(),
    fieldBases: new Map<string, Map<'score' | 'note' | 'wishability', number | string | null>>(),
    items: new Map<string, FigureItem>(),
    kept: new Map<string, KeptCopy>(),
  };
  const ownCopies = (n: number, tag: string): void => {
    for (let i = 0; i < n; i += 1) {
      const occ = uuid(`${seed}:${tag}:${i}`);
      put(`occ/${occ}/head`, V2, { head_id: pick(heads), ...SHOWN });
      if (chance(0.9)) put(`occ/${occ}/status`, V2, { status: pick(KINDS), ...SHOWN });
    }
  };
  /** The state once `plan` is saved, as the import saves it. */
  const land = (plan: Plan): void => {
    for (const w of plan.writes) facets.set(w.facetKey, { ...w, version: V1 });
    for (const r of plan.rowBases) state.rowBases.set(r.id, r);
    for (const id of plan.rowBasesGone) state.rowBases.delete(id);
    for (const [occ, b] of plan.copyBases) state.copyBases.set(occ, b);
    for (const f of plan.fieldBases) state.fieldBases.set(f.head, (state.fieldBases.get(f.head) ?? new Map()).set(f.field, f.value));
    for (const i of plan.items.set) state.items.set(i.head, i);
    for (const h of plan.items.end) state.items.delete(h);
    for (const occ of plan.keptGone) state.kept.delete(occ);
  };

  if (chance(0.3)) ownCopies(int(4), 'early');
  const first = planImport({ state, rows: before, keepIds: [], importNumber: 1, exportDate: '2026-10-01', occId });
  const firstText = text(first);
  land(first);

  // The member's own edits: a status, a move to another figure, a filing, a value, copies of their own.
  const occs = [...facets.keys()].flatMap((k) => /^occ\/([^/]+)\/head$/.exec(k)?.slice(1) ?? []);
  const edits = chance(0.25) ? 0 : 0.3;
  for (const occ of occs) {
    if (chance(edits)) {
      const status = pick(STATUSES);
      put(`occ/${occ}/status`, V2, status === null ? null : { status, ...SHOWN });
    }
    if (chance(edits * 0.2)) put(`occ/${occ}/head`, V2, chance(0.2) ? null : { head_id: pick(heads), ...SHOWN });
    if (chance(edits * 0.5)) put(`occ/${occ}/collection`, V2, chance(0.2) ? null : { collection: `${pick(KINDS)}/${pick(['default', 'shelf'])}`, ...SHOWN });
    const base = state.copyBases.get(occ);
    // As an earlier import and an earlier answer leave them: removed by an import, or kept against one.
    if (base !== undefined && chance(0.1)) {
      state.copyBases.set(occ, { ...base, kind: 'out', removed: true });
      if (chance(0.6)) put(`occ/${occ}/status`, V1, null);
    } else if (base !== undefined && chance(0.1)) {
      state.copyBases.set(occ, { ...base, kind: 'out' });
      state.kept.set(occ, { head: base.head, kind: pick(KINDS) });
    }
  }
  for (const h of heads) if (chance(edits)) put(`uf/${h}/score`, V2, chance(0.3) ? null : { score: 1 + int(10), ...SHOWN });
  ownCopies(int(4), 'late');

  // The export again: rows kept, changed, dropped and new; sometimes one the spine moved.
  const after = before.flatMap((r) => {
    if (chance(0.12)) return [];
    if (chance(0.45)) return [r];
    return [{ ...r, kind: chance(0.4) ? pick(KINDS) : r.kind, count: chance(0.7) ? count() : r.count, fields: chance(0.5) ? fields() : r.fields, head: chance(0.02) ? pick(heads) : r.head }];
  });
  for (let i = 0; i < int(5); i += 1) after.push(rowOf(before.length + i));
  const keepIds = before.filter((r) => !after.some((a) => a.id === r.id) && chance(0.3)).map((r) => r.id);
  // One placeholder the spine has learned: its figure and a real one are decided as one.
  const alias = new Map<string, string>();
  const learned = after.find((r) => r.head === ph('mfc', r.id));
  if (learned !== undefined && chance(0.7)) alias.set(pick(heads), learned.head);

  const second = planImport({ state, rows: after, keepIds, importNumber: 2, exportDate: '2026-10-03', occId, alias });
  const frames = frameBefores(state, second.figures, second.exportRows, alias);
  return `${firstText}\n${text(second)}\n${JSON.stringify([...frames])}`;
}

/** A plan as text, in every order it has. */
const text = (plan: Plan): string => JSON.stringify(plan, (_key, value: unknown) => (value instanceof Map ? [...value] : value));
