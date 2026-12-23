// IMPORT-FILL unit 2(b): the alias as pure functions: which heads are one figure (aliasOf), what the
// import's view of that figure is (aliasState), and that the late-edit replay decides it the same way
// (frameBefores + decideAgain carry the alias).
import { describe, expect, it } from 'vitest';
import type { Facet } from '../sync/store.js';
import { finish } from '../platform/slices.js';
import { aliasOf, aliasState, figuresSteps, membersOf } from './alias.js';
import { importOccId } from './occ.js';
import { ph } from './placeholder.js';
import { planImport, type ImportState, type Row } from './plan.js';
import { decideAgain, figureKeys, frameBefores, sameDecision, type FrameBefore } from './replay.js';

const USER = '1d2e3f40-5a6b-4c7d-8e9f-0a1b2c3d4e5f';
const KEY = Buffer.alloc(32, 9);
const occ = (id: string, n: number) => importOccId(KEY, USER, id, n);
const R1 = '10000000-0000-4000-8000-000000000001';
const R2 = '20000000-0000-4000-8000-000000000002';
const APP = 'a0000000-0000-4000-8000-00000000000a';
const OLD = '2026-10-01T10:00:00.000000Z#0000000001#0123456789abcdef0123456789abcdef';
const NEW = '2026-10-05T10:00:00.000000Z#0000000001#0123456789abcdef0123456789abcdef';
const AT = { edited_at: '2026-10-01T00:00:00Z', tz: 'UTC' };

const up = (facetKey: string, payload: object, version = OLD): Facet => ({ facetKey, version, op: 'upsert', payload: JSON.stringify({ ...payload, ...AT }) });
const gone = (facetKey: string, version = OLD): Facet => ({ facetKey, version, op: 'delete', payload: '' });
const row = (id: string, head: string, count = 1, fields: Row['fields'] = {}): Row => ({ id, head, kind: 'owned', count, fields });
const copy = (o: string, head: string, status = 'owned'): Facet[] => [up(`occ/${o}/head`, { head_id: head }), up(`occ/${o}/status`, { status })];

function state(facets: Facet[], extra: Partial<ImportState> = {}): ImportState {
  return {
    facets: new Map(facets.map((f) => [f.facetKey, f])),
    rowBases: new Map(),
    copyBases: new Map(),
    fieldBases: new Map(),
    items: new Map(),
    kept: new Map(),
    ...extra,
  };
}

describe('aliasOf: which heads are one figure', () => {
  const [n, m, k] = ['5000001', '5000002', '5000003'];

  it('a kept ph(N) the spine resolves to R: R aliases ph(N), the import keeps deciding under ph(N)', () => {
    const bases = new Map([[n, row(n, ph('mfc', n))]]);
    expect([...aliasOf([row(n, ph('mfc', n))], bases, new Map([[n, R1]]))]).toEqual([[R1, ph('mfc', n)]]);
  });

  it('no spine head, a real head, or a ph head that is not ph(id): no alias', () => {
    expect(aliasOf([row(n, ph('mfc', n))], new Map(), new Map()).size).toBe(0);
    expect(aliasOf([row(n, R1)], new Map(), new Map([[n, R1]])).size).toBe(0);
    // A head pushed by a client for another id is not this row's placeholder.
    expect(aliasOf([row(n, ph('mfc', m))], new Map(), new Map([[n, R1]])).size).toBe(0);
  });

  it('R itself an import head (N merged into M): ph(N) aliases R', () => {
    expect([...aliasOf([row(m, R1), row(n, ph('mfc', n))], new Map(), new Map([[n, R1], [m, R1]]))]).toEqual([[ph('mfc', n), R1]]);
    // ... also when R is only a row base's head (M dropped from this export).
    expect([...aliasOf([row(n, ph('mfc', n))], new Map([[m, row(m, R1)]]), new Map([[n, R1]]))]).toEqual([[ph('mfc', n), R1]]);
  });

  it('two placeholders the spine merged into one R: both decide under the bytewise least ph', () => {
    const [pk, pn] = [ph('mfc', k), ph('mfc', n)];
    const least = [pk, pn].sort()[0]!;
    const other = least === pk ? pn : pk;
    const alias = aliasOf([row(n, pn), row(k, pk)], new Map(), new Map([[n, R1], [k, R1]]));
    expect(new Map(alias)).toEqual(new Map([[R1, least], [other, least]]));
    expect(membersOf(alias)).toEqual(new Map([[least, [R1, other].sort()]]));
  });

  it('a row naming R joins ph(N) only when the member holds something under ph(N) (B1: dropped, re-listed after the learn)', () => {
    const p = ph('mfc', n);
    expect([...aliasOf([row(n, R1)], new Map(), new Map([[n, R1]]), new Set([p]))]).toEqual([[p, R1]]);
    expect(aliasOf([row(n, R1)], new Map(), new Map([[n, R1]]), new Set()).size).toBe(0);
    // An id no placeholder can name never groups.
    expect(aliasOf([row('0123', R1)], new Map(), new Map([['0123', R1]]), new Set([p])).size).toBe(0);
  });

  it('a row base for a dropped row counts: its ph aliases its R', () => {
    expect([...aliasOf([], new Map([[n, row(n, ph('mfc', n))]]), new Map([[n, R2]]))]).toEqual([[R2, ph('mfc', n)]]);
  });
});

describe('figuresSteps: every head an import may decide a figure under, and its row ids', () => {
  it('the head a row or row base names, the one the spine resolves its id to and its placeholder; none for an id no placeholder names', () => {
    const got = finish(figuresSteps([row('5', R1), row('0', R2)], new Map([['6', row('6', ph('mfc', '6'))]]), new Map([['5', R1], ['6', R2]])));
    expect([...got.ids].sort()).toEqual(['0', '5', '6']);
    expect([...got.heads].sort()).toEqual([R1, R2, ph('mfc', '5'), ph('mfc', '6')].sort());
  });
});

describe('aliasState: the import view of one figure', () => {
  const n = '5000001';
  const P = ph('mfc', n);
  const alias = new Map([[R1, P]]);

  it('no alias: the very same state', () => {
    const st = state([]);
    expect(aliasState(st, new Map())).toBe(st);
  });

  it("a copy on R or based on R is a copy of S; S's figure value is the newest across heads; tombstones and other heads untouched", () => {
    const st = state(
      [
        ...copy('o1', P),
        ...copy(APP, R1),
        ...copy('o3', R2),
        gone(`occ/o4/head`),
        up(`uf/${P}/score`, { score: 7 }, OLD),
        up(`uf/${R1}/score`, { score: 9 }, NEW),
        up(`uf/${P}/note`, { note: 'mine' }, NEW),
        gone(`uf/${R1}/note`, OLD),
        gone(`uf/${R1}/wishability`, OLD),
      ],
      {
        rowBases: new Map([[n, row(n, P)], ['7', row('7', R2)]]),
        copyBases: new Map([
          ['o1', { head: P, kind: 'owned', removed: false }],
          ['o5', { head: R1, kind: 'owned', removed: true }],
          ['o3', { head: R2, kind: 'owned', removed: false }],
        ]),
        kept: new Map([['o5', { head: R1, kind: 'owned' }], ['o3', { head: R2, kind: 'owned' }]]),
      },
    );
    const v = aliasState(st, alias);
    const head = (o: string) => (JSON.parse(v.facets.get(`occ/${o}/head`)!.payload) as { head_id: string }).head_id;
    expect([head('o1'), head(APP), head('o3')]).toEqual([P, P, R2]);
    expect(v.facets.get('occ/o4/head')!.op).toBe('delete');
    expect(JSON.parse(v.facets.get(`uf/${P}/score`)!.payload)).toMatchObject({ score: 9 });
    expect(v.facets.get(`uf/${P}/score`)!.version).toBe(NEW);
    expect(JSON.parse(v.facets.get(`uf/${P}/note`)!.payload)).toMatchObject({ note: 'mine' });
    // The newest is a tombstone on R: the figure has no value, as the app shows it.
    expect(v.facets.get(`uf/${P}/wishability`)!.op).toBe('delete');
    // The real facets stay as they are: nothing is re-keyed.
    expect(v.facets.get(`uf/${R1}/score`)!.version).toBe(NEW);
    expect(v.rowBases.get(n)!.head).toBe(P);
    expect(v.rowBases.get('7')!.head).toBe(R2);
    expect(v.copyBases.get('o5')!.head).toBe(P);
    expect(v.copyBases.get('o3')!.head).toBe(R2);
    expect(v.kept.get('o5')!.head).toBe(P);
    expect(v.kept.get('o3')!.head).toBe(R2);
  });

  it("S's field base is the base of the head an import settled last, S first on a tie or when unknown; no base anywhere: none", () => {
    const bases = {
      fieldBases: new Map([
        [P, new Map<'score' | 'note' | 'wishability', number | string | null>([['score', null], ['note', 'n']])],
        [R1, new Map<'score' | 'note' | 'wishability', number | string | null>([['score', 6], ['note', 'other'], ['wishability', 3]])],
      ]),
    };
    // Nothing known of which head an import settled last: S's own, else a member's.
    expect([...aliasState(state([], bases), alias).fieldBases.get(P)!]).toEqual([['score', null], ['note', 'n'], ['wishability', 3]]);
    // R settled later than P: R's base wherever R has one.
    expect([...aliasState({ ...state([], bases), settled: new Map([[P, 2], [R1, 3]]) }, alias).fieldBases.get(P)!]).toEqual([['score', 6], ['note', 'other'], ['wishability', 3]]);
    // P settled later: P's, R's only for what P has none of; a tie is S's.
    expect([...aliasState({ ...state([], bases), settled: new Map([[P, 3], [R1, 2]]) }, alias).fieldBases.get(P)!]).toEqual([['score', null], ['note', 'n'], ['wishability', 3]]);
    expect([...aliasState({ ...state([], bases), settled: new Map([[P, 3], [R1, 3]]) }, alias).fieldBases.get(P)!]).toEqual([['score', null], ['note', 'n'], ['wishability', 3]]);
    expect(aliasState(state([]), alias).fieldBases.has(P)).toBe(false);
  });
});

describe('planImport with an alias (C1, C2 as pure decisions)', () => {
  const n = '5000001';
  const P = ph('mfc', n);
  const alias = new Map([[R1, P]]);
  const o1 = occ(n, 1);
  // Import 1 held N under ph(N), Count 1, score 7; the app then added a copy and wrote score 9 under R.
  const st = state([...copy(o1, P), up(`occ/${o1}/origin`, { site: 'mfc', native_id: n, ordinal: 1 }), ...copy(APP, R1), up(`uf/${P}/score`, { score: 7 }, OLD), up(`uf/${R1}/score`, { score: 9 }, NEW)], {
    rowBases: new Map([[n, row(n, P, 1, { score: 7 })]]),
    copyBases: new Map([[o1, { head: P, kind: 'owned', removed: false }]]),
    fieldBases: new Map([[P, new Map<'score' | 'note' | 'wishability', number | string | null>([['score', 7]])]]),
  });
  const rows = [row(n, P, 2, { score: 8 })];
  const plan = (a?: Map<string, string>) => planImport({ state: st, rows, keepIds: [], importNumber: 2, exportDate: '2026-10-10', occId: occ, alias: a });

  it("with the alias: the app's copy counts (no copy made) and its newer 9 meets MFC's 8 as a conflict", () => {
    const p = plan(alias);
    expect(p.stats).toMatchObject({ occurrencesAdded: 0, conflictsRaised: 1 });
    expect(p.conflicted).toEqual([P]);
    expect(p.writes.filter((w) => w.facetKey.startsWith('occ/') || w.facetKey.startsWith('uf/'))).toEqual([]);
    // The row base keeps naming ph(N) (the BASE RULE), unchanged rows are not saved again.
    expect(p.rowBases).toEqual([]);
  });

  it('without it (the mutant "count and read ph only"): a third copy and 8 over the member 9', () => {
    const p = plan();
    expect(p.stats.occurrencesAdded).toBe(1);
    expect(p.writes.some((w) => w.facetKey === `uf/${P}/score` && w.payload.includes('"score":8'))).toBe(true);
  });

  it('a changed row is saved with its own head, not S', () => {
    const real = '6000001';
    const m = state([], { rowBases: new Map([[real, row(real, R1)]]) });
    const p = planImport({
      state: { ...m, rowBases: new Map([[real, row(real, R1)], [n, row(n, P)]]) },
      rows: [row(real, R1), row(n, P, 2)],
      keepIds: [],
      importNumber: 2,
      exportDate: '2026-10-10',
      occId: occ,
      alias: new Map([[P, R1]]),
    });
    expect(p.figures).toEqual([R1]);
    expect(p.rowBases).toEqual([row(n, P, 2)]);
  });

  it("an item a member head had before the alias ends; the figure's item is raised under S", () => {
    const item = { head: R1, rev: 'i1.x', raised: 1, side: '{}', comps: { counts: 'nochange', score: 'nochange', note: 'nochange', wishability: 'nochange', details: {} } };
    const withItem: ImportState = { ...st, items: new Map([[R1, item]]), facets: new Map([...st.facets, [`imp/mfc/figure/${R1}`, up(`imp/mfc/figure/${R1}`, { rev: 'i1.x' })]]) };
    const p = planImport({ state: withItem, rows, keepIds: [], importNumber: 2, exportDate: '2026-10-10', occId: occ, alias });
    expect(p.items.end).toContain(R1);
    expect(p.writes).toContainEqual({ facetKey: `imp/mfc/figure/${R1}`, op: 'delete', payload: '' });
    expect(p.pending.map((e) => e.head)).toEqual([P]);
  });

  it("a figure refused as beyond keeps its member's item pending", () => {
    const item = { head: R1, rev: 'i1.x', raised: 1, side: '{}', comps: { counts: 'nochange', score: 'nochange', note: 'nochange', wishability: 'nochange', details: {} } };
    // Row n's base names R2 while it now decides under ph(n): a move, refused.
    const moved: ImportState = { ...st, rowBases: new Map([[n, row(n, R2)]]), items: new Map([[R1, item]]), facets: new Map([...st.facets, [`imp/mfc/figure/${R1}`, up(`imp/mfc/figure/${R1}`, { rev: 'i1.x' })]]) };
    const p = planImport({ state: moved, rows, keepIds: [], importNumber: 2, exportDate: '2026-10-10', occId: occ, alias });
    expect(p.beyond).toContain(P);
    expect(p.items.end).toEqual([]);
    expect(p.pending.map((e) => e.head)).toContain(R1);
  });
});

describe('the late-edit replay decides an aliased figure as the import did', () => {
  const n = '5000001';
  const P = ph('mfc', n);
  const alias = new Map([[R1, P]]);
  const o1 = occ(n, 1);
  const st = state([...copy(o1, P), up(`occ/${o1}/origin`, { site: 'mfc', native_id: n, ordinal: 1 }), ...copy(APP, R1), up(`uf/${P}/score`, { score: 7 }, OLD), up(`uf/${R1}/score`, { score: 9 }, NEW)], {
    rowBases: new Map([[n, row(n, P, 1, { score: 7 })]]),
    copyBases: new Map([[o1, { head: P, kind: 'owned', removed: false }]]),
    fieldBases: new Map([[P, new Map<'score' | 'note' | 'wishability', number | string | null>([['score', 7]])]]),
  });
  const rows = [row(n, P, 2, { score: 8 })];
  const input = { state: st, rows, keepIds: [], importNumber: 2, exportDate: '2026-10-10', occId: occ };

  it('the frame names the alias and the copy under R; decideAgain with no late edit is the decision the import made', () => {
    const made = planImport({ ...input, alias });
    const before = frameBefores(st, made.figures, made.exportRows, alias).get(P)!;
    expect(before.alias).toEqual([R1]);
    expect(before.occs).toEqual([o1, APP].sort());
    expect(before.rows).toEqual(rows);
    const pre = new Map([...st.facets].filter(([k]) => figureKeys(P, before.occs, before.alias).includes(k)));
    expect(pre.has(`uf/${R1}/score`)).toBe(true);
    const again = decideAgain({ importNumber: 2, exportDate: '2026-10-10', before }, P, pre, [], occ);
    expect(sameDecision(again, made)).toBe(true);
    // The mutant "frame without the alias": the replay decides another figure.
    const { alias: _dropped, ...bare } = before;
    expect(sameDecision(decideAgain({ importNumber: 2, exportDate: '2026-10-10', before: bare }, P, pre, [], occ), made)).toBe(false);
  });

  it('no alias: the frame has no alias key', () => {
    const made = planImport(input);
    expect(frameBefores(st, made.figures, made.exportRows).get(P)!).not.toHaveProperty('alias');
  });

  it('a frame stored before this change (no alias key, through jsonb) replays exactly as the import then decided, though copies under R exist now', () => {
    // What 9c06055 wrote: the un-aliased decision and its frame, as import_frame.before holds it.
    const then = planImport(input);
    const stored = JSON.parse(JSON.stringify(frameBefores(st, then.figures, then.exportRows).get(P)!)) as FrameBefore;
    expect(Object.keys(stored)).not.toContain('alias');
    const pre = new Map([...st.facets].filter(([k]) => figureKeys(P, stored.occs, stored.alias).includes(k)));
    const again = decideAgain({ importNumber: 2, exportDate: '2026-10-10', before: stored }, P, pre, [], occ);
    // The stored group (none) decides, never what the heads mean now: the replay is the decision as it was.
    expect(sameDecision(again, then)).toBe(true);
    expect(sameDecision(again, planImport({ ...input, alias }))).toBe(false);
  });
});
