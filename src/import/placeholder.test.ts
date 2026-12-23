import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import type { Row } from './plan.js';
import {
  LABEL_MAX_CODE_POINTS,
  PLACEHOLDER_BUDGET,
  decideRows,
  isPlaceholderOf,
  labelWrites,
  ph,
  unph,
  type Budget,
} from './placeholder.js';
import type { ExportRow } from './rows.js';
import { IMPORT_LIMITS } from './service.js';

const golden = JSON.parse(readFileSync(new URL('../../test/fixtures/placeholder-golden.json', import.meta.url), 'utf8')) as {
  valid: { site: 'mfc'; id: string; head: string }[];
  notPlaceholders: string[];
};

describe('ph and unph (the placeholder head codec)', () => {
  it('matches the golden vectors both ways', () => {
    for (const v of golden.valid) {
      expect(ph(v.site, v.id)).toBe(v.head);
      expect(unph(v.head)).toBe(v.id);
    }
  });

  it('decodes nothing that is not a canonical placeholder head', () => {
    for (const head of golden.notPlaceholders) expect(unph(head), JSON.stringify(head)).toBeNull();
  });

  it('refuses every id off the dispatchable shape (F7)', () => {
    for (const id of ['', '0', '0123', '12345678901234567', '1e5', '１２３', '-1', '1.0', ' 1', '1 ', '0x10', '99999999999999999999']) {
      expect(() => ph('mfc', id), JSON.stringify(id)).toThrow(/placeholder/);
    }
    expect(() => ph('other' as 'mfc', '1')).toThrow(/placeholder/);
  });

  it('round-trips a sweep of ids and keeps every head a lowercase dashed uuid', () => {
    for (let k = 1; k <= 16; k += 1) {
      for (const id of [`1${'0'.repeat(k - 1)}`, '9'.repeat(k)]) {
        const head = ph('mfc', id);
        expect(head).toMatch(/^fc1d0001-[0-9a-f]{4}-8[0-9a-f]{3}-8[0-9a-f]{3}-00000000[0-9a-f]{4}$/);
        expect(unph(head)).toBe(id);
      }
    }
  });

  it('isPlaceholderOf holds only for the id the head encodes', () => {
    expect(isPlaceholderOf(ph('mfc', '61092'), '61092')).toBe(true);
    expect(isPlaceholderOf(ph('mfc', '61092'), '61093')).toBe(false);
    expect(isPlaceholderOf('00000000-0000-4000-8000-00000000eea4', '61092')).toBe(false);
  });
});

let line = 1;
const r = (id: string | null, extra: Partial<ExportRow> = {}): ExportRow => ({
  line: (line += 1),
  rawId: id ?? 'x',
  rawStatus: 'Owned',
  id,
  kind: 'owned',
  count: 1,
  fields: {},
  ...extra,
});
const base = (id: string, head: string, count = 1): [string, Row] => [id, { id, head, kind: 'owned', count, fields: {} }];
/** The demanded ids, in order. */
const demanded = (d: { demand: readonly { id: string }[] }): string[] => d.demand.map((a) => a.id);
const REAL = '00000000-0000-4000-8000-000000000099';

describe('decideRows', () => {
  it('48 rows with 41 misses: 7 resolved, 48 rows planned, none unresolved, the 41 misses demanded in line order', () => {
    const ids = Array.from({ length: 48 }, (_, i) => String(1000 + i));
    const heads = new Map(ids.filter((_, i) => i % 7 === 0).map((id) => [id, `00000000-0000-4000-8000-00000000${id}`]));
    const d = decideRows(ids.map((id) => r(id)), heads, new Map());
    expect(d.spineResolved).toBe(7);
    expect(d.rows).toHaveLength(48);
    expect(d.unresolved).toEqual([]);
    expect(demanded(d)).toEqual(ids.filter((id) => !heads.has(id)));
    expect(d.rows.filter((x) => x.head === ph('mfc', x.id)).map((x) => x.id)).toEqual(demanded(d));
    expect(d.created.map((c) => c.head)).toEqual(demanded(d).map((id) => ph('mfc', id)));
  });

  it('U3-1: each demanded id carries its row\'s status, new and kept placeholders alike, in line order', () => {
    const bases = new Map([base('2', ph('mfc', '2'))]);
    const d = decideRows([r('1', { kind: 'wished' }), r('2', { kind: 'ordered' }), r('3')], new Map(), bases);
    expect(d.demand).toEqual([
      { id: '1', kind: 'wished' },
      { id: '2', kind: 'ordered' },
      { id: '3', kind: 'owned' },
    ]);
  });

  it('BASE RULE (F1): a base naming ph(id) keeps ph(id) even when the spine now resolves the id, and demands nothing for it', () => {
    const d = decideRows([r('5'), r('6')], new Map([['5', REAL]]), new Map([base('5', ph('mfc', '5')), base('6', ph('mfc', '6'))]));
    expect(d.rows.map((x) => [x.id, x.head])).toEqual([
      ['5', ph('mfc', '5')],
      ['6', ph('mfc', '6')],
    ]);
    expect(d.spineResolved).toBe(1);
    // F17: 5 is known to the spine, so only 6 is asked for again; neither is created anew.
    expect(demanded(d)).toEqual(['6']);
    expect(d.created).toEqual([]);
  });

  it('F2: no_product with a REAL base stays on the keepIds path: unresolved, no placeholder, no demand', () => {
    const d = decideRows([r('5')], new Map(), new Map([base('5', REAL)]));
    expect(d.rows).toEqual([]);
    expect(d.keepIds).toEqual(['5']);
    expect(d.unresolved.map((u) => [u.row.id, u.reason])).toEqual([['5', 'no_product']]);
    expect(d.demand).toEqual([]);
  });

  it('a spine head for an id with a REAL base goes to the plan as the spine has it (a move is the plan\'s to refuse)', () => {
    const d = decideRows([r('5')], new Map([['5', REAL]]), new Map([base('5', '00000000-0000-4000-8000-000000000001')]));
    expect(d.rows.map((x) => x.head)).toEqual([REAL]);
  });

  it('F7: an id off the dispatchable shape is never a placeholder and never demanded', () => {
    const d = decideRows([r('12345678901234567')], new Map(), new Map());
    expect(d.rows).toEqual([]);
    expect(d.unresolved.map((u) => u.reason)).toEqual(['no_product']);
    expect(d.demand).toEqual([]);
  });

  it('keeps the export reasons and which of them keep their base', () => {
    const d = decideRows(
      [r(null, { reason: 'invalid_id' }), r('7', { reason: 'duplicate_id' }), r('8', { reason: 'invalid_count', count: null }), r('9', { reason: 'count_over_99', count: 120 })],
      new Map(),
      new Map(),
    );
    expect(d.unresolved.map((u) => u.reason)).toEqual(['invalid_id', 'duplicate_id', 'invalid_count', 'count_over_99']);
    expect(d.keepIds).toEqual(['8', '9']);
    expect(d.rows).toEqual([]);
  });

  describe('the placeholder budget (F14), in export line order', () => {
    const small: Budget = { newPerImport: 3, copiesPerImport: 10, perMember: 5 };

    it('U3-2: the real budget is 20,000 new, 20,000 copies, 20,000 a member: one import can reach the member cap, and none passes the import\'s own limit', () => {
      expect(PLACEHOLDER_BUDGET).toEqual({ newPerImport: 20_000, copiesPerImport: 20_000, perMember: 20_000 });
      expect(PLACEHOLDER_BUDGET.copiesPerImport).toBeLessThanOrEqual(IMPORT_LIMITS.copies);
    });

    describe('U3-2: where the budget bites it is taken Owned first, then Ordered, then Wished, each in line order', () => {
      const W = (id: string, extra: Partial<ExportRow> = {}) => r(id, { kind: 'wished', rawStatus: 'Wished', ...extra });
      const O = (id: string, extra: Partial<ExportRow> = {}) => r(id, { kind: 'ordered', rawStatus: 'Ordered', ...extra });

      it('at the new-placeholder limit: Owned rows past the limit in line order still get theirs; rows, demand and labels stay in line order', () => {
        const d = decideRows([W('1'), O('2'), r('3'), W('4'), r('5'), O('6')], new Map(), new Map(), small);
        expect(d.rows.map((x) => x.id)).toEqual(['2', '3', '5']);
        expect(d.unresolved.map((u) => [u.row.id, u.reason])).toEqual([
          ['1', 'no_product'],
          ['4', 'no_product'],
          ['6', 'no_product'],
        ]);
        expect(demanded(d)).toEqual(['2', '3', '5']);
        expect(d.created.map((c) => c.head)).toEqual(['2', '3', '5'].map((id) => ph('mfc', id)));
        expect(d.keepIds).toEqual(['1', '4', '6']);
      });

      it('at the member cap', () => {
        const bases = new Map([base('1', ph('mfc', '1')), base('2', ph('mfc', '2')), base('3', ph('mfc', '3'))]);
        const d = decideRows([W('10'), O('11'), r('12'), r('1'), r('2'), r('3')], new Map(), bases, small);
        expect(d.rows.map((x) => x.id)).toEqual(['11', '12', '1', '2', '3']);
        expect(d.unresolved.map((u) => u.row.id)).toEqual(['10']);
      });

      it('at the copy limit, a kept placeholder\'s added copies included', () => {
        const bases = new Map([base('1', ph('mfc', '1'), 1)]);
        const d = decideRows([W('7', { count: 4 }), W('1', { count: 5 }), r('8', { count: 3 }), O('9', { count: 3 }), r('10', { count: 3 })], new Map(), bases, small);
        // Owned 8 and 10 take 6, Ordered 9 takes 3 (9), Wished 1 would add 4 (13) and Wished 7 would take 4 (13).
        expect(d.rows.map((x) => x.id)).toEqual(['8', '9', '10']);
        expect(d.unresolved.map((u) => u.row.id)).toEqual(['7', '1']);
        expect(d.keepIds).toEqual(['7', '1']);
      });

      it('a resolved row and an export reason spend nothing and keep their place', () => {
        const d = decideRows([W('1'), r('2', { reason: 'duplicate_id' }), W('3'), r('4'), r('5')], new Map([['3', REAL]]), new Map(), { ...small, newPerImport: 2 });
        expect(d.rows.map((x) => [x.id, x.head])).toEqual([
          ['3', REAL],
          ['4', ph('mfc', '4')],
          ['5', ph('mfc', '5')],
        ]);
        expect(d.unresolved.map((u) => [u.row.id, u.reason])).toEqual([
          ['1', 'no_product'],
          ['2', 'duplicate_id'],
        ]);
        expect(d.spineResolved).toBe(1);
      });
    });

    it('stops at the new-placeholder limit; the rest stay unresolved no_product, undemanded', () => {
      const d = decideRows(['1', '2', '3', '4', '5'].map((id) => r(id)), new Map(), new Map(), small);
      expect(d.rows.map((x) => x.id)).toEqual(['1', '2', '3']);
      expect(d.unresolved.map((u) => [u.row.id, u.reason])).toEqual([
        ['4', 'no_product'],
        ['5', 'no_product'],
      ]);
      expect(demanded(d)).toEqual(['1', '2', '3']);
    });

    it('stops a row whose copies would pass the copy limit, and still takes a later row that fits', () => {
      const d = decideRows([r('1', { count: 6 }), r('2', { count: 5 }), r('3', { count: 4 })], new Map(), new Map(), small);
      expect(d.rows.map((x) => x.id)).toEqual(['1', '3']);
      expect(d.unresolved.map((u) => u.row.id)).toEqual(['2']);
    });

    it('counts only the copies a kept placeholder row adds over its base', () => {
      const bases = new Map([base('1', ph('mfc', '1'), 9), base('2', ph('mfc', '2'), 1)]);
      const d = decideRows([r('1', { count: 9 }), r('2', { count: 3 }), r('3', { count: 9 })], new Map(), bases, small);
      // 1 adds 0, 2 adds 2, 3 (new, 9) would make 11 > 10.
      expect(d.rows.map((x) => x.id)).toEqual(['1', '2']);
      expect(d.unresolved.map((u) => u.row.id)).toEqual(['3']);
      expect(d.keepIds).toEqual(['3']);
    });

    it('a kept placeholder row over the copy limit stands on its base (keepIds) and is not demanded', () => {
      const bases = new Map([base('1', ph('mfc', '1'), 1)]);
      const d = decideRows([r('1', { count: 50 })], new Map(), bases, small);
      expect(d.rows).toEqual([]);
      expect(d.keepIds).toEqual(['1']);
      expect(d.demand).toEqual([]);
    });

    it('holds a member to the per-member limit, counting the placeholder bases they already have', () => {
      const bases = new Map([base('1', ph('mfc', '1')), base('2', ph('mfc', '2')), base('3', ph('mfc', '3')), base('4', REAL)]);
      const d = decideRows(['1', '2', '3', '10', '11', '12'].map((id) => r(id)), new Map(), bases, small);
      expect(d.rows.map((x) => x.id)).toEqual(['1', '2', '3', '10', '11']);
      expect(d.unresolved.map((u) => u.row.id)).toEqual(['12']);
    });
  });
});

describe('labelWrites (F8)', () => {
  const head = ph('mfc', '61092');
  const none = new Map<string, unknown>();
  const name = (w: { payload: string }[]) => (JSON.parse(w[0]!.payload) as { name: string }).name;

  it('writes uf/{ph}/label {name} stamped at the export date for a created placeholder with a title', () => {
    const w = labelWrites([{ head, title: '  Saber 1/7  ' }], none, '2026-12-01');
    expect(w).toEqual([{ facetKey: `uf/${head}/label`, op: 'upsert', payload: JSON.stringify({ name: 'Saber 1/7', edited_at: '2026-12-01T00:00:00Z', tz: 'UTC' }) }]);
  });

  it('writes none when there is no title, a blank one, or a label facet already (upsert or delete)', () => {
    expect(labelWrites([{ head, title: undefined }, { head, title: ' \t\r\n ' }], none, '2026-12-01')).toEqual([]);
    for (const op of ['upsert', 'delete']) {
      expect(labelWrites([{ head, title: 'x' }], new Map([[`uf/${head}/label`, { op }]]), '2026-12-01')).toEqual([]);
    }
  });

  it('cuts a 10,000-character title to 200 code points, emoji counted as one', () => {
    expect([...name(labelWrites([{ head, title: 'a'.repeat(10_000) }], none, '2026-12-01'))]).toHaveLength(LABEL_MAX_CODE_POINTS);
    const emoji = name(labelWrites([{ head, title: '😀'.repeat(300) }], none, '2026-12-01'));
    expect([...emoji]).toHaveLength(200);
    expect(emoji).toBe('😀'.repeat(200));
  });

  it('turns control characters into spaces, and writes none when nothing else is left', () => {
    expect(name(labelWrites([{ head, title: 'a\u0000b\u0007c\u009f' }], none, '2026-12-01'))).toBe('a b c');
    expect(labelWrites([{ head, title: '\u0000\u0001\u001f' }], none, '2026-12-01')).toEqual([]);
  });

  it('stays under the 3,300-byte label cap at worst (every code point escaped to six bytes), and writes none off the schema', () => {
    const worst = labelWrites([{ head, title: '\ud800'.repeat(300) }], none, '2026-12-01');
    expect(worst).toHaveLength(1);
    expect(Buffer.byteLength(worst[0]!.payload, 'utf8')).toBeLessThanOrEqual(3_300);
    expect(labelWrites([{ head, title: 'x' }], none, 'not-a-date')).toEqual([]);
  });
});
