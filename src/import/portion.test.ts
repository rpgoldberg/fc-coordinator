import { describe, expect, it } from 'vitest';
import { finish } from '../platform/slices.js';
import { portionSteps, type CopyLinks } from './portion.js';

const cut = (figures: string[], copies: Record<string, CopyLinks>, size: number, { rows = {}, weights = {} }: { rows?: Record<string, string>; weights?: Record<string, number> } = {}) =>
  finish(
    portionSteps(
      figures,
      new Map(Object.entries(copies)),
      (head) => (figures.includes(head) ? head : undefined),
      (id) => rows[id],
      (S) => weights[S] ?? 1,
      size,
    ),
  );

describe('portionSteps', () => {
  it('cuts the figures in order, each portion up to the size and no further', () => {
    expect(cut(['a', 'b', 'c', 'd', 'e'], {}, 2)).toEqual([
      { figures: ['a', 'b'], copies: [], weight: 2 },
      { figures: ['c', 'd'], copies: [], weight: 2 },
      { figures: ['e'], copies: [], weight: 1 },
    ]);
    expect(cut([], {}, 2)).toEqual([]);
  });

  it('counts a copy on record as one, and a figure as its weight', () => {
    const copies = { x: { heads: ['a'] }, y: { heads: ['a', 'a'], origin: '1' }, z: { heads: ['b'] } };
    expect(cut(['a', 'b', 'c'], copies, 5, { rows: { 1: 'a' } }).map((p) => [p.figures, p.copies, p.weight])).toEqual([
      [['a', 'b'], ['x', 'y', 'z'], 5],
      [['c'], [], 1],
    ]);
    expect(cut(['a', 'b'], {}, 5, { weights: { a: 5 } }).map((p) => p.weight)).toEqual([5, 1]);
  });

  it.each([
    ['its head and its base', { x: { heads: ['a', 'd'] } }],
    ['its head and its origin', { x: { heads: ['a'], origin: '4' } }],
    ['its base and its origin, the head outside', { x: { heads: ['elsewhere', 'a'], origin: '4' } }],
  ] as [string, Record<string, CopyLinks>][])('figures that a copy names by %s share a portion', (_name, copies) => {
    expect(cut(['a', 'b', 'c', 'd'], copies, 3, { rows: { 4: 'd' } }).map((p) => p.figures)).toEqual([['a', 'd'], ['b', 'c']]);
  });

  it('ties a chain of copies together, in whatever order they come, however far past the size', () => {
    const copies = { w: { heads: ['d', 'e'] }, x: { heads: ['a', 'b'] }, y: { heads: ['c', 'd'] }, z: { heads: ['b', 'c'] } };
    expect(cut(['a', 'b', 'c', 'd', 'e', 'f'], copies, 2).map((p) => [p.figures, p.weight])).toEqual([
      [['a', 'b', 'c', 'd', 'e'], 9],
      [['f'], 1],
    ]);
  });

  it('leaves out a copy that names no figure it was given', () => {
    expect(cut(['a'], { x: { heads: ['elsewhere'], origin: '9' } }, 3)).toEqual([{ figures: ['a'], copies: [], weight: 1 }]);
  });
});
