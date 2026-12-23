// An import decides its figures a PORTION at a time (./service.ts), so what it has in memory follows a
// portion and not the member's list. The figure decision of S reads S's rows, values and copies and
// nothing of another figure (./figure.ts), except through a copy that names two: one a device moved
// from S to T has S in its base and T in its head. Every portion must be read as the import found it,
// though the ones before it are written by then, so figures that share a copy share a portion.
import type { Steps } from '../platform/slices.js';

/** The figures (heads) and row ids a copy names: its head, its base's head and its origin's row. */
export interface CopyLinks {
  heads: string[];
  origin?: string;
}

export interface Portion {
  /** In head order. */
  figures: string[];
  copies: string[];
  /** Its figures' weights, and one for each copy on record. */
  weight: number;
}

/**
 * `figures` (in head order) in portions of at most `size`, figures that share a copy together; more
 * than that tied together is a portion of its own. `figureOf` gives the figure of a head, `rowOf` that
 * of a row id, undefined for one this import does not decide.
 */
export function* portionSteps(
  figures: readonly string[],
  copies: ReadonlyMap<string, CopyLinks>,
  figureOf: (head: string) => string | undefined,
  rowOf: (id: string) => string | undefined,
  weigh: (figure: string) => number,
  size: number,
): Steps<Portion[]> {
  // Tied figures are one tree each: `up` leads from a figure towards its root.
  const up = new Map<string, string>();
  const root = (S: string): string => {
    let at = S;
    for (let next = up.get(at); next !== undefined; next = up.get(at)) {
      const over = up.get(next);
      if (over !== undefined) up.set(at, over);
      at = next;
    }
    return at;
  };
  const first = new Map<string, string>();
  for (const [occ, links] of copies) {
    yield;
    for (const S of [...links.heads.map(figureOf), links.origin === undefined ? undefined : rowOf(links.origin)]) {
      if (S === undefined) continue;
      const other = first.get(occ);
      if (other === undefined) first.set(occ, S);
      else if (root(other) !== root(S)) up.set(root(S), root(other));
    }
  }
  const tied = new Map<string, Portion>();
  for (const S of figures) {
    yield;
    let group = tied.get(root(S));
    if (group === undefined) tied.set(root(S), (group = { figures: [], copies: [], weight: 0 }));
    group.figures.push(S);
    group.weight += weigh(S);
  }
  for (const [occ, S] of first) {
    yield;
    const group = tied.get(root(S))!;
    group.copies.push(occ);
    group.weight += 1;
  }
  const out: Portion[] = [];
  let open: Portion | undefined;
  for (const group of tied.values()) {
    yield;
    if (open === undefined || open.weight + group.weight > size) out.push((open = { figures: [], copies: [], weight: 0 }));
    for (const S of group.figures) open.figures.push(S);
    for (const occ of group.copies) open.copies.push(occ);
    open.weight += group.weight;
  }
  return out;
}
