// Imports take turns: one works at a time in a process, the others wait in the order they are ready.
// Real app, no database: an import's transaction says that it began once it asks for the member's lock,
// and is held there until the test lets it go; it then fails, which ends the import with "internal error".
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { FastifyInstance } from 'fastify';
import { buildApp } from '../../src/app.js';
import type { SpineCatalog } from '../../src/connect/catalog.js';
import { IMPORTS_IN_LINE, IMPORT_LIMITS, IMPORT_TURN_TIMEOUT_MS, type ImportRoutesDeps } from '../../src/import/service.js';
import type { SyncPool } from '../../src/sync/store.js';
import { IMPORT_PATH } from '../helpers/syncClient.js';

const DEVICE = '0f3a5c7e-9b1d-2f4a-6c8e-0b2d4f6a8c0e';
const member = (n: number): string => `7f3a1c62-9d44-4e51-8b0a-${String(n).padStart(12, '0')}`;
const BUSY = 'The server is busy with other imports. Nothing was changed. Try again in a minute.';
/** A file with no rows asks the spine for nothing. */
const EMPTY = 'ID,Status\n';

/** The members whose import began its work, in order, and how each is let go. */
let began: string[];
let letGo: Map<string, () => void>;
let connected: number;
const pool: SyncPool = {
  query: (async () => ({ rows: [] })) as never,
  connect: async () => {
    connected += 1;
    return {
      query: async (sql: string, params: unknown[] = []) => {
        if (!sql.startsWith('SELECT pg_advisory_xact_lock')) return { rows: [] };
        const user = params[1] as string;
        began.push(user);
        await new Promise<void>((resolve) => letGo.set(user, resolve));
        throw new Error('no import gets further');
      },
      release: () => {},
    } as never;
  },
};
/** While set, every spine answer waits for it. */
let slow: Promise<void> | undefined;
let asked: number;
const spine = {
  getProducts: async () => {
    asked += 1;
    await slow;
    return { productsJson: '{"products":[]}', nextPageToken: '' };
  },
} as unknown as SpineCatalog;

let app: FastifyInstance | undefined;
beforeEach(() => {
  [began, letGo, connected, slow, asked] = [[], new Map(), 0, undefined, 0];
});
afterEach(async () => {
  for (const go of letGo.values()) go();
  await app?.close();
  app = undefined;
});

function build(deps: Partial<ImportRoutesDeps> = {}): FastifyInstance {
  app = buildApp({
    db: { query: async () => ({ rows: [{ ok: 1 }] }) } as never,
    logLevel: 'silent',
    compare: {
      spineRead: null,
      initSigning: false,
      import: { db: pool, spineRead: spine, occIdKey: new Uint8Array(32), ...deps },
      resolveIdentity: (req) => ({ sub: req.headers['x-member'] as string }),
      resolveDevice: () => DEVICE,
    },
  });
  return app;
}

const call = (n: number, csvText = EMPTY) => ({
  method: 'POST' as const,
  url: IMPORT_PATH,
  headers: { 'content-type': 'application/json', 'connect-protocol-version': '1', 'x-member': member(n) },
  payload: JSON.stringify({ csvText, exportDate: '2026-09-09' }),
});
const send = async (n: number, csvText?: string): Promise<{ code: string; message: string }> => (await app!.inject(call(n, csvText))).json();
const until = (done: () => boolean): Promise<void> => vi.waitFor(() => expect(done()).toBe(true), { timeout: 10_000, interval: 2 });
/** Long enough for anything that could begin to have begun. */
const settle = (): Promise<void> => new Promise((r) => setTimeout(r, 60));

describe('imports take turns', () => {
  it('one works at a time, in the order they came, whoever sent them, the others without a connection', async () => {
    build();
    const answers: Promise<unknown>[] = [];
    for (const n of [3, 1, 2, 4]) {
      answers.push(send(n));
      await settle();
    }
    for (const [i, n] of [3, 1, 2, 4].entries()) {
      await until(() => began.length === i + 1);
      await settle();
      expect(began).toEqual([3, 1, 2, 4].slice(0, i + 1).map(member));
      expect(connected).toBe(i + 1);
      letGo.get(member(n))!();
    }
    for (const a of answers) expect(await a).toMatchObject({ code: 'internal' });
  });

  it('a full line refuses the next one at once, says so, and takes imports again once one is done', async () => {
    build();
    const answers = Array.from({ length: IMPORTS_IN_LINE }, (_, n) => send(n));
    await until(() => began.length === 1);
    await settle();
    expect(await send(100)).toEqual({ code: 'unavailable', message: BUSY });
    expect(began).toHaveLength(1);
    letGo.get(began[0]!)!();
    await until(() => began.length === 2);
    const late = send(101);
    for (let i = 1; i <= IMPORTS_IN_LINE; i += 1) {
      await until(() => began.length === i + 1);
      letGo.get(began[i]!)!();
    }
    expect(began.at(-1)).toBe(member(101));
    for (const a of [...answers, late]) expect((await a).message).not.toBe(BUSY);
  });

  it('one that has waited its time is refused and never begins; the one that works is not cut short', async () => {
    expect(IMPORT_TURN_TIMEOUT_MS).toBe(30_000);
    build({ turnTimeoutMs: 80 });
    const first = send(1);
    await until(() => began.length === 1);
    expect(await send(2)).toEqual({ code: 'unavailable', message: BUSY });
    letGo.get(member(1))!();
    // It worked for longer than a wait may take, and still ends with its own answer.
    expect((await first).message).not.toBe(BUSY);
    await settle();
    expect(began).toEqual([member(1)]);
  });

  it('one whose caller goes away while it waits never begins', async () => {
    build();
    const origin = await app!.listen({ port: 0, host: '127.0.0.1' });
    const first = send(1);
    await until(() => began.length === 1);
    const { method, headers, payload } = call(2);
    const gone = new AbortController();
    const second = fetch(`${origin}${IMPORT_PATH}`, { method, headers, body: payload, signal: gone.signal }).catch((err: unknown) => err);
    await settle();
    gone.abort();
    expect(await second).toMatchObject({ name: 'AbortError' });
    await settle();
    const third = send(3);
    await settle();
    letGo.get(member(1))!();
    await until(() => began.length === 2);
    expect(began).toEqual([member(1), member(3)]);
    letGo.get(member(3))!();
    await Promise.all([first, third]);
  });
});

describe('the ids are looked up before the turn', () => {
  const ids = (n: number): string => `ID,Status\n${Array.from({ length: n }, (_, i) => `${i + 1},Owned`).join('\n')}\n`;

  it('while a file waits for the spine, another member\'s import works', async () => {
    build();
    let answer!: () => void;
    slow = new Promise((resolve) => (answer = resolve));
    const looking = send(1, ids(1_000));
    await until(() => asked === 1);
    const other = send(2);
    await until(() => began.length === 1);
    expect(began).toEqual([member(2)]);
    letGo.get(member(2))!();
    expect(await other).toMatchObject({ code: 'internal' });
    answer();
    await until(() => began.length === 2);
    expect(asked).toBe(5);
    letGo.get(member(1))!();
    await looking;
  });

  it('those that look up count in the line, and its time runs only from then on', async () => {
    build({ turnTimeoutMs: 80 });
    let answer!: () => void;
    slow = new Promise((resolve) => (answer = resolve));
    const looking = Array.from({ length: IMPORTS_IN_LINE }, (_, n) => send(n, ids(1)));
    await until(() => asked === IMPORTS_IN_LINE);
    expect(await send(100)).toEqual({ code: 'unavailable', message: BUSY });
    await new Promise((r) => setTimeout(r, 120));
    answer();
    // It has its turn although the spine took longer than a turn may; the others wait 80 ms for theirs.
    await until(() => began.length === 1);
    await new Promise((r) => setTimeout(r, 120));
    letGo.get(began[0]!)!();
    const messages = await Promise.all(looking.map(async (a) => (await a).message));
    expect(messages.filter((m) => m === BUSY)).toHaveLength(IMPORTS_IN_LINE - 1);
  });

  it('a caller that goes away is asked for no further', async () => {
    build();
    const origin = await app!.listen({ port: 0, host: '127.0.0.1' });
    let answer!: () => void;
    slow = new Promise((resolve) => (answer = resolve));
    const { method, headers, payload } = call(1, ids(1_000));
    const gone = new AbortController();
    const sent = fetch(`${origin}${IMPORT_PATH}`, { method, headers, body: payload, signal: gone.signal }).catch((err: unknown) => err);
    await until(() => asked === 1);
    gone.abort();
    await sent;
    await settle();
    answer();
    await settle();
    expect([asked, began]).toEqual([1, []]);
  });

  it('a file of more known figures than an import takes is refused there', async () => {
    const known = { getProducts: async (refs: { sourceItem: object }[]) => ({ productsJson: JSON.stringify({ products: refs.map((r, i) => ({ productId: member(i), requestedAs: [r] })) }), nextPageToken: '' }) };
    build({ spineRead: known as unknown as SpineCatalog, limits: { ...IMPORT_LIMITS, copies: 3 } });
    expect(await send(1, ids(4))).toEqual({ code: 'invalid_argument', message: 'this export states 4 figures the catalog knows; one import takes at most 3 copies' });
    expect(began).toEqual([]);
  });
});
