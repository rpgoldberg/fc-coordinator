// Imports take turns: one works at a time in a process, the others wait in the order they came. Real
// app, no database: an import's first query says that it began and holds it there until the test lets
// it go, and with no spine it then ends with UNAVAILABLE.
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type { FastifyInstance } from 'fastify';
import { buildApp } from '../../src/app.js';
import { IMPORTS_IN_LINE, type ImportRoutesDeps } from '../../src/import/service.js';
import type { SyncPool } from '../../src/sync/store.js';
import { IMPORT_PATH } from '../helpers/syncClient.js';

const DEVICE = '0f3a5c7e-9b1d-2f4a-6c8e-0b2d4f6a8c0e';
const member = (n: number): string => `7f3a1c62-9d44-4e51-8b0a-${String(n).padStart(12, '0')}`;
const BUSY = 'The server is busy with other imports. Nothing was changed. Try again in a minute.';
const NO_SPINE = 'unavailable';

/** The members whose import began, in order, and the one let go last. */
let began: string[];
let letGo: Map<string, () => void>;
const pool: SyncPool = {
  query: (async (_sql: string, params: unknown[]) => {
    const user = params[0] as string;
    began.push(user);
    await new Promise<void>((resolve) => letGo.set(user, resolve));
    return { rows: [] };
  }) as never,
  connect: async () => {
    throw new Error('no import gets this far');
  },
};

let app: FastifyInstance | undefined;
beforeEach(() => {
  began = [];
  letGo = new Map();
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
      import: { db: pool, spineRead: null, occIdKey: new Uint8Array(32), ...deps },
      resolveIdentity: (req) => ({ sub: req.headers['x-member'] as string }),
      resolveDevice: () => DEVICE,
    },
  });
  return app;
}

const call = (n: number) => ({
  method: 'POST' as const,
  url: IMPORT_PATH,
  headers: { 'content-type': 'application/json', 'connect-protocol-version': '1', 'x-member': member(n) },
  payload: JSON.stringify({ csvText: 'ID,Status\n1,Owned\n', exportDate: '2026-09-09' }),
});
const send = async (n: number): Promise<{ code: string; message: string }> => (await app!.inject(call(n))).json();
const until = async (done: () => boolean): Promise<void> => {
  while (!done()) await new Promise((r) => setTimeout(r, 2));
};
/** Long enough for anything that could begin to have begun. */
const settle = (): Promise<void> => new Promise((r) => setTimeout(r, 60));

describe('imports take turns', () => {
  it('one works at a time, in the order they came, whoever sent them', async () => {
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
      letGo.get(member(n))!();
    }
    for (const a of answers) expect(await a).toMatchObject({ code: NO_SPINE });
  });

  it('a full line refuses the next one at once, says so, and takes imports again once one is done', async () => {
    build();
    const answers = Array.from({ length: IMPORTS_IN_LINE }, (_, n) => send(n));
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
