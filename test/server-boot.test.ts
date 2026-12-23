// The entrypoint run as a process, for the issuer wiring server.ts holds: it is outside the
// coverage gate, so without this a boot line or a verifier that lost an issuer leaves the suite green.
// No database is reached: the pool connects on first query, and the demand sweep is off.
import { spawn } from 'node:child_process';
import { createServer as createTcpServer, type AddressInfo, type Socket } from 'node:net';
import { createServer } from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { TEST_ORIGIN, makeDeviceKey, makeIssuer, makeProof, serveJwks } from './helpers/auth.js';

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const OLD = 'https://auth.mindsignals1.com/application/o/fc-coordinator/';
const NEW = 'https://login.figurecollecting.com/application/o/fc-coordinator/';

let closers: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const close of closers) await close();
  closers = [];
});

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

/** Start src/server.ts and wait until it listens or exits. */
async function boot(env: Record<string, string>) {
  const port = await freePort();
  const child = spawn(process.execPath, ['--import', 'tsx', 'src/server.ts'], {
    cwd: REPO,
    env: {
      PATH: process.env['PATH'],
      COORDINATOR_HOST: '127.0.0.1',
      COORDINATOR_PORT: String(port),
      COORDINATOR_ROUTE_PREFIX: '',
      COORDINATOR_PUBLIC_ORIGIN: TEST_ORIGIN,
      DEMAND_TOPUP_EVERY_MS: '0',
      PGHOST: '127.0.0.1',
      PGPORT: '1',
      ...env,
    },
  });
  let out = '';
  const exited = new Promise<number | null>((resolve) => child.on('close', resolve));
  const listening = new Promise<'listening'>((resolve) => {
    const read = (chunk: Buffer): void => {
      out += chunk.toString('utf8');
      if (out.includes('Server listening')) resolve('listening');
    };
    child.stdout.on('data', read);
    child.stderr.on('data', read);
  });
  closers.push(async () => {
    child.kill('SIGKILL');
    await exited;
  });
  const state = await Promise.race([listening, exited]);
  return { state, child, exited, out: () => out, base: `http://127.0.0.1:${port}` };
}

describe('the process entrypoint', () => {
  it.each([
    ['one issuer', OLD, [OLD]],
    ['two issuers', `${OLD},${NEW}`, [OLD, NEW]],
  ])('names %s on the boot line and verifies with exactly those', async (_label, configured, accepted) => {
    const issuer = await makeIssuer();
    const jwks = await serveJwks(issuer.jwksBody);
    closers.push(() => jwks.close());
    const server = await boot({
      OIDC_ISSUER: configured,
      OIDC_AUDIENCE: issuer.audience,
      OIDC_JWKS_URI: jwks.url.href,
    });
    expect(server.state, server.out()).toBe('listening');

    const line = server
      .out()
      .split('\n')
      .filter((l) => l.startsWith('{'))
      .map((l) => JSON.parse(l) as Record<string, unknown>)
      .find((l) => l['msg'] === 'coordinator starting');
    expect(line?.['oidc_issuers']).toBe(configured);

    // An accepted token gets past the identity check to the nonce challenge; a refused one does not.
    // The enrolment route, because it is challenged before any device lookup.
    const key = await makeDeviceKey();
    for (const iss of [OLD, NEW, 'https://third.test.invalid/']) {
      const accessToken = await issuer.mint({}, { issuer: iss });
      const proof = await makeProof(key, { htm: 'POST', htu: `${TEST_ORIGIN}/auth/devices`, accessToken });
      const res = await fetch(`${server.base}/auth/devices`, {
        method: 'POST',
        headers: { authorization: `DPoP ${accessToken}`, dpop: proof },
      });
      expect(res.status).toBe(401);
      expect(res.headers.get('www-authenticate'), iss).toContain(
        accepted.includes(iss) ? 'error="use_dpop_nonce"' : 'error="invalid_token"',
      );
    }
  });

  it('/healthz has a connection of its own: a database that never answers is reported in time, probe after probe', async () => {
    // Accepts every connection and says nothing. On the shared pool, which has no time limit, a probe would wait for good.
    const sockets = new Set<Socket>();
    const silent = createTcpServer((socket) => {
      sockets.add(socket);
      socket.on('error', () => {});
    });
    await new Promise<void>((resolve) => silent.listen(0, '127.0.0.1', resolve));
    closers.push(async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => silent.close(resolve));
    });
    const server = await boot({
      OIDC_ISSUER: OLD,
      OIDC_AUDIENCE: 'fc-coordinator',
      OIDC_JWKS_URI: 'http://127.0.0.1:1/jwks',
      PGPORT: String((silent.address() as AddressInfo).port),
    });
    expect(server.state, server.out()).toBe('listening');
    for (let probe = 0; probe < 2; probe += 1) {
      const res = await fetch(`${server.base}/healthz`, { signal: AbortSignal.timeout(20_000) });
      expect(res.status).toBe(503);
      expect(await res.json()).toMatchObject({ status: 'degraded', db: 'down' });
    }
  });

  it('ends with code 0 on SIGTERM, after closing the connections of both pools', async () => {
    // Just enough of the Postgres protocol to connect and answer every statement with no rows.
    // A pool that is closed says Terminate ('X') on each connection; a process that just exits does not.
    const reply = (type: string, body = Buffer.alloc(0)): Buffer => {
      const head = Buffer.alloc(5);
      head.write(type);
      head.writeInt32BE(body.length + 4, 1);
      return Buffer.concat([head, body]);
    };
    const ready = reply('Z', Buffer.from('I'));
    const done = Buffer.concat([reply('C', Buffer.from('SELECT 0\0')), ready]);
    let opened = 0;
    let terminated = 0;
    const database = createTcpServer((socket) => {
      opened += 1;
      let started = false;
      let pending = Buffer.alloc(0);
      socket.on('error', () => {});
      socket.on('data', (chunk: Buffer) => {
        pending = Buffer.concat([pending, chunk]);
        for (;;) {
          const at = started ? 1 : 0; // the first message has no type byte
          if (pending.length < at + 4) return;
          const size = at + pending.readInt32BE(at);
          if (pending.length < size) return;
          const type = started ? String.fromCharCode(pending[0]!) : 'startup';
          pending = pending.subarray(size);
          started = true;
          if (type === 'startup') socket.write(Buffer.concat([reply('R', Buffer.alloc(4)), ready]));
          else if (type === 'Q') socket.write(done);
          else if (type === 'S') socket.write(Buffer.concat([reply('1'), reply('2'), reply('n'), done]));
          else if (type === 'X') terminated += 1;
        }
      });
    });
    await new Promise<void>((resolve) => database.listen(0, '127.0.0.1', resolve));
    closers.push(() => new Promise((resolve) => void database.close(() => resolve())));
    const issuer = await makeIssuer();
    const jwks = await serveJwks(issuer.jwksBody);
    closers.push(() => jwks.close());
    const server = await boot({
      OIDC_ISSUER: OLD,
      OIDC_AUDIENCE: issuer.audience,
      OIDC_JWKS_URI: jwks.url.href,
      PGPORT: String((database.address() as AddressInfo).port),
    });
    expect(server.state, server.out()).toBe('listening');

    expect((await fetch(`${server.base}/healthz`)).status).toBe(200);
    expect(opened).toBe(1);
    // An enrolment past its nonce challenge reads the devices, on the service's pool.
    const key = await makeDeviceKey();
    const accessToken = await issuer.mint({}, { issuer: OLD });
    const enrol = async (nonce?: string): Promise<Response> =>
      fetch(`${server.base}/auth/devices`, {
        method: 'POST',
        headers: {
          authorization: `DPoP ${accessToken}`,
          dpop: await makeProof(key, { htm: 'POST', htu: `${TEST_ORIGIN}/auth/devices`, accessToken, ...(nonce !== undefined ? { nonce } : {}) }),
        },
      });
    await enrol((await enrol()).headers.get('dpop-nonce')!);
    expect(opened, server.out()).toBe(2);

    expect(terminated).toBe(0);
    server.child.kill('SIGTERM');
    expect(await server.exited, server.out()).toBe(0);
    await expect.poll(() => terminated).toBe(2); // the last bytes can be read after the exit is seen
  });

  it('exits before it listens when OIDC_ISSUER is malformed', async () => {
    const server = await boot({
      OIDC_ISSUER: `${OLD},${OLD}`,
      OIDC_AUDIENCE: 'fc-coordinator',
      OIDC_JWKS_URI: 'http://127.0.0.1:1/jwks',
    });
    expect(server.state).toBe(1);
    expect(server.out()).toContain('OIDC_ISSUER names the same issuer more than once');
  });
});
