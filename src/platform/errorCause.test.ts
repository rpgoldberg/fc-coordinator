import { describe, expect, it } from 'vitest';
import { connectionLost, errorCause } from './errorCause.js';

/** node-postgres's DatabaseError: name 'error', the SQLSTATE in code, values in the message and detail. */
const pgError = (code: string) =>
  Object.assign(new Error('column "secret-title" of relation "import_export_row" does not exist'), {
    name: 'error',
    code,
    detail: 'Key (user_id)=(0b6f2d7e-0000-4000-8000-000000000001) already exists.',
    where: 'SQL statement "INSERT INTO import_export_row ..."',
  });

describe('connectionLost: a database connection that ended or could not be made', () => {
  it.each(['08006', '57P01', '57P02', '57P03', 'ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'ETIMEDOUT'])('%s is one', (code) => {
    expect(connectionLost(pgError(code))).toBe(true);
  });

  it.each(['Connection terminated unexpectedly', 'Connection terminated', 'Client has encountered a connection error and is not queryable'])('"%s", which has no code, is one', (text) => {
    expect(connectionLost(new Error(text))).toBe(true);
  });

  it('any other error is not', () => {
    for (const code of ['42703', '55P03', '57014', '57P04']) expect(connectionLost(pgError(code))).toBe(false);
    expect(connectionLost(new Error('the row says: Connection terminated'))).toBe(false);
    expect(connectionLost('Connection terminated')).toBe(false);
  });
});

describe('errorCause (COORD-500-CAUSE): the name and the SQLSTATE or Node code, never a value', () => {
  it('a database error: its name and SQLSTATE, nothing of its message, detail or statement', () => {
    const cause = errorCause(pgError('42703'));
    expect(cause).toEqual({ error: 'error', sqlstate: '42703' });
    expect(JSON.stringify(cause)).not.toMatch(/secret|0b6f2d7e|INSERT/);
  });

  it('a Node error: its system or internal code', () => {
    expect(errorCause(Object.assign(new Error('connect ECONNREFUSED 10.0.0.1:5432'), { code: 'ECONNREFUSED' }))).toEqual({ error: 'Error', sqlstate: 'ECONNREFUSED' });
    expect(errorCause(Object.assign(new TypeError('bad'), { code: 'ERR_INVALID_ARG_TYPE' }))).toEqual({ error: 'TypeError', sqlstate: 'ERR_INVALID_ARG_TYPE' });
  });

  it('leaves out a code that is neither shape, and a name that is no identifier', () => {
    expect(errorCause(Object.assign(new Error('x'), { code: 'user 0b6f2d7e' }))).toEqual({ error: 'Error' });
    expect(errorCause(Object.assign(new Error('x'), { code: 42 }))).toEqual({ error: 'Error' });
    expect(errorCause(Object.assign(new Error('x'), { code: '4270' }))).toEqual({ error: 'Error' });
    expect(errorCause(Object.assign(new Error('x'), { code: `E${'X'.repeat(64)}` }))).toEqual({ error: 'Error' });
    expect(errorCause(Object.assign(new Error('x'), { name: 'title: Saber 1/7' }))).toEqual({ error: 'Error' });
    expect(errorCause(Object.assign(new Error('x'), { name: 'n'.repeat(65) }))).toEqual({ error: 'Error' });
  });

  it('a thrown non-Error: its type only', () => {
    expect(errorCause('secret string')).toEqual({ error: 'string' });
    expect(errorCause({ code: '42703', name: 'error' })).toEqual({ error: 'object', sqlstate: '42703' });
    expect(errorCause(null)).toEqual({ error: 'null' });
    expect(errorCause(undefined)).toEqual({ error: 'undefined' });
  });
});
