// COORD-500-CAUSE: what an unexpected error may put on a log line. An error's message, detail, hint,
// where and query text can quote a value, an id or SQL (a database error's always may), so none of
// them is kept: only the error's name, when it is an identifier, and its code, when it is a SQLSTATE
// or a Node error code. The field is `sqlstate`, never `code`: the service logger redacts a key named
// code (./demand-dispatch.ts set the name).

/** SQLSTATE: five digits or capital letters (42703 undefined_column, 55P03 lock_not_available). */
const SQLSTATE = /^[0-9A-Z]{5}$/;
/** A Node system or internal error code: ECONNREFUSED, ERR_INVALID_ARG_TYPE. */
const NODE_CODE = /^(?:E[A-Z0-9]{1,32}|ERR_[A-Z0-9_]{1,60})$/;
const NAME = /^[A-Za-z][A-Za-z0-9_]{0,63}$/;

export interface ErrorCause {
  /** The error's name ('error' for node-postgres's DatabaseError); for a thrown non-Error, its type. */
  error: string;
  /** The SQLSTATE or Node code, when the error carries one of that shape. */
  sqlstate?: string;
}

/** SQLSTATE class 08 and the server's own shutdowns; node's socket errors; node-postgres's errors for a connection that ended, which carry no code. */
const LOST_CODE = /^(?:08...|57P0[123]|ECONNRESET|ECONNREFUSED|EPIPE|ETIMEDOUT)$/;
const LOST_TEXT = /^(?:Connection terminated|Client has encountered a connection error)/;

/** Whether the database connection was lost or could not be made: the same call may work a moment later. */
export function connectionLost(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const { code } = err as { code?: unknown };
  return typeof code === 'string' ? LOST_CODE.test(code) : LOST_TEXT.test(err.message);
}

export function errorCause(err: unknown): ErrorCause {
  const error = err instanceof Error ? (NAME.test(err.name) ? err.name : 'Error') : err === null ? 'null' : typeof err;
  const code = typeof err === 'object' && err !== null ? (err as { code?: unknown }).code : undefined;
  return typeof code === 'string' && (SQLSTATE.test(code) || NODE_CODE.test(code)) ? { error, sqlstate: code } : { error };
}
