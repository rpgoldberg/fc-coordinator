// An import tries its member's lock and, turned away, rolls back and waits without a connection
// (src/import/service.ts), so no session is seen waiting on the lock. What is seen is the application's
// session, idle again after the ROLLBACK.
import type pg from 'pg';

/** Until an import has been turned away at the lock `holder` holds: since its transaction began, or since now outside one. */
export async function lockTried(admin: pg.Pool, holder: pg.PoolClient): Promise<void> {
  const { rows } = await holder.query<{ since: string }>('SELECT now()::text AS since');
  for (let i = 0; i < 400; i += 1) {
    const seen = await admin.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM pg_stat_activity
        WHERE usename = 'coordinator' AND query_start > $1::timestamptz AND state = 'idle' AND query = 'ROLLBACK'`,
      [rows[0]!.since],
    );
    if (seen.rows[0]!.n > 0) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("no import was turned away at the member's lock");
}
