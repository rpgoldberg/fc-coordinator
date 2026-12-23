// coordinator.v1.ImportService.ImportMfcExport: import a user's MFC export, the first time or
// again (MG-1, WK-14a and WK-14b). Online only: the client has pushed its outbox first
// (import.proto ONLINE ONLY).
//
// Imports take turns: a process works on one at a time, and the others wait in the order they came,
// without a connection. A full line, or a turn that does not come in time, is UNAVAILABLE.
//
//   1. Read the export by header (./rows.ts): a missing ID or Status column, a cell that is not
//      what its column holds, csv_text over 2 MiB or a bad export_date is INVALID_ARGUMENT.
//   2. Resolve each MFC id to its spine head, 200 refs a call (./resolve.ts). Spine unreachable:
//      UNAVAILABLE, before anything is written; a retry is safe.
//   3. Under the user's lock, the one every Push takes, decide each row against the member's row
//      bases (./placeholder.ts: an id the spine does not know is held under its placeholder head,
//      within the placeholder budget, and named by its Title as a label), decide each figure (./plan.ts) and write
//      the result through the Push apply path (applyEvent) as ONE server transaction, its marker
//      imp/mfc/import last (sync.proto rule 7), each write versioned
//      <server instant>#<import number>#<reserved server device> and minted above the facet's own.
//
// What one import may cost the other members of this process: its copies are bounded before it is
// planned (IMPORT_LIMITS), its long loops give the event loop back every few milliseconds
// (../platform/slices.ts), and a member has one import running at a time, a second one being refused
// before it takes a pooled connection. Another process's import or Push of the member is met at the
// user's lock, which is tried, never queued for: between tries the import holds no connection, and it
// gives up after IMPORT_LOCK_TIMEOUT_MS.
//
// Refused with FAILED_PRECONDITION before anything is written: an export whose row the spine now
// resolves to another figure than the one its row base names (a merge or a move), and a conflict a
// FAVOR preference would settle. Not built yet: divergence items, align-MFC entries and their
// acknowledgements, and the replay of a late edit, which ./holds.ts holds instead. The answers to
// the items this import raises are applied in Push (./answers.ts).
import { createSecretKey, type KeyObject } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { create } from '@bufbuild/protobuf';
import { Code, ConnectError, type ConnectRouter, type HandlerContext } from '@connectrpc/connect';
import {
  ImportAnswer,
  ImportMfcExportResponseSchema,
  ImportReviewGroupSchema,
  ImportReviewItemSchema,
  ImportReviewKind,
  ImportService,
  UnresolvedMfcRowSchema,
  importMarkerKey,
  importPrefKey,
  type ImportMfcExportRequest,
  type ImportMfcExportResponse,
} from '@figurecollecting/fc-api-contract';
import type { SpineCatalog } from '../connect/catalog.js';
import { kCallerDevice, kCallerSubject } from '../connect/identity.js';
import { errorCause } from '../platform/errorCause.js';
import { each, inSlices } from '../platform/slices.js';
import {
  FeedTransaction,
  LOCK_NOT_AVAILABLE,
  applyEvent,
  applyEvents,
  boundLockWaits,
  feedHead,
  readFacet,
  serverNow,
  transaction,
  tryLockUser,
  type SyncPool,
} from '../sync/store.js';
import { KeyedSerialiser, QueueFull } from '../sync/serialise.js';
import { aliasOfSteps, aliasSteps, heldSteps } from './alias.js';
import { DEFAULT_DEMAND_DAILY_QUOTA, recordDemand } from './demand.js';
import { knownHeads, recordKnown } from './known.js';
import { importOccId } from './occ.js';
import { decideRowsSteps, isPlaceholderOf, labelSteps } from './placeholder.js';
import { CHANGE_ITEM_PREFIX, FIGURE_ITEM_PREFIX, planSteps } from './plan.js';
import { frameSteps, type FrameBefore } from './replay.js';
import { resolveMfcIds } from './resolve.js';
import type { Row } from './figure.js';
import { exportSteps, type ExportError, type ExportRow } from './rows.js';
import { copyFacetsHeld, lastImportNumber, lastSettled, placeholderBases, readImportState, recordRun, saveBases, saveExportRows } from './store.js';
import { importVersion, writeVersion } from './version.js';

/** import.proto ImportMfcExportRequest.csv_text: at most 2 MiB of UTF-8. */
export const MAX_CSV_BYTES = 2 * 1024 * 1024;
/** The import waits this long for its user's lock, then answers UNAVAILABLE, as a Push does. */
export const IMPORT_LOCK_TIMEOUT_MS = 5_000;
export interface ImportLimits {
  /** Copies the planned rows state, a row of Count 0 counting as one. */
  copies: number;
  /** Copy facets the member holds, removed copies and those this import adds included: what an import reads into memory. */
  heldFacets: number;
}
/**
 * The most one import works on. A real list is about 1,000 rows of Count 1 to 3. `copies` is chosen by
 * measurement in a 512 MB scope: at 20,000 a turn of the event loop took at most 65 ms of CPU and the
 * process stayed under 300 MB; at 40,000 it did not (99,000 took 11 s in one turn, and the same file
 * again ran out of memory). It is also the member's placeholder cap (./placeholder.ts), whose rows past
 * the budget are not planned and do not count. `heldFacets` is the same copies with their four facets
 * (origin, head, status, filing). An import that would take the member past it is refused, so importing
 * does not by itself lock a member out.
 */
export const IMPORT_LIMITS: ImportLimits = Object.freeze({ copies: 20_000, heldFacets: 80_000 });
/** Imports that may work or wait in this process: one works, the others hold their file's text and nothing else. */
export const IMPORTS_IN_LINE = 9;
/** An import waits this long for its turn: with its own work after it, still inside the app's 120 s. */
export const IMPORT_TURN_TIMEOUT_MS = 60_000;
const SITE = 'mfc';
/** Passes (lookup, pre-write, transaction) an import makes while its known ids keep missing under the lock; then UNAVAILABLE. */
export const KNOWN_PASSES = 3;
/** Thrown under the lock when a placeholder the import maps to its real head is not in mfc_known: the transaction rolls back. */
const NOT_RECORDED = new Error('a known id was not recorded before the lock');
/** Thrown when the user's lock is not free: the transaction rolls back and gives its connection up. */
const LOCK_HELD = new Error("the user's lock is held elsewhere");
/** Between two tries at the user's lock. */
const LOCK_RETRY_MS = 100;
const writesHeld = (): ConnectError => new ConnectError("this user's writes are held elsewhere: retry later", Code.Unavailable);
const DATE = /^(\d{4})-(\d{2})-(\d{2})$/;

export interface ImportRoutesDeps {
  db: SyncPool;
  /** `null` = SPINE_READ_URL unset: an import that has ids to resolve answers UNAVAILABLE. */
  spineRead: SpineCatalog | null;
  /** The import occ-id key (IMPORT_OCC_ID_KEY); `null` = unset, and every import answers UNAVAILABLE. */
  occIdKey: Uint8Array | null;
  /** The clock export_date is checked against and the spine's now_iso. */
  now?: () => Date;
  lockTimeoutMs?: number;
  turnTimeoutMs?: number;
  /** NEW MFC ids a member's imports may queue a UTC day (DEMAND_DAILY_QUOTA, ./demand.ts); unset = the default. */
  demandQuota?: number;
  /** Unset = IMPORT_LIMITS. */
  limits?: ImportLimits;
  /** The app's logger: an unexpected failure's cause (../platform/errorCause.ts). Unset = silent. */
  log?: ImportLog;
}

export type ImportLog = (level: 'error', fields: Record<string, unknown>, message: string) => void;

const invalid = (message: string): ConnectError => new ConnectError(message, Code.InvalidArgument);

/** export_date: "YYYY-MM-DD", a calendar date, no later than the server's UTC date plus one day. */
function checkExportDate(value: string, now: Date): void {
  const m = DATE.exec(value);
  if (m === null) throw invalid('export_date must be "YYYY-MM-DD"');
  const [y, mo, d] = [Number(m[1]), Number(m[2]) - 1, Number(m[3])];
  const day = new Date(Date.UTC(y, mo, d));
  if (day.getUTCFullYear() !== y || day.getUTCMonth() !== mo || day.getUTCDate() !== d) throw invalid('export_date is not a calendar date');
  // MFC stamps the date in its own zone, which can run a day ahead of UTC; anything later is a typo.
  if (day.getTime() > Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() + 1)) {
    throw invalid('export_date is later than tomorrow, UTC');
  }
}

const amount = (n: number): string => n.toLocaleString('en-US');

/** The copies the planned rows state. A row of Count 0 is a figure to decide all the same: it counts as one. */
const statedCopies = (rows: readonly Row[]): number => rows.reduce((n, r) => n + Math.max(1, r.count), 0);

/** What an import writes for a copy it creates: its origin, head and status. */
const FACETS_A_COPY = 3;
/** The copies the rows state beyond their bases: about what the import will create. */
const addedCopies = (rows: readonly Row[], bases: ReadonlyMap<string, Row>): number => rows.reduce((n, r) => n + Math.max(0, r.count - (bases.get(r.id)?.count ?? 0)), 0);

const tooManyHeld = (what: string): ConnectError =>
  new ConnectError(`${what} more copies than an import can take in, copies removed earlier included`, Code.FailedPrecondition);

async function readRows(csvText: string): Promise<ExportRow[]> {
  try {
    return await inSlices(exportSteps(csvText));
  } catch (err) {
    // exportSteps throws ExportError and nothing else: the CSV reader's faults are wrapped in it.
    throw invalid((err as ExportError).message);
  }
}

export function createImportRoutes(deps: ImportRoutesDeps): (router: ConnectRouter) => void {
  const now = deps.now ?? (() => new Date());
  const lockTimeoutMs = deps.lockTimeoutMs ?? IMPORT_LOCK_TIMEOUT_MS;
  const demandQuota = deps.demandQuota ?? DEFAULT_DEMAND_DAILY_QUOTA;
  const limits = deps.limits ?? IMPORT_LIMITS;
  // One key object for every occurrence id (./occ.ts).
  const occKey = deps.occIdKey === null ? null : createSecretKey(deps.occIdKey);
  /** The members with an import working or waiting here. */
  const running = new KeyedSerialiser(1);
  const turnTimeoutMs = deps.turnTimeoutMs ?? IMPORT_TURN_TIMEOUT_MS;
  /** Every member's imports, under one key: what an import reads and plans is in memory for one of them at a time. */
  const line = new KeyedSerialiser(IMPORTS_IN_LINE);

  /** Run `work` when its turn comes, before which it holds no connection. */
  const inTurn = async <T>(work: () => Promise<T>, caller: AbortSignal): Promise<T> => {
    let began = false;
    try {
      return await line.run(
        SITE,
        () => {
          began = true;
          return work();
        },
        AbortSignal.any([caller, AbortSignal.timeout(turnTimeoutMs)]),
      );
    } catch (err) {
      if (began) throw err;
      if (caller.aborted) throw new ConnectError('the caller went away', Code.Canceled);
      throw new ConnectError('The server is busy with other imports. Nothing was changed. Try again in a minute.', Code.Unavailable);
    }
  };

  const importMfcExport = async (req: ImportMfcExportRequest, ctx: HandlerContext): Promise<ImportMfcExportResponse> => {
    const userId = ctx.values.get(kCallerSubject);
    // The edge refuses these first; this keeps a mis-wired app from importing as nobody.
    if (userId === null || ctx.values.get(kCallerDevice) === null) {
      throw new ConnectError('the import needs an authenticated, device-bound caller', Code.Unauthenticated);
    }
    const key = occKey;
    if (key === null) throw new ConnectError('the MFC import is not configured', Code.Unavailable);
    if (Buffer.byteLength(req.csvText, 'utf8') > MAX_CSV_BYTES) throw invalid('csv_text is over 2 MiB');
    checkExportDate(req.exportDate, now());
    try {
      return await running.run(userId, () => inTurn(() => importRows(req, userId, key), ctx.signal));
    } catch (err) {
      if (err instanceof QueueFull) throw new ConnectError('an import of yours is still running: retry once it is done', Code.Unavailable);
      throw err;
    }
  };

  const importRows = async (req: ImportMfcExportRequest, userId: string, key: KeyObject): Promise<ImportMfcExportResponse> => {
    const rows = await readRows(req.csvText);
    const asked = rows.filter((r) => r.reason === undefined).map((r) => r.id!);
    // The spine lookup stays outside the user's lock; what it means for each row depends on the row
    // bases, so the rows are decided under the lock (./placeholder.ts). The member's placeholder bases
    // the export no longer lists are looked up too: a figure the spine has learned is decided whole
    // even when MFC dropped its row (./alias.ts).
    const listed = new Set(asked);
    let heads = new Map<string, string>();
    const prepare = async (): Promise<void> => {
      const bases = (await placeholderBases(deps.db, userId)).filter((b) => isPlaceholderOf(b.head, b.id));
      const dropped = bases.filter((b) => !listed.has(b.id)).map((b) => b.id);
      heads = await resolveMfcIds(deps.spineRead, [...asked, ...dropped], now().toISOString());
      // What the spine resolved, for the member's placeholder row bases (INV-K, ./known.ts): in a statement
      // of its own, BEFORE the import's transaction, whose xid would join the rows to the member. A member
      // with no such base sends none. It failing fails the import whole, before anything is written.
      const held = new Set(bases.map((b) => b.id));
      await recordKnown(deps.db, userId, [...heads].filter(([id]) => held.has(id)));
    };

    const write = async (tx: Parameters<Parameters<typeof transaction>[1]>[0]): Promise<ImportMfcExportResponse> => {
      await boundLockWaits(tx, lockTimeoutMs);
      if (!(await tryLockUser(tx, userId))) throw LOCK_HELD;
      const held = await copyFacetsHeld(tx, userId, limits.heldFacets);
      if (held > limits.heldFacets) throw tooManyHeld('this collection holds');
      const importNumber = (await lastImportNumber(tx, userId)) + 1;
      const read = await readImportState(tx, userId);
      // INV-K under the lock: each id the import now decides as ph(N) with its real head R must be in
      // mfc_known as N -> R. A placeholder base committed after the pre-write (another import or a revision
      // of this member) was not recorded by it: roll back and pass again (never recorded in here).
      const owed = [...heads].filter(([id]) => {
        const base = read.rowBases.get(id);
        return base !== undefined && isPlaceholderOf(base.head, id);
      });
      if (owed.length > 0) {
        const recorded = await knownHeads(tx, owed.map(([id]) => id));
        if (owed.some(([id, R]) => recorded.get(id) !== R)) throw NOT_RECORDED;
      }
      const decided = await inSlices(decideRowsSteps(rows, heads, read.rowBases));
      const { unresolved } = decided;
      const stated = statedCopies(decided.rows);
      if (stated > limits.copies) throw invalid(`this export states ${amount(stated)} copies; one import takes at most ${amount(limits.copies)}`);
      if (held + FACETS_A_COPY * addedCopies(decided.rows, read.rowBases) > limits.heldFacets) throw tooManyHeld('with this export the collection would hold');
      // A placeholder whose id the spine now knows is one figure with its real head (./alias.ts).
      const alias = await inSlices(aliasOfSteps(decided.rows, read.rowBases, heads, await inSlices(heldSteps(read))));
      // Which head of each such figure an import settled last: its field base is MFC's last statement.
      const state = { ...read, settled: await lastSettled(tx, userId, [...new Set([...alias.keys(), ...alias.values()])]) };
      const plan = await inSlices(
        planSteps({
          state,
          rows: decided.rows,
          keepIds: decided.keepIds,
          importNumber,
          exportDate: req.exportDate,
          occId: (mfcId, ordinal) => importOccId(key, userId, mfcId, ordinal),
          alias,
        }),
      );
      if (plan.beyond.length > 0) {
        throw new ConnectError(
          `this export has rows the spine now resolves to another figure (a merge or a move), touching ${plan.beyond.length} figure(s); importing those is not built yet`,
          Code.FailedPrecondition,
        );
      }
      const pref = await readFacet(tx, userId, importPrefKey(SITE));
      const policy = pref?.op === 'upsert' ? (JSON.parse(pref.payload) as { import_policy: string }).import_policy : 'ASK';
      if (policy !== 'ASK' && plan.conflicted.length > 0) {
        throw new ConnectError(
          `import_policy ${policy} would settle ${plan.conflicted.length} conflict(s); settling by preference is not built yet: answer them, or set ASK`,
          Code.FailedPrecondition,
        );
      }

      const version = importVersion((await serverNow(tx)).iso, importNumber);
      const feed = new FeedTransaction();
      const labels = await inSlices(labelSteps(decided.created, state.facets, req.exportDate));
      // A figure value is written above the newest of the figure's heads, so the import's value shows.
      const seen = await inSlices(aliasSteps(state, alias));
      // Set-based (IMPORT-FILL U3-2): the feed and state the per-event applyEvent loop wrote, in a
      // few statements, so the lock a sibling device's Push waits on is held for about a second.
      await applyEvents(
        tx,
        userId,
        await inSlices(each([...plan.writes, ...labels], (w) => ({ ...w, version: writeVersion(version, seen.facets.get(w.facetKey)?.version) }))),
        feed,
      );
      // Each figure as the import found it: a late edit is replayed against it (./replay.ts). Each other
      // head of an aliased figure the import decided gets a frame row naming the figure, so an edit made
      // under it is late on that figure too.
      const before = await inSlices(frameSteps(state, plan.figures, plan.exportRows, alias));
      const beyond = new Set(plan.beyond);
      const settled = new Set(plan.settled);
      const others = [...alias].filter(([, S]) => !beyond.has(S));
      const frames = {
        figures: [...plan.figures, ...others.map(([m]) => m)],
        settled: [...plan.settled, ...others.filter(([, S]) => settled.has(S)).map(([m]) => m)],
        before: new Map([...before, ...others.map(([m, S]): [string, FrameBefore] => [m, { ...before.get(S)!, figure: S }])]),
      };
      const marker = importMarkerKey(SITE);
      const previous = await readFacet(tx, userId, marker);
      await applyEvent(
        tx,
        userId,
        { facetKey: marker, op: 'upsert', payload: JSON.stringify({ import: importNumber, export_date: req.exportDate }), version: writeVersion(version, previous?.version) },
        feed,
      );
      await recordRun(tx, userId, {
        importNumber,
        exportDate: req.exportDate,
        version,
        markerSeq: await feedHead(tx, userId),
        ...frames,
      });
      await saveBases(tx, userId, importNumber, {
        rows: plan.rowBases,
        rowsGone: plan.rowBasesGone,
        copies: plan.copyBases,
        fields: plan.fieldBases,
        items: plan.items,
        kept: { add: new Map(), gone: plan.keptGone },
      });
      await saveExportRows(tx, userId, plan.exportRows);
      await recordDemand(tx, userId, decided.demand, demandQuota);

      const item = (prefix: string, answers: ImportAnswer[]) => (entry: { head: string; rev: string; payload: string }) =>
        create(ImportReviewItemSchema, { facetKey: `${prefix}${entry.head}`, headId: entry.head, rev: entry.rev, answers, payload: entry.payload });
      const review = plan.pending.map(item(FIGURE_ITEM_PREFIX, [ImportAnswer.KEEP, ImportAnswer.TAKE, ImportAnswer.PER_COPY]));
      return create(ImportMfcExportResponseSchema, {
        resolved: decided.spineResolved,
        unresolved: await inSlices(
          each(unresolved, ({ row, reason }) => create(UnresolvedMfcRowSchema, { mfcId: row.rawId, status: row.rawStatus, line: row.line, reason })),
        ),
        added: plan.stats.added,
        moved: plan.stats.moved,
        unchanged: plan.stats.unchanged,
        removed: plan.stats.removed,
        keptNewer: plan.stats.keptNewer,
        facetsWritten: plan.writes.length + labels.length + 1,
        occurrencesAdded: plan.stats.occurrencesAdded,
        occurrencesStatusChanged: plan.stats.occurrencesStatusChanged,
        occurrencesRemoved: plan.stats.occurrencesRemoved,
        conflictsRaised: plan.stats.conflictsRaised,
        conflictsPending: plan.pending.length,
        importNumber,
        review:
          review.length === 0
            ? []
            : [create(ImportReviewGroupSchema, { kind: ImportReviewKind.CONFLICT, items: review, bulk: [ImportAnswer.KEEP, ImportAnswer.TAKE] })],
        applied: plan.applied.map(item(CHANGE_ITEM_PREFIX, [ImportAnswer.UNDO, ImportAnswer.DISMISS])),
      });
    };

    /** The transaction, begun again while another process holds the user's lock: it waits here, without a connection. */
    const writeOnceFree = async (): Promise<ImportMfcExportResponse> => {
      const until = performance.now() + lockTimeoutMs;
      for (;;) {
        try {
          return await transaction(deps.db, write);
        } catch (err) {
          if (err !== LOCK_HELD) throw err;
          if (performance.now() >= until) throw writesHeld();
        }
        await sleep(LOCK_RETRY_MS);
      }
    };

    for (let pass = 1; ; pass += 1) {
      await prepare();
      try {
        return await writeOnceFree();
      } catch (err) {
        if (err === NOT_RECORDED) {
          if (pass < KNOWN_PASSES) continue;
          throw new ConnectError("this user's placeholders are changing: retry later", Code.Unavailable);
        }
        // A lock on a row: the user's own never waits (tryLockUser).
        if ((err as { code?: unknown }).code === LOCK_NOT_AVAILABLE) throw writesHeld();
        throw err;
      }
    }
  };

  const guarded = async (req: ImportMfcExportRequest, ctx: HandlerContext): Promise<ImportMfcExportResponse> => {
    try {
      return await importMfcExport(req, ctx);
    } catch (err) {
      // A ConnectError is an answer the caller is told. Anything else is a fault it sees only as
      // Connect's "internal error": the line says what failed, by name and SQLSTATE, and never a
      // value, an id or SQL (COORD-500-CAUSE).
      if (!(err instanceof ConnectError)) deps.log?.('error', { event: 'import.failed', ...errorCause(err) }, 'import failed');
      throw err;
    }
  };

  return (router: ConnectRouter) => {
    router.service(ImportService, { importMfcExport: guarded });
  };
}
