// coordinator.v1.ImportService.ImportMfcExport: import a user's MFC export, the first time or
// again (MG-1, WK-14a and WK-14b). Online only: the client has pushed its outbox first
// (import.proto ONLINE ONLY).
//
// Imports take turns: a process works on one at a time (step 3), and the others wait in line without a
// connection, their ids looked up. A full line, or a turn that does not come in time, is UNAVAILABLE.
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
// What one import may cost the other members of this process: it reads the figures of its own file and
// of the last import, never all the member holds, within IMPORT_LIMITS; its long loops give the event
// loop back every few milliseconds (../platform/slices.ts); and a member's second import is refused
// while the first works or waits. It queues for the user's lock as a Push does, so the member's
// devices cannot keep it out: one import at a time makes that one waiting connection at most.
//
// Refused with FAILED_PRECONDITION before anything is written: an export whose row the spine now
// resolves to another figure than the one its row base names (a merge or a move), and a conflict a
// FAVOR preference would settle. Not built yet: divergence items, align-MFC entries and their
// acknowledgements, and the replay of a late edit, which ./holds.ts holds instead. The answers to
// the items this import raises are applied in Push (./answers.ts).
import { createSecretKey, type KeyObject } from 'node:crypto';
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
import { connectionLost, errorCause } from '../platform/errorCause.js';
import { batches, each, inSlices } from '../platform/slices.js';
import {
  FeedTransaction,
  LOCK_NOT_AVAILABLE,
  applyEvent,
  applyEvents,
  boundLockWaits,
  feedHead,
  lockUser,
  readFacet,
  serverNow,
  transaction,
  type Facet,
  type SyncPool,
} from '../sync/store.js';
import { KeyedSerialiser, QueueFull } from '../sync/serialise.js';
import { aliasOfSteps, aliasSteps, figuresSteps, membersOf } from './alias.js';
import { DEFAULT_DEMAND_DAILY_QUOTA, recordDemand } from './demand.js';
import { knownHeads, recordKnown } from './known.js';
import { importOccId } from './occ.js';
import { decideRowsSteps, isPlaceholderOf, labelKey, labelSteps, unph } from './placeholder.js';
import { CHANGE_ITEM_PREFIX, FIGURE_ITEM_PREFIX, groupBy, planSteps, type Entry, type Plan } from './plan.js';
import { portionSteps } from './portion.js';
import { frameSteps } from './replay.js';
import { resolveMfcIds } from './resolve.js';
import { byId, bytewise, type Row } from './figure.js';
import { exportSteps, type ExportError, type ExportRow } from './rows.js';
import {
  frameRow,
  headsWithValues,
  lastImportNumber,
  lastSettled,
  placeholderBases,
  readCopyLinks,
  readFacets,
  readItemsAndKept,
  readPortion,
  readRowBases,
  recordRun,
  saveBases,
  saveExportRows,
  type Frame,
} from './store.js';
import { importVersion, writeVersion } from './version.js';
import type { Write } from './writes.js';

/** import.proto ImportMfcExportRequest.csv_text: at most 2 MiB of UTF-8. */
export const MAX_CSV_BYTES = 2 * 1024 * 1024;
/** The import waits this long for its user's lock, then answers UNAVAILABLE, as a Push does. */
export const IMPORT_LOCK_TIMEOUT_MS = 5_000;
export interface ImportLimits {
  /** Copies the planned rows state, a row of Count 0 counting as one. */
  copies: number;
  /** Copies on record of the figures it decides on (this file's and the last import's), removed ones and those it adds included. */
  copiesOnRecord: number;
  /** Rows it decides and rows the last imports left, one a figure id: those that stand because their Count cannot be read included. */
  figures: number;
  /** Figure items that may await an answer after it. */
  items: number;
  /** What is read, decided and written together (./portion.ts), and so in memory at once: figures, the copies their rows state and their copies on record. */
  portion: number;
  /** The most of it that may be tied together, and so is one portion whatever `portion` says. */
  tied: number;
}
/**
 * The most one import works on. A real list is about 1,000 rows of Count 1 to 3. `copies` is also the
 * member's placeholder cap (./placeholder.ts), whose rows past the budget are not planned and do not
 * count. `copiesOnRecord` and `figures` are two such lists, one replacing the other. What a member holds
 * beside those figures is not read and has no limit here. Past `figures` or `items` already, a member can
 * still import what does not add to them. Figures are tied by a copy that was moved from one to the
 * other: `tied` is far above what a member moves by hand.
 */
export const IMPORT_LIMITS: ImportLimits = Object.freeze({ copies: 20_000, copiesOnRecord: 40_000, figures: 40_000, items: 20_000, portion: 8_000, tied: 30_000 });
/** Imports that may be in this process, looking up, waiting or working: one works, the others hold their file's text and the heads of its ids. */
export const IMPORTS_IN_LINE = 9;
/** An import waits this long for its turn: with its own work after it, still inside the app's 120 s (Cloudflare gives up after 125 s). */
export const IMPORT_TURN_TIMEOUT_MS = 30_000;
const SITE = 'mfc';
/** Events made and written together: the import's others are not in memory as events meanwhile. */
const EVENTS_AT_ONCE = 10_000;
/** Passes (lookup, pre-write, transaction) an import makes while its known ids keep missing under the lock; then UNAVAILABLE. */
export const KNOWN_PASSES = 3;
/** Thrown under the lock when a placeholder the import maps to its real head is not in mfc_known: the transaction rolls back. */
const NOT_RECORDED = new Error('a known id was not recorded before the lock');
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

/** The copies that go on record new: only those get an origin, a restored one (stats.occurrencesAdded has it too) keeps its own. */
const createdCopies = (writes: readonly Write[]): number => writes.reduce((n, w) => n + Number(w.facetKey.startsWith('occ/') && w.facetKey.endsWith('/origin')), 0);

const busy = (): ConnectError => new ConnectError('The server is busy with other imports. Nothing was changed. Try again in a minute.', Code.Unavailable);

const tooManyOnRecord = (most: number): ConnectError =>
  new ConnectError(
    `The figures in this file and in your last import have more than ${amount(most)} copies on record, removed ones included. That is the most one import can work on. Nothing was changed. Import a shorter list.`,
    Code.FailedPrecondition,
  );

const tooManyFigures = (most: number): ConnectError =>
  new ConnectError(
    `This file and your last import name more than ${amount(most)} figures together. That is the most one import can work on. Nothing was changed. Import a shorter list.`,
    Code.FailedPrecondition,
  );

const tooManyItems = (most: number): ConnectError =>
  new ConnectError(
    `With this file more than ${amount(most)} figures would wait for your answer, which is the most there can be. Nothing was changed. Answer those that wait, or import a shorter list.`,
    Code.FailedPrecondition,
  );

const goneAway = (): ConnectError => new ConnectError('the caller went away', Code.Canceled);

const tooManyTied =(most: number): ConnectError =>
  new ConnectError(
    `More than ${amount(most)} figures and copies in this file and in your last import are tied together by copies that were moved from one figure to another. That is the most one import can work on. Nothing was changed. Import a shorter list.`,
    Code.FailedPrecondition,
  );

const noStats = (): Plan['stats'] => ({ added: 0, moved: 0, unchanged: 0, removed: 0, keptNewer: 0, occurrencesAdded: 0, occurrencesStatusChanged: 0, occurrencesRemoved: 0, conflictsRaised: 0 });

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
  const line = new KeyedSerialiser();
  /** Files read for their ids alone, one at a time: a file read whole is many times its text. */
  const reading = new KeyedSerialiser();
  /** Imports here, at whatever stage. */
  let admitted = 0;

  /** Run `work` when its turn in `queue` comes, before which it holds no connection; `late` ends the wait. */
  const inTurn = async <T>(queue: KeyedSerialiser, work: () => Promise<T>, caller: AbortSignal, late: AbortSignal): Promise<T> => {
    let began = false;
    try {
      return await queue.run(
        SITE,
        () => {
          began = true;
          return work();
        },
        AbortSignal.any([caller, late]),
      );
    } catch (err) {
      if (began) throw err;
      if (caller.aborted) throw goneAway();
      throw busy();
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
      return await running.run(userId, async () => {
        if (admitted >= IMPORTS_IN_LINE) throw busy();
        admitted += 1;
        try {
          return await importFile(req, userId, key, ctx.signal);
        } finally {
          admitted -= 1;
        }
      });
    } catch (err) {
      if (err instanceof QueueFull) throw new ConnectError('an import of yours is still running: retry once it is done', Code.Unavailable);
      throw err;
    }
  };

  /**
   * The file's ids are looked up before the import's turn: a spine that is slow, or a file of ids it does
   * not know, holds up nobody else's import. While it waits the import has its text and the heads found.
   */
  const importFile = async (req: ImportMfcExportRequest, userId: string, key: KeyObject, caller: AbortSignal): Promise<ImportMfcExportResponse> => {
    const never = new AbortController().signal;
    const asked = await inTurn(reading, async () => (await readRows(req.csvText)).filter((r) => r.reason === undefined).map((r) => r.id!), caller, never);
    const listed = new Set(asked);
    /**
     * The spine lookup stays outside the user's lock; what it means for each row depends on the row
     * bases, so the rows are decided under the lock (./placeholder.ts). The member's placeholder bases
     * the export no longer lists are looked up too: a figure the spine has learned is decided whole
     * even when MFC dropped its row (./alias.ts).
     */
    const lookUp = async (): Promise<Map<string, string>> => {
      const bases = (await placeholderBases(deps.db, userId)).filter((b) => isPlaceholderOf(b.head, b.id));
      const dropped = bases.filter((b) => !listed.has(b.id)).map((b) => b.id);
      const heads = await resolveMfcIds(deps.spineRead, [...asked, ...dropped], now().toISOString(), caller);
      // Each is a row to decide, of one copy at least: refused before it waits with them all.
      const known = asked.reduce((n, id) => n + Number(heads.has(id)), 0);
      if (known > limits.copies) throw invalid(`this export states ${amount(known)} figures the catalog knows; one import takes at most ${amount(limits.copies)} copies`);
      // What the spine resolved, for the member's placeholder row bases (INV-K, ./known.ts): in a statement
      // of its own, BEFORE the import's transaction, whose xid would join the rows to the member. A member
      // with no such base sends none. It failing fails the import whole, before anything is written.
      const held = new Set(bases.map((b) => b.id));
      await recordKnown(deps.db, userId, [...heads].filter(([id]) => held.has(id)));
      return heads;
    };
    let late: AbortSignal | undefined;
    for (let pass = 1; ; pass += 1) {
      const heads = await lookUp();
      late ??= AbortSignal.timeout(turnTimeoutMs);
      try {
        return await inTurn(line, () => importRows(req, userId, key, heads), caller, late);
      } catch (err) {
        if (err !== NOT_RECORDED) throw err;
        if (pass >= KNOWN_PASSES) throw new ConnectError("this user's placeholders are changing: retry later", Code.Unavailable);
      }
    }
  };

  /** Import the file in one transaction, its ids looked up (`heads`). */
  const importRows = async (req: ImportMfcExportRequest, userId: string, key: KeyObject, heads: ReadonlyMap<string, string>): Promise<ImportMfcExportResponse> => {
    const rows = await readRows(req.csvText);
    const write = async (tx: Parameters<Parameters<typeof transaction>[1]>[0]): Promise<ImportMfcExportResponse> => {
      await boundLockWaits(tx, lockTimeoutMs);
      await lockUser(tx, userId);
      locked = true;
      const importNumber = (await lastImportNumber(tx, userId)) + 1;
      const rowBases = await readRowBases(tx, userId);
      // INV-K under the lock: each id the import now decides as ph(N) with its real head R must be in
      // mfc_known as N -> R. A placeholder base committed after the pre-write (another import or a revision
      // of this member) was not recorded by it: roll back and pass again (never recorded in here).
      const owed = [...heads].filter(([id]) => {
        const base = rowBases.get(id);
        return base !== undefined && isPlaceholderOf(base.head, id);
      });
      if (owed.length > 0) {
        const recorded = await knownHeads(tx, owed.map(([id]) => id));
        if (owed.some(([id, R]) => recorded.get(id) !== R)) throw NOT_RECORDED;
      }
      const decided = await inSlices(decideRowsSteps(rows, heads, rowBases));
      const { unresolved } = decided;
      const stated = statedCopies(decided.rows);
      if (stated > limits.copies) throw invalid(`this export states ${amount(stated)} copies; one import takes at most ${amount(limits.copies)}`);
      const all = rowBases.size + decided.rows.reduce((n, r) => n + Number(!rowBases.has(r.id)), 0);
      if (all > Math.max(limits.figures, rowBases.size)) throw tooManyFigures(limits.figures);
      // The heads and row ids of the figures it decides on, the copies on record that name them, and
      // what the member holds whole.
      const named = await inSlices(figuresSteps(decided.rows, rowBases, heads));
      const links = await readCopyLinks(tx, userId, named.heads, named.ids, limits.copiesOnRecord);
      if (links === undefined) throw tooManyOnRecord(limits.copiesOnRecord);
      const { items, kept } = await readItemsAndKept(tx, userId);
      // A placeholder whose id the spine now knows is one figure with its real head (./alias.ts).
      const held = await headsWithValues(tx, userId, [...named.heads].filter((hd) => unph(hd) !== null));
      for (const l of links.values()) for (const hd of l.heads) held.add(hd);
      for (const k of kept.values()) held.add(k.head);
      const alias = await inSlices(aliasOfSteps(decided.rows, rowBases, heads, held));
      const members = membersOf(alias);
      const figureOf = (head: string): string => alias.get(head) ?? head;
      // Which head of each such figure an import settled last: its field base is MFC's last statement.
      const settled = await lastSettled(tx, userId, [...new Set([...alias.keys(), ...alias.values()])]);

      const moved = new Set<string>();
      for (const r of decided.rows) {
        const base = rowBases.get(r.id);
        if (base !== undefined && base.head !== r.head) moved.add(figureOf(r.head)).add(figureOf(base.head));
      }
      if (moved.size > 0) {
        throw new ConnectError(
          `this export has rows the spine now resolves to another figure (a merge or a move), touching ${moved.size} figure(s); importing those is not built yet`,
          Code.FailedPrecondition,
        );
      }

      // Figure by figure: its rows, row bases, rows that stand on their base, pending items and kept copies.
      const rowsOf = groupBy(decided.rows, (r) => figureOf(r.head));
      const basesOf = groupBy(rowBases.values(), (r) => figureOf(r.head));
      const keepIdsOf = groupBy(decided.keepIds.filter((id) => rowBases.has(id)), (id) => figureOf(rowBases.get(id)!.head));
      const itemsOf = groupBy(items, ([hd]) => figureOf(hd));
      const keptOf = groupBy(kept, ([, k]) => figureOf(k.head));
      const figures = [...new Set([...rowsOf.keys(), ...basesOf.keys()])].sort(bytewise);
      const decides = new Set(figures);
      const rowFigures = new Map([...rowBases.values(), ...decided.rows].map((r) => [r.id, figureOf(r.head)]));
      const portions = await inSlices(
        portionSteps(
          figures,
          links,
          (hd) => (decides.has(figureOf(hd)) ? figureOf(hd) : undefined),
          // The row and its base name one figure: any other pair has been refused above.
          (id) => rowFigures.get(id),
          (S) => 1 + (rowsOf.get(S) ?? []).reduce((n, r) => n + r.count, 0),
          limits.portion,
        ),
      );
      if (portions.some((p) => p.weight > limits.tied)) throw tooManyTied(limits.tied);

      const version = importVersion((await serverNow(tx)).iso, importNumber);
      const feed = new FeedTransaction();
      /** Write `writes`, a part at a time, each above what `held` has of its facet. */
      const writeAll = async (writes: readonly Write[], stored: ReadonlyMap<string, Facet>): Promise<void> => {
        for (const some of batches(writes, EVENTS_AT_ONCE)) {
          await applyEvents(tx, userId, await inSlices(each(some, (w) => ({ ...w, version: writeVersion(version, stored.get(w.facetKey)?.version) }))), feed);
        }
      };
      const done = { created: 0, facets: 0, conflicted: 0, stats: noStats(), exportRows: [] as Row[], frames: [] as Frame[], pending: [] as Entry[], applied: [] as Entry[] };
      for (const portion of portions) {
        const of = <T>(all: ReadonlyMap<string, readonly T[]>): T[] => portion.figures.flatMap((S) => all.get(S) ?? []);
        const others = new Map(portion.figures.flatMap((S) => (members.get(S) ?? []).map((m) => [m, S] as const)));
        const state = {
          ...(await readPortion(tx, userId, new Set([...portion.figures, ...others.keys()]), portion.copies)),
          rowBases: new Map(of(basesOf).map((r) => [r.id, r])),
          items: new Map(of(itemsOf)),
          kept: new Map(of(keptOf)),
          settled,
        };
        const plan = await inSlices(
          planSteps({
            state,
            rows: of(rowsOf),
            keepIds: of(keepIdsOf),
            importNumber,
            exportDate: req.exportDate,
            occId: (mfcId, ordinal) => importOccId(key, userId, mfcId, ordinal),
            alias: others,
          }),
        );
        // A figure value is written above the newest of the figure's heads, so the import's value shows.
        const seen = await inSlices(aliasSteps(state, others));
        // Set-based (IMPORT-FILL U3-2): the feed and state the per-event applyEvent loop wrote, in a
        // few statements a portion, so the lock a sibling device's Push waits on is held for seconds.
        await writeAll(plan.writes, seen.facets);
        // Each figure as the import found it: a late edit is replayed against it (./replay.ts). Each other
        // head of an aliased figure gets a frame row naming the figure, so an edit made under it is late
        // on that figure too.
        const frameOf = await inSlices(frameSteps(state, plan.exportRows, others));
        const wrote = new Set(plan.settled);
        await inSlices(each(plan.figures, (S) => done.frames.push(frameRow(S, wrote.has(S), frameOf(S)))));
        await inSlices(each([...others], ([m, S]) => done.frames.push(frameRow(m, wrote.has(S), { ...frameOf(S), figure: S }))));
        await saveBases(tx, userId, importNumber, {
          rows: plan.rowBases,
          rowsGone: plan.rowBasesGone,
          copies: plan.copyBases,
          fields: plan.fieldBases,
          items: plan.items,
          kept: { add: new Map(), gone: plan.keptGone },
        });
        done.created += createdCopies(plan.writes);
        done.facets += plan.writes.length;
        done.conflicted += plan.conflicted.length;
        for (const k of Object.keys(done.stats) as (keyof Plan['stats'])[]) done.stats[k] += plan.stats[k];
        for (const r of plan.exportRows) done.exportRows.push(r);
        for (const e of plan.pending) done.pending.push(e);
        for (const e of plan.applied) done.applied.push(e);
      }
      // The next import reads these copies again: past the limit now, it would be refused whatever it states.
      if (links.size + done.created > limits.copiesOnRecord) throw tooManyOnRecord(limits.copiesOnRecord);
      const pref = await readFacet(tx, userId, importPrefKey(SITE));
      const policy = pref?.op === 'upsert' ? (JSON.parse(pref.payload) as { import_policy: string }).import_policy : 'ASK';
      if (policy !== 'ASK' && done.conflicted > 0) {
        throw new ConnectError(
          `import_policy ${policy} would settle ${done.conflicted} conflict(s); settling by preference is not built yet: answer them, or set ASK`,
          Code.FailedPrecondition,
        );
      }
      const labels = await inSlices(labelSteps(decided.created, await readFacets(tx, userId, decided.created.map((c) => labelKey(c.head))), req.exportDate));
      await writeAll(labels, new Map());
      // Pending after the import: what it kept or raised, and every item of a figure it did not decide.
      const standing = [...items.values()].filter((i) => !decides.has(figureOf(i.head)));
      const payloads = await readFacets(tx, userId, standing.map((i) => `${FIGURE_ITEM_PREFIX}${i.head}`));
      for (const i of standing) done.pending.push({ head: i.head, rev: i.rev, payload: payloads.get(`${FIGURE_ITEM_PREFIX}${i.head}`)!.payload });
      if (done.pending.length > Math.max(limits.items, items.size)) throw tooManyItems(limits.items);
      const inHeadOrder =(a: Entry, b: Entry): number => bytewise(a.head, b.head);
      done.pending.sort(inHeadOrder);
      done.applied.sort(inHeadOrder);

      const marker = importMarkerKey(SITE);
      const previous = await readFacet(tx, userId, marker);
      await applyEvent(
        tx,
        userId,
        { facetKey: marker, op: 'upsert', payload: JSON.stringify({ import: importNumber, export_date: req.exportDate }), version: writeVersion(version, previous?.version) },
        feed,
      );
      await recordRun(tx, userId, { importNumber, exportDate: req.exportDate, version, markerSeq: await feedHead(tx, userId), frames: done.frames });
      await saveExportRows(tx, userId, done.exportRows.sort(byId));
      await recordDemand(tx, userId, decided.demand, demandQuota);

      const item = (prefix: string, answers: ImportAnswer[]) => (entry: { head: string; rev: string; payload: string }) =>
        create(ImportReviewItemSchema, { facetKey: `${prefix}${entry.head}`, headId: entry.head, rev: entry.rev, answers, payload: entry.payload });
      const review = done.pending.map(item(FIGURE_ITEM_PREFIX, [ImportAnswer.KEEP, ImportAnswer.TAKE, ImportAnswer.PER_COPY]));
      return create(ImportMfcExportResponseSchema, {
        resolved: decided.spineResolved,
        unresolved: await inSlices(
          each(unresolved, ({ row, reason }) => create(UnresolvedMfcRowSchema, { mfcId: row.rawId, status: row.rawStatus, line: row.line, reason })),
        ),
        ...done.stats,
        facetsWritten: done.facets + labels.length + 1,
        conflictsPending: done.pending.length,
        importNumber,
        review:
          review.length === 0
            ? []
            : [create(ImportReviewGroupSchema, { kind: ImportReviewKind.CONFLICT, items: review, bulk: [ImportAnswer.KEEP, ImportAnswer.TAKE] })],
        applied: done.applied.map(item(CHANGE_ITEM_PREFIX, [ImportAnswer.UNDO, ImportAnswer.DISMISS])),
      });
    };

    /** Whether this try got the user's lock: a wait that ran out after it was for a row other members share. */
    let locked = false;
    for (let time = 1; ; time += 1) {
      locked = false;
      try {
        return await transaction(deps.db, write);
      } catch (err) {
        if ((err as { code?: unknown }).code !== LOCK_NOT_AVAILABLE) throw err;
        if (!locked) throw new ConnectError("this user's writes are held elsewhere: retry later", Code.Unavailable);
        if (time > 1) throw busy();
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
      if (err instanceof ConnectError) throw err;
      deps.log?.('error', { event: 'import.failed', ...errorCause(err) }, 'import failed');
      // A connection cut at the commit may have left the import done: the text claims neither.
      if (connectionLost(err)) throw new ConnectError('The server lost its database for a moment. Check your collection, then import the file again.', Code.Unavailable);
      throw err;
    }
  };

  return (router: ConnectRouter) => {
    router.service(ImportService, { importMfcExport: guarded });
  };
}
