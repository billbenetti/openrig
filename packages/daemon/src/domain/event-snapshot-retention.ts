// The retention of event snapshots (EVENT_SNAPSHOT_KINDS: fresh-launch, handover, runtime-switch, provider-switch,
// auto-rehydrate, pre_restore), off the capture path. The policy is the upstream's (pruneSnapshotsByKindKeepingUsable:
// the newest ten of the kind, the newest usable one, and whatever a pool comeback or a live pool attempt can still
// pick), less any snapshot an in-flight restore or launch holds (holdForRestore). What moves is where it runs and how
// much work fits between two yields of the event loop:
// - a tick every 60 s, the first one an interval after the start (never synchronously at boot), over the rigs of the
//   `rigs` table and, in each, the six kinds;
// - a read step decodes rows of the rig not yet in the repository's memory, up to 50 ms (at least one row), then
//   yields; each row is decoded once while it lives in the table;
// - a decision step decodes nothing: in one synchronous step it reads the rig's ids, the live attempt bases, the nodes
//   and the holds, decides from the memory what the upstream would delete, and deletes at most 25 ids;
// - each step that read or deleted something writes one log line (rig, kind, step, ms, read, deleted); a step that
//   throws writes the line with its error, and the tick goes on with the next (rig, kind).
// `OPENRIG_EVENT_SNAPSHOT_RETENTION=off` (or `0`/`false`) keeps the drain from starting.

import type Database from "better-sqlite3";
import {
  EVENT_SNAPSHOT_KEEP, EVENT_SNAPSHOT_KINDS, eventSnapshotRetentionEnabled, SnapshotRepository,
  type EventRetentionDecideOptions, type EventRetentionReadOptions,
} from "./snapshot-repository.js";

/** How often the drain runs one tick. */
export const EVENT_SNAPSHOT_RETENTION_INTERVAL_MS = 60_000;
/** Milliseconds one read step may spend decoding (it always decodes at least one row). */
export const EVENT_SNAPSHOT_READ_BUDGET_MS = 50;
/** Ids one decision step deletes at most (the fork's auto-rehydrate drain's batch). */
export const EVENT_SNAPSHOT_DELETE_BATCH = 25;

export { eventSnapshotRetentionEnabled };

/** One step of a tick, as logged. `error` is set when the step threw. */
export interface EventRetentionStep {
  rigId: string;
  kind: string;
  step: "read" | "decide";
  ms: number;
  read: number;
  deleted: number;
  error?: string;
}

export interface EventRetentionTickResult {
  /** The steps that read or deleted something, or threw (the logged ones). */
  steps: EventRetentionStep[];
  read: number;
  deleted: number;
  ms: number;
  /** A decision found a row of its rig not in the memory yet (a capture between the read and the decision): the tick
   *  decided nothing there, so it isn't quiet even with no step logged. */
  incomplete: boolean;
}

export interface EventSnapshotRetentionDeps {
  db: Database.Database;
  snapshotRepo?: SnapshotRepository;
  /** The clock of the steps (default: performance.now). */
  now?: () => number;
  /** The decoder of a row's stored data (default: decodeStoredSnapshotData). */
  decode?: EventRetentionReadOptions["decode"];
  /** The DELETE of one decision step (default: one DELETE by id list). */
  deleteIds?: EventRetentionDecideOptions["deleteIds"];
  /** Where each step's line goes (default: console.log, console.warn for an error). */
  log?: (step: EventRetentionStep) => void;
  readBudgetMs?: number;
  batchSize?: number;
  keep?: number;
  /** What a step awaits before the next one (default: setImmediate). */
  yieldLoop?: () => Promise<void>;
}

const yieldToLoop = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

export function formatEventRetentionStep(step: EventRetentionStep): string {
  return `Snapshot retention: event drain rig=${step.rigId} kind=${step.kind} step=${step.step} ms=${Math.round(step.ms * 1000) / 1000}`
    + ` read=${step.read} deleted=${step.deleted}${step.error !== undefined ? ` error=${step.error}` : ""}`;
}

function defaultLog(step: EventRetentionStep): void {
  if (step.error !== undefined) console.warn(formatEventRetentionStep(step));
  else console.log(formatEventRetentionStep(step));
}

/** One tick over the rigs and the event kinds. Never rejects. `stopping` is read between steps. */
export async function runEventRetentionTick(deps: EventSnapshotRetentionDeps,
  stopping: () => boolean = () => false): Promise<EventRetentionTickResult> {
  const repo = deps.snapshotRepo ?? new SnapshotRepository(deps.db);
  const now = deps.now ?? (() => performance.now());
  const log = deps.log ?? defaultLog;
  const pause = deps.yieldLoop ?? yieldToLoop;
  const readOpts: EventRetentionReadOptions = { budgetMs: deps.readBudgetMs ?? EVENT_SNAPSHOT_READ_BUDGET_MS, now,
    ...(deps.decode ? { decode: deps.decode } : {}) };
  const decideOpts: EventRetentionDecideOptions = { keep: deps.keep ?? EVENT_SNAPSHOT_KEEP,
    batchSize: deps.batchSize ?? EVENT_SNAPSHOT_DELETE_BATCH, ...(deps.deleteIds ? { deleteIds: deps.deleteIds } : {}) };
  const result: EventRetentionTickResult = { steps: [], read: 0, deleted: 0, ms: 0, incomplete: false };
  const record = (step: EventRetentionStep) => {
    result.steps.push(step);
    result.read += step.read;
    result.deleted += step.deleted;
    result.ms += step.ms;
    try { log(step); } catch { /* a log that fails never stops the drain */ }
  };
  let rigIds: string[];
  try {
    rigIds = repo.listRigIdsForEventRetention();
  } catch (error) {
    record({ rigId: "*", kind: "*", step: "read", ms: 0, read: 0, deleted: 0, error: String(error) });
    return result;
  }
  for (const rigId of rigIds) {
    for (const kind of EVENT_SNAPSHOT_KINDS) {
      if (stopping()) return result;
      let step: EventRetentionStep["step"] = "read";
      let start = now();
      try {
        // Read until every row of the rig is in the memory, yielding between steps.
        for (;;) {
          start = now();
          const read = repo.readEventRetentionRows(rigId, readOpts);
          if (read.read === 0 && read.complete) break; // nothing new: straight to the decision, no extra yield
          if (read.read > 0) record({ rigId, kind, step: "read", ms: now() - start, read: read.read, deleted: 0 });
          await pause();
          if (stopping()) return result;
          if (read.complete) break;
        }
        // Decide and delete, a batch per step, while the decision leaves deletable ids.
        step = "decide";
        for (;;) {
          start = now();
          const decision = repo.decideEventRetention(rigId, kind, decideOpts);
          if (decision.deleted > 0) record({ rigId, kind, step: "decide", ms: now() - start, read: 0, deleted: decision.deleted });
          if (!decision.complete) result.incomplete = true;
          await pause();
          if (stopping()) return result;
          if (!decision.complete || decision.deleted === 0 || decision.remaining === 0) break;
        }
      } catch (error) {
        record({ rigId, kind, step, ms: now() - start, read: 0, deleted: 0, error: error instanceof Error ? error.message : String(error) });
        await pause();
      }
    }
  }
  return result;
}

/** Ticks until a quiet one: a tick that reads nothing, deletes nothing and finds every rig's memory complete. The 50 ms
 *  only cut a read step (the tick reads on, step by step, until the rig is complete); a tick leaves work behind when a
 *  capture lands between its read and its decision, or when a step throws. Returns the ticks, the total ms of the steps,
 *  and every logged step. The tests and the F4 rehearsal call this. A tick with a step that threw is not quiet. */
export async function drainEventSnapshotsUntilQuiet(db: Database.Database,
  opts: Omit<EventSnapshotRetentionDeps, "db"> & { maxTicks?: number } = {}): Promise<{
    ticks: number; ms: number; read: number; deleted: number; steps: EventRetentionStep[]; quiet: boolean;
  }> {
  const deps: EventSnapshotRetentionDeps = { ...opts, db, snapshotRepo: opts.snapshotRepo ?? new SnapshotRepository(db) };
  const maxTicks = opts.maxTicks ?? 1000;
  const total = { ticks: 0, ms: 0, read: 0, deleted: 0, steps: [] as EventRetentionStep[], quiet: false };
  while (total.ticks < maxTicks) {
    const tick = await runEventRetentionTick(deps);
    total.ticks++;
    total.ms += tick.ms;
    total.read += tick.read;
    total.deleted += tick.deleted;
    total.steps.push(...tick.steps);
    if (tick.steps.length === 0 && !tick.incomplete) { total.quiet = true; break; }
  }
  return total;
}

/** The drain's timer: a tick per interval, the first one an interval after `start`, never two at once. */
export class EventSnapshotRetentionScheduler {
  private timer: ReturnType<typeof setInterval> | null = null;
  /** The tick in flight, which `stop()` hands to the shutdown to wait for. */
  private inFlight: Promise<EventRetentionTickResult> | null = null;
  /** Set by `stop()`: the tick in flight stops at its next step, and no tick starts until `start` again. */
  private stopping = false;

  constructor(private readonly deps: EventSnapshotRetentionDeps) {}

  /** Schedules the ticks; deletes nothing here. */
  start(intervalMs: number = EVENT_SNAPSHOT_RETENTION_INTERVAL_MS): void {
    if (this.timer) return;
    this.stopping = false;
    this.timer = setInterval(() => { void this.tick(); }, intervalMs);
    this.timer.unref?.();
  }

  /** Ends the ticks and the tick in flight at its next step; resolves once that tick has returned, so the daemon's
   *  shutdown deletes nothing after this phase. */
  stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.stopping = true;
    return this.inFlight ? this.inFlight.then(() => undefined) : Promise.resolve();
  }

  get isActive(): boolean {
    return this.timer !== null;
  }

  /** One tick; a tick asked while one is in flight, or after `stop`, does nothing. */
  tick(): Promise<EventRetentionTickResult | null> {
    if (this.inFlight || this.stopping) return Promise.resolve(null);
    const run = runEventRetentionTick(this.deps, () => this.stopping).finally(() => { this.inFlight = null; });
    this.inFlight = run;
    return run;
  }
}
