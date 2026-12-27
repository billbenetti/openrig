import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import type Database from "better-sqlite3";
import type { StopPrecondition } from "./seat-lifecycle-service.js";
import type { ArbitratedSeatState } from "./activity-taxonomy.js";
import { deriveCanonicalSessionName } from "./session-name.js";
import { compactionBasisPercentage } from "./context-usage-store.js";
import { hasOtherSeatHistory, physicalSessionName, resolveCurrentSessionAddress } from "./session-registry.js";
import type { WatchdogJob } from "./watchdog-jobs-repository.js";
import { parseWatchdogSpec, watchdogJobTarget } from "./watchdog-policy-engine.js";
import { FALLBACK_ACTOR, type PoolSeatReturnOpts, type PoolSeatRowFacts, type QueueRepository } from "./queue-repository.js";
import { OPENRIG_SENDER } from "../lib/pane-envelope.js";
import type { ContextUsage, Node } from "./types.js";
import { sampleHost, type HostSample, type LaunchBudget, type LaunchTick } from "./launch-budget.js";
import { readSeatPoolBusySessions, type SeatPoolBusyReadDeps } from "./seat-pool-busy.js";
import { redactTranscriptContent } from "./transcript-redaction.js";
import { signalEligibleForAutomation } from "./provider/provider-policy.js";
import type { UsageLimitPool } from "./provider/provider-signals.js";
import type { ProviderSignal } from "./provider/provider-types.js";
import type { SeatReminder } from "./policies/seat-pool.js";
import {
  FORK_SEAT_POOL_POLICY_NAME,
  forkSeatPoolDispatchWindow,
  forkSeatPoolPriorityRank,
  seatPoolMayTakeRetained,
  seatPoolRetained,
  forkSeatPoolOwnedRows,
  parseSeatPoolSpec,
  seatPoolLeftStopped,
  SEAT_POOL_DRAIN_ENDED,
  SEAT_POOL_DRAIN_EVENTS,
  SEAT_POOL_DRAIN_EXPIRED,
  SEAT_POOL_DRAIN_RETRYING,
  SEAT_POOL_DRAIN_STARTED,
  SEAT_POOL_RELEASE_REASON_ENV,
  SEAT_POOL_RELEASE_RETRY_SECONDS,
  seatPoolCanReceive,
  seatPoolParkedLoadOver,
  seatPoolHeldByProcess,
  seatPoolContextLimit,
  seatPoolContextOver,
  seatPoolContextDrainable,
  seatPoolReleaseRefusalBaseSeconds,
  SEAT_POOL_RELEASE_REFUSAL_MAX_SECONDS,
  seatPoolHeldByContext,
  type SeatPoolContextReading,
  seatPoolReceives,
  seatPoolRefusedCooldown,
  seatPoolGiveBackTags,
  seatPoolPriorityAging,
  seatPoolDrainEpisode,
  seatPoolLongGateOf,
  seatPoolLongGateRows,
  seatPoolReapable,
  seatPoolRoom,
  slotWorkingDirectory,
  type SeatPoolCommand,
  type SeatPoolDrainEpisode,
  type SeatPoolDrainEvent,
  type SeatPoolLeftEntry,
  type SeatPoolRetryWaiting,
  type SeatPoolLeftWhy,
  type SeatPoolIntent,
  type SeatPoolModel,
  type SeatPoolPendingRow,
  type SeatPoolReleaseReason,
  type SeatPoolSeatCause,
  type SeatPoolSlotPhase,
  type SeatPoolSlotView,
  type SeatPoolSpec,
  type SeatPoolState,
} from "./policies/fork-seat-pool.js";

/**
 * The seat-pool executor: applies a pool's plan outside the scheduler tick.
 *
 * One run per pool at a time; a plan for a pool whose previous plan is still running is refused, so two runs never act
 * on the same seats. Before every effect the run reads the job, its spec and the pool's state again, and stops when the
 * job is no longer active, its model is gone or the rig is being restored. Each effect is recorded on the seat's row
 * (`intent`) before it starts and cleared once its result is written, and each result goes to the job's history. A
 * restart therefore resumes from the rows: a seat being added is resolved through its Operation-Id, a seat added but
 * not launched is prepared and launched or removed, and a seat being drained finishes draining. Moving a row and waking
 * a seat check the row and the seat again just before, and change nothing when either changed since the plan or the
 * pool was set to drain. An add, a launch and a relaunch check provider usage again just before, and start nothing
 * while a seat of the pool is out of usage. Each add, launch and relaunch also holds a reservation of the daemon's
 * launch budget (launch-budget.ts) until it settles, charged to the watchdog tick the plan was submitted in, and starts
 * nothing when the host or that tick has no room. A reap, under the seat's lifecycle lease, checks again that the
 * seat's session is gone, and leaves a seat that came back since the plan.
 *
 * Each run also keeps the drain's clock: the first run that reads `drain: true` records `seat_pool_drain_started`
 * (with its `deadlineAt`), the first that reads `drain: false` after it records `seat_pool_drain_ended`, and the
 * first run past the deadline takes out every seat the pool added that is still there (the forced pass, expireDrain)
 * and records `seat_pool_drain_expired`. A pass waiting on a release command that did not answer records
 * `seat_pool_drain_retrying` instead, and the next runs carry on with it. The clock and the pass are read back from
 * those history entries, never from memory, so a restart resets neither.
 *
 * The release command is told why it is asked (OPENRIG_SEAT_POOL_RELEASE_REASON): `idle` by the drain of a free seat,
 * `drain-deadline` by the forced pass, `reap` by the reap. No other command gets the variable.
 */

export interface ForkSeatPoolSlot {
  slotId: number;
  poolJobId: string;
  nodeId: string | null;
  logicalId: string;
  phase: SeatPoolSlotPhase;
  intent: string | null;
  /** The add's Operation-Id; null for an adopted seat. */
  opId: string | null;
  createdAt: string;
  retiredAt: string | null;
}

interface SlotRow {
  id: number;
  pool_job_id: string;
  node_id: string | null;
  logical_id: string;
  phase: SeatPoolSlotPhase;
  intent: string | null;
  op_id: string | null;
  created_at: string;
  retired_at: string | null;
}

const toSlot = (row: SlotRow): ForkSeatPoolSlot => ({
  slotId: row.id, poolJobId: row.pool_job_id, nodeId: row.node_id, logicalId: row.logical_id, phase: row.phase,
  intent: row.intent, opId: row.op_id, createdAt: row.created_at, retiredAt: row.retired_at,
});

/** A slot row whose pool's job is no longer active: no evaluation acts on it again, so its seat is free. A job that
 *  stops or finishes with seats still in it leaves them running (a daemon without the seat-pool policy marks the job
 *  terminal, `unknown_policy:seat-pool`). */
const POOL_ENDED = "EXISTS (SELECT 1 FROM watchdog_jobs j WHERE j.job_id = fork_seat_pool_slots.pool_job_id AND j.state <> 'active')";

/** The `fork_seat_pool_slots` rows: the only link between a pool and its seats. */
export class ForkSeatPoolSlots {
  constructor(private readonly db: Database.Database) {}

  /** The pool's seats that are not retired, oldest first. */
  listOpen(poolJobId: string): ForkSeatPoolSlot[] {
    return (this.db.prepare("SELECT * FROM fork_seat_pool_slots WHERE pool_job_id = ? AND retired_at IS NULL ORDER BY id")
      .all(poolJobId) as SlotRow[]).map(toSlot);
  }

  get(slotId: number): ForkSeatPoolSlot | null {
    const row = this.db.prepare("SELECT * FROM fork_seat_pool_slots WHERE id = ?").get(slotId) as SlotRow | undefined;
    return row ? toSlot(row) : null;
  }

  /** Whether a pool holds this node. A pool that has ended (its job stopped or finished) holds nothing. */
  isLinked(nodeId: string): boolean {
    return !!this.db.prepare(`SELECT 1 FROM fork_seat_pool_slots WHERE node_id = ? AND retired_at IS NULL AND NOT ${POOL_ENDED}`).get(nodeId);
  }

  /** The logical ids of the seats the pool added and removed; an adopted seat it gave back is still there. */
  listRetired(poolJobId: string): string[] {
    return (this.db.prepare("SELECT logical_id FROM fork_seat_pool_slots WHERE pool_job_id = ? AND retired_at IS NOT NULL AND op_id IS NOT NULL ORDER BY id")
      .all(poolJobId) as Array<{ logical_id: string }>).map((row) => row.logical_id);
  }

  /**
   * The drain's history entries for the pool (seat_pool_drain_started, _ended, _expired), oldest first, from the
   * job's watchdog history. Null when this database has no history table; empty when the table has none for the job,
   * including once the retention pruned them.
   */
  drainEvents(poolJobId: string): SeatPoolDrainEvent[] | null {
    if (!this.db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'watchdog_history'").get()) return null;
    const rows = this.db.prepare(
      `SELECT skip_reason, evaluation_notes FROM watchdog_history
        WHERE job_id = ? AND skip_reason IN (${SEAT_POOL_DRAIN_EVENTS.map(() => "?").join(",")}) ORDER BY rowid`,
    ).all(poolJobId, ...SEAT_POOL_DRAIN_EVENTS) as Array<{ skip_reason: string; evaluation_notes: string | null }>;
    return rows.map((row) => ({ reason: row.skip_reason, notes: row.evaluation_notes ? JSON.parse(row.evaluation_notes) as Record<string, unknown> : null }));
  }

  /** The latest add or removal in the pool; adopting or unlinking a seat is neither. */
  lastScaleAt(poolJobId: string): string | null {
    const row = this.db.prepare(
      `SELECT MAX(CASE WHEN op_id IS NOT NULL THEN created_at END) AS added, MAX(CASE WHEN op_id IS NOT NULL THEN retired_at END) AS retired
         FROM fork_seat_pool_slots WHERE pool_job_id = ?`,
    ).get(poolJobId) as { added: string | null; retired: string | null };
    const times = [row.added, row.retired].filter((t): t is string => t !== null).sort();
    return times.at(-1) ?? null;
  }

  /**
   * The next `<member>-s<n>` for a model. `n` is one more than any this table ever recorded for the model, in any
   * pool, and skips a logical id the rig already has, so a removed seat's name is never given to a new one.
   */
  nextLogicalId(model: Pick<SeatPoolModel, "rigId" | "logicalId">): string {
    const prefix = `${model.logicalId}-s`;
    let n = 0;
    const rows = this.db.prepare("SELECT logical_id FROM fork_seat_pool_slots WHERE substr(logical_id, 1, ?) = ?")
      .all(prefix.length, prefix) as Array<{ logical_id: string }>;
    for (const { logical_id } of rows) {
      const suffix = logical_id.slice(prefix.length);
      if (/^[1-9]\d*$/.test(suffix)) n = Math.max(n, Number(suffix));
    }
    const taken = this.db.prepare("SELECT 1 FROM nodes WHERE rig_id = ? AND logical_id = ?");
    do n++; while (taken.get(model.rigId, `${prefix}${n}`));
    return `${prefix}${n}`;
  }

  insert(input: { poolJobId: string; logicalId: string; nodeId: string | null; phase: SeatPoolSlotPhase; intent: string | null; opId: string | null; at: string }): ForkSeatPoolSlot {
    const id = this.db.prepare(
      `INSERT INTO fork_seat_pool_slots (pool_job_id, node_id, logical_id, phase, intent, op_id, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
    ).run(input.poolJobId, input.nodeId, input.logicalId, input.phase, input.intent, input.opId, input.at).lastInsertRowid;
    return this.get(Number(id))!;
  }

  update(slotId: number, fields: { nodeId?: string; phase?: Exclude<SeatPoolSlotPhase, "retired">; intent?: string | null }): void {
    const sets: string[] = [];
    const values: unknown[] = [];
    if (fields.nodeId !== undefined) { sets.push("node_id = ?"); values.push(fields.nodeId); }
    if (fields.phase !== undefined) { sets.push("phase = ?"); values.push(fields.phase); }
    if (fields.intent !== undefined) { sets.push("intent = ?"); values.push(fields.intent); }
    if (sets.length > 0) this.db.prepare(`UPDATE fork_seat_pool_slots SET ${sets.join(", ")} WHERE id = ?`).run(...values, slotId);
  }

  /** T-007545 (SD1, SD2): marks when a live seat stopped running, once (a later call keeps the first): the stop the
   *  node's latest session recorded (its status no longer running, idle or unknown, at its last_seen_at), else `at`.
   *  The stuck sweep calls it the first time it sees the seat stopped, a drain before it removes the node (whose
   *  sessions go with it) and the reap before it cleans the seat (which writes its sessions exited now), so the grace
   *  over the pool's queue survives a restart and a retired seat counts until its stop was first seen or recorded
   *  (the sweep, the drain or the reap), not after it. */
  markStopped(slotId: number, at: string): void {
    this.db.prepare(`
      UPDATE fork_seat_pool_slots SET stopped_since = COALESCE(stopped_since, (
        SELECT CASE WHEN ses.status NOT IN ('running', 'idle', 'unknown') AND ses.last_seen_at IS NOT NULL
                    THEN MIN(strftime('%Y-%m-%dT%H:%M:%fZ', ses.last_seen_at), ?) END
          FROM sessions ses WHERE ses.node_id = fork_seat_pool_slots.node_id ORDER BY ses.id DESC LIMIT 1), ?)
       WHERE id = ?`).run(at, at, slotId);
  }

  /** T-007545: the seat runs again; the next time it stops starts afresh. */
  clearStopped(slotId: number): void {
    this.db.prepare("UPDATE fork_seat_pool_slots SET stopped_since = NULL WHERE id = ? AND stopped_since IS NOT NULL").run(slotId);
  }

  /** T-007545 (B1 of its review): the pool started the seat (its launch or relaunch worked) at `at`: it counts as a seat
   *  the pool had only once it ran for a sweep period from then, and its next stop starts afresh. */
  markLive(slotId: number, at: string): void {
    this.db.prepare("UPDATE fork_seat_pool_slots SET live_at = ?, stopped_since = NULL WHERE id = ?").run(at, slotId);
  }

  /** The same, for the open slot of a seat a relaunch brought back (by its logical id; T-007545 cross review S2). */
  markLiveFor(poolJobId: string, logicalId: string, at: string): void {
    this.db.prepare("UPDATE fork_seat_pool_slots SET live_at = ?, stopped_since = NULL WHERE pool_job_id = ? AND logical_id = ? AND retired_at IS NULL")
      .run(at, poolJobId, logicalId);
  }

  /** Retires a seat. One retired before it was ever live (still adding or added) keeps `intent = 'never_live'`, so a
   *  reader of retired seats (the stuck sweep's grace over the pool's queue, T-007029) can tell it never had a seat. */
  retire(slotId: number, at: string): void {
    this.db.prepare("UPDATE fork_seat_pool_slots SET phase = 'retired', intent = CASE WHEN phase IN ('adding', 'added') THEN 'never_live' ELSE NULL END, retired_at = ? WHERE id = ?").run(at, slotId);
  }

  /**
   * Links a seat the pool adopts, retiring first the link a pool that has ended left on it. A seat that pool added
   * keeps its add (Operation-Id and time), so it stays a seat a pool added, drained and reaped, not an adopted one.
   */
  adopt(input: { poolJobId: string; logicalId: string; nodeId: string; at: string }): ForkSeatPoolSlot {
    return this.db.transaction(() => {
      const ended = this.db.prepare(`SELECT id, op_id, created_at FROM fork_seat_pool_slots WHERE node_id = ? AND retired_at IS NULL AND ${POOL_ENDED}`)
        .get(input.nodeId) as { id: number; op_id: string | null; created_at: string } | undefined;
      if (ended) this.retire(ended.id, input.at);
      const added = ended?.op_id ? { opId: ended.op_id, at: ended.created_at } : { opId: null, at: input.at };
      return this.insert({ ...input, ...added, phase: "live", intent: null });
    })();
  }
}

/** The canonical session name of a seat, from its `<pod>.<member>` logical id. */
export function forkSeatSessionName(logicalId: string, rigName: string): string {
  const dot = logicalId.indexOf(".");
  return deriveCanonicalSessionName(logicalId.slice(0, dot), logicalId.slice(dot + 1), rigName);
}

/**
 * The member fragment of a new seat: the model's launch shape (runtime, agent, profile, model, effort, permissions,
 * environment, launch wrapper) with its own id and working directory. Its session starts fresh: the model's
 * conversation is never carried over.
 */
export function forkSlotMemberFragment(
  model: Node,
  memberId: string,
  cwd: string,
  permissions: { claude?: unknown; codex?: unknown } = {},
): Record<string, unknown> {
  return {
    id: memberId,
    runtime: model.runtime,
    cwd,
    ...(model.agentRef ? { agent_ref: model.agentRef } : {}),
    ...(model.profile ? { profile: model.profile } : {}),
    ...(model.codexConfigProfile ? { codex_config_profile: model.codexConfigProfile } : {}),
    ...(model.permissionPolicy ? { permission_policy: model.permissionPolicy } : {}),
    ...(permissions.claude === undefined ? {} : { claude_permissions: permissions.claude }),
    ...(permissions.codex === undefined ? {} : { codex_permissions: permissions.codex }),
    ...(model.model ? { model: model.model } : {}),
    ...(model.effort ? { effort: model.effort } : {}),
    ...(model.role ? { role: model.role } : {}),
    ...(model.restorePolicy ? { restore_policy: model.restorePolicy } : {}),
    ...(model.env ? { env: model.env } : {}),
    ...(model.launchWrapper?.length ? { launch_wrapper: model.launchWrapper } : {}),
  };
}

export interface ForkSeatPoolStateReaderDeps {
  db: Database.Database;
  slots: ForkSeatPoolSlots;
  /** Pending, in-progress and blocked rows addressed to a session. */
  openRows(sessionName: string): Array<{ state: string }>;
  /** Every destination a row addressed to this session may carry (the queue's own address resolution). */
  sessionAddresses(sessionName: string): string[];
  /** Messages the typing guard holds for a seat, not yet delivered. */
  heldMessages(nodeId: string): number;
  /** Whether the seat has no live session. */
  seatStopped(nodeId: string): boolean;
  /** The arbitrated activity of a seat whose session is not confirmed stopped; null otherwise. */
  seatState(nodeId: string): ArbitratedSeatState | null;
  /** Whether the provider account the session runs on is out of usage. Absent: never. */
  usageLimited?(sessionName: string): boolean;
  restoring(rigId: string): boolean;
  demand(jobId: string): { desired: number; sampledAt: string } | null;
  /** A seat's open rows with the park of its only open row when that row is blocked (QueueRepository.
   *  listPoolSeatRowFacts). Read only with `dispatch_to_parked` or `return_long_gates` in the spec, the second asking
   *  with `returnTo` (its `to`) and `returnGates` (its `gates`: the age counts only the time on them, T-012748) for what
   *  it reads of each park too (T-012673); absent, no seat is ever "parked" and none hands rows back. */
  rowFacts?(sessionName: string, maxBlocked?: number, opts?: PoolSeatReturnOpts): PoolSeatRowFacts;
  /** Whether the queue takes a session as a destination (QueueRepository.acceptsDestination), read once per plan for
   *  the `to` of `return_long_gates` (SeatPoolState.returnLongGatesRefused, T-012673). Absent: not read. */
  acceptsDestination?(sessionName: string): boolean;
  /** The host's load, read for a spec whose `dispatch_to_parked` sets `parked_max_load_per_cpu_percent`, so the plan
   *  holds a parked seat back as the executor's recheck would (SeatPoolState.forkHostLoadPerCpuPercent). Absent: not read. */
  hostSample?(): HostSample;
  /** Why a seat is busy with heavy local work (readSeatPoolBusySessions), null when it is not, undefined when it was not
   *  read. Asked only for a spec whose `dispatch_to_parked` sets `busy_processes`; absent, no seat is held back. */
  busyProcess?(sessionName: string): string | null | undefined;
  /** The clock the parked refusal is read against (`refused_cooldown_s`). Absent: Date.now. */
  now?(): number;
  /** A seat's context usage, as the status-line sidecar of its current occupant reads it (a sample of an earlier
   *  occupant reads as none); null with no reading. Asked only for a seat the pool added, its node present, while
   *  `context_limit_percent` is above 0 (T-012383); absent, no seat is held back by its context. */
  contextUsage?(nodeId: string, sessionName: string): { usedPercentage: number | null; sampledAt: string | null } | null;
  /** Until when a seat's refused release holds it out of the drain order (ForkSeatPoolExecutor.releaseRefusedUntilMs,
   *  T-018090), asked for each seat the pool added with the open rows read for it; null when nothing holds it. Absent: no
   *  seat is ever held (the plan then asks a refusing seat again each tick, the head-of-line block). */
  releaseRefusedUntilMs?(jobId: string, slot: { slotId: number; nodeId: string | null; openRows: number }): number | null;
}

/** The reading the pool's context gate gets from a seat's sidecar (startup.ts contextUsage), null unless it reads as
 *  known. The percentage is the one that predicts losing context, as the upstream's compaction readers take it
 *  (compactionBasisPercentage, #4002/#4446): from Claude Code 2.1.336 the status line's used_percentage counts against
 *  the auto-compact window and is kept apart as compactionUsedPercentage; usedPercentage is then the full window, or
 *  null without the token counts. It is the same number the Billverso's orchestration gate (portao._contexto) and the
 *  autoscale (contexto-dos-slots) read from the sidecar, so context_limit_percent keeps its meaning across the port
 *  (T-035222). */
export function forkSeatPoolContextReading(usage: Pick<ContextUsage, "availability" | "usedPercentage" | "compactionUsedPercentage" | "sampledAt">):
  { usedPercentage: number | null; sampledAt: string | null } | null {
  return usage.availability === "known" ? { usedPercentage: compactionBasisPercentage(usage), sampledAt: usage.sampledAt ?? null } : null;
}

/** The view's `context` (T-012383), only for a reading with a percentage and a time. */
function contextOf(reading: { usedPercentage: number | null; sampledAt: string | null } | null | undefined): { context?: SeatPoolContextReading } {
  return reading && typeof reading.usedPercentage === "number" && Number.isFinite(reading.usedPercentage) && typeof reading.sampledAt === "string"
    ? { context: { usedPercentage: reading.usedPercentage, sampledAt: reading.sampledAt } }
    : {};
}

/** load1 per CPU, in percent; null when the host gives no reading. */
export function forkHostLoadPerCpuPercent(host: HostSample): number | null {
  return host.load1 === null ? null : host.load1 / host.cpuCount * 100;
}

/** How far back the job's history is read for the pool's moves (seat_pool_dispatched): a day, the shortest retention
 *  the settings allow (MAX_DRAIN_DEADLINE_SECONDS) and the longest `refused_cooldown_s`. */
const POOL_MOVES_HISTORY_SECONDS = 86_400;

/** One of the pool's moves of a row to a seat, as `seat_pool_dispatched` recorded it. */
interface PoolMove {
  to: string;
  qitemId: string;
  /** `parked` or `free` (null: a record from before dispatch_to_parked, which says no mode). */
  mode: string | null;
  /** The seat's parks when the row was moved to it (parkedQitemIds, or the single parkedQitemId); null: not recorded. */
  openRowIds: string[] | null;
}

/** The pool's moves in the last POOL_MOVES_HISTORY_SECONDS, newest first, from the job's history; empty without a
 *  history table. Read once per state read, for every seat and row. */
function readPoolMoves(db: Database.Database, jobId: string, nowMs: number): PoolMove[] {
  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'watchdog_history'").get()) return [];
  const since = new Date(nowMs - POOL_MOVES_HISTORY_SECONDS * 1000).toISOString();
  const rows = db.prepare(
    `SELECT evaluation_notes FROM watchdog_history
      WHERE job_id = ? AND skip_reason = 'seat_pool_dispatched' AND evaluated_at >= ?
      ORDER BY evaluated_at DESC, rowid DESC`,
  ).all(jobId, since) as Array<{ evaluation_notes: string | null }>;
  const moves: PoolMove[] = [];
  for (const row of rows) {
    let notes: Record<string, unknown>;
    try {
      notes = row.evaluation_notes ? JSON.parse(row.evaluation_notes) as Record<string, unknown> : {};
    } catch {
      continue;
    }
    if (typeof notes["to"] !== "string" || typeof notes["qitemId"] !== "string") continue;
    // A record of 2 or more parks without parkedQitemIds (a daemon from before them) names only the newest: not known.
    const ids = Array.isArray(notes["parkedQitemIds"]) && notes["parkedQitemIds"].every((id) => typeof id === "string")
      ? notes["parkedQitemIds"] as string[]
      : typeof notes["parkedQitemId"] === "string" && !(typeof notes["parkedRows"] === "number" && notes["parkedRows"] > 1)
        ? [notes["parkedQitemId"]] : null;
    moves.push({ to: notes["to"], qitemId: notes["qitemId"], mode: typeof notes["mode"] === "string" ? notes["mode"] : null, openRowIds: ids });
  }
  return moves;
}

/** Where a row's transitions are: the live log, or the archive the retention sweep moves a closed row's transitions to
 *  once they age (all of a row's at once, in one transaction: queue-retention.ts, archiveAgedTerminalTransitions). */
function transitionsTableOf(db: Database.Database, qitemId: string): "queue_transitions" | "queue_transitions_archive" {
  if (db.prepare("SELECT 1 FROM queue_transitions WHERE qitem_id = ? LIMIT 1").get(qitemId)) return "queue_transitions";
  const archive = db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'queue_transitions_archive'").get();
  return archive ? "queue_transitions_archive" : "queue_transitions";
}

/** The reason a dispatch gives the queue's move (the transition note reads `fallback-routed: <from> → <to> (<reason>)`):
 *  the job, who had the row and why the seat could take it. seatPoolMovesOf reads it back. */
function seatPoolMoveReason(jobId: string, from: string, to: string, parkedOn: string | null): string {
  return `seat pool ${jobId}: ${from} had not taken it; ${to} ${parkedOn !== null ? `was parked on ${parkedOn} (2nd row)` : "was free"}`;
}

/** What a refusal is read against: the pool's job, the addresses of its model (where a refused row goes back), the
 *  addresses of a seat (its own handoffs and reroutes) and the tags that make a row handed back after the claim a
 *  refusal (`give_back_tags`, T-028041; empty: none does). */
interface SeatPoolRefusalContext {
  db: Database.Database;
  jobId: string;
  modelAddresses: ReadonlySet<string>;
  addressesOf(seat: string): readonly string[];
  giveBackTags: ReadonlySet<string>;
}

/** Whether the row a handoff of `qitemId` created (its successor: handed_off_from) carries one of the give-back tags. */
function givenBackTagged(ctx: SeatPoolRefusalContext, qitemId: string): boolean {
  if (ctx.giveBackTags.size === 0) return false;
  const rows = ctx.db.prepare("SELECT tags FROM queue_items WHERE handed_off_from = ?").all(qitemId) as Array<{ tags: string | null }>;
  return rows.some((row) => {
    let tags: unknown;
    try {
      tags = row.tags ? JSON.parse(row.tags) : [];
    } catch {
      return false;
    }
    return Array.isArray(tags) && tags.some((tag) => typeof tag === "string" && ctx.giveBackTags.has(tag));
  });
}

const FALLBACK_NOTE = /^fallback-routed: (\S+) → (\S+) \((.*)\)$/s;
const PARKED_MOVE_REASON = /^seat pool (\S+): .+ was parked on .+ \(2nd row\)$/s;
const FREE_MOVE_REASON = /^seat pool (\S+): .+ had not taken it; .+ was free$/s;

/** One of the pool's moves of a row to a seat, free or parked, read from the queue, and how it ended: `refusedAt` when
 *  the seat gave the row back to the model as a refusal (untaken, or taken and handed back with a give-back tag:
 *  seatPoolMovesOf), else null; `givenAwayAt` when the seat, got the row as parked, handed it on untaken to anyone (the
 *  model, the lead who opened it, another seat), else null (T-035969). */
interface SeatPoolRowMove {
  seat: string;
  parked: boolean;
  refusedAt: string | null;
  givenAwayAt: string | null;
}

/**
 * Every move the pool made of this row to one of its seats, free or parked, oldest first, each with how it ended
 * (T-008466 SH-A: a reroute keeps the row's id, so a row two parked seats handed back and forth carries both refusals;
 * reading only the latest move lost the first). A move is the note seatPoolMoveReason wrote, on the queue's own
 * transition, live or archived (it lives as long as the row does, past the job's history). A free seat that gives a row
 * back is remembered too (`parked: false`): the row then goes to another seat, or to one the pool adds, before it goes
 * back to that seat (planSeatPool; a free seat gave back an urgent row for its context and the pool, with room to add,
 * gave it the same row again 9 minutes later). The seat REFUSED the row when, after
 * that move and before the next one, with no move to in-progress in between (a claim, or an update by the seat;
 * claimed_at can't say it: an unclaim clears it), the row went back TO THE MODEL: a handoff the seat made whose target is
 * one of the model's addresses, or a reroute of the queue's fallback from the seat to the model that is not the pool's
 * own (a drain or a reap). After a move to in-progress (the seat took it) only a handoff the seat made to the model on a
 * row carrying one of the give-back tags is a refusal (T-028041: the seat claims every row before it parks it, and gives
 * the row back with the tag contexto-do-slot when its context is the reason; s636 gave one back at 06:33:30Z of 28/11
 * and the planner moved it to s636 again at 06:36:35Z); without one, it is the seat's own follow-up, and a reroute after
 * the claim is no refusal either. A tag only inherited on a handoff to anyone but the model (a delivery, a routing) is
 * no refusal: the target decides first. The reroute records no caller (routeToFallback writes FALLBACK_ACTOR, and the note's "from" is
 * the row's destination), so a reroute to the model of a row the seat held, by the seat or by anyone else (a lead, a
 * coord, a routine), counts as the seat giving it back (SH-D): either way the row was the seat's and it did not take it.
 * A row the seat handed on to another seat, or rerouted to anyone but the model, is routing, no refusal (T-008296 B2,
 * S1).
 */
function seatPoolMovesOf(ctx: SeatPoolRefusalContext, qitemId: string): SeatPoolRowMove[] {
  const table = transitionsTableOf(ctx.db, qitemId);
  const transitions = ctx.db.prepare(
    `SELECT transition_id, ts, state, actor_session, closure_target, transition_note FROM ${table} WHERE qitem_id = ? ORDER BY transition_id`,
  ).all(qitemId) as Array<{ transition_id: number; ts: string; state: string; actor_session: string; closure_target: string | null; transition_note: string | null }>;
  const moves: SeatPoolRowMove[] = [];
  // The pool's move still open (not given back, not routed on), that seat's addresses and whether it took the row.
  let open: { move: SeatPoolRowMove; seat: ReadonlySet<string>; taken: boolean } | null = null;
  for (const t of transitions) {
    const note = t.actor_session === FALLBACK_ACTOR ? FALLBACK_NOTE.exec(t.transition_note ?? "") : null;
    if (note) {
      const [, from, to, reason] = note as unknown as [string, string, string, string];
      if (reason.startsWith(`seat pool ${ctx.jobId}: `)) {
        const seat = new Set(ctx.addressesOf(to));
        const parked = PARKED_MOVE_REASON.test(reason);
        if ((!parked && !FREE_MOVE_REASON.test(reason)) || seat.size === 0) { open = null; continue; }
        const move: SeatPoolRowMove = { seat: to, parked, refusedAt: null, givenAwayAt: null };
        moves.push(move);
        open = { move, seat, taken: false };
        continue;
      }
      if (open && open.seat.has(from)) {
        const pools = reason.startsWith(FORK_SEAT_POOL_DRAIN_REASON) || reason.startsWith(FORK_SEAT_POOL_REAP_REASON);
        if (!open.taken && !pools && ctx.modelAddresses.has(to)) open.move.refusedAt = t.ts;
        open = null;
      }
      continue;
    }
    if (!open) continue;
    if (t.state === "in-progress") { open.taken = true; continue; }
    if (t.state === "handed-off" && open.seat.has(t.actor_session)) {
      if (t.closure_target !== null && ctx.modelAddresses.has(t.closure_target) && (!open.taken || givenBackTagged(ctx, qitemId))) {
        open.move.refusedAt = t.ts;
      }
      // T-035969 (the loop's safety net): a parked seat that hands the row on untaken, to anyone, did not take it either;
      // a handoff to the lead who opened it is no refusal of the row (refusedBy), but the seat is held from new rows by
      // its parked refusal (parkedRefusalOf), as when it gives one back to the model.
      if (open.move.parked && !open.taken) open.move.givenAwayAt = t.ts;
      open = null;
    }
  }
  return moves;
}

/**
 * A seat's parked refusal (SeatPoolSlotView.parkedRefusal): the pool's latest move of a row to the seat (`moves`,
 * newest first, from the job's history) was made as parked, and, on the queue, that move of the row to that seat
 * (seatPoolMovesOf; a seat gets a row as parked at most once, since refusedBy keeps it from the seat while parked) ended
 * with the seat giving it straight back, or handing it on untaken to anyone (givenAwayAt, T-035969: a seat that hands
 * its rows to the lead who opened them, who sends them back to the model, made a loop no refusal stopped), less than
 * `cooldownSeconds` ago. Only the latest move counts: a row the seat took
 * since ends the refusal before it. Read from the job's history and the queue, so a restart of the daemon keeps it.
 * Null: no such refusal.
 */
function parkedRefusalOf(
  ctx: SeatPoolRefusalContext, moves: readonly PoolMove[], sessionName: string, cooldownSeconds: number, nowMs: number,
): { at: string; openRowIds: string[] | null } | null {
  const latest = moves.find((move) => move.to === sessionName);
  if (!latest || latest.mode !== "parked") return null;
  const move = seatPoolMovesOf(ctx, latest.qitemId).filter((m) => m.seat === sessionName && m.parked).at(-1);
  const at = move?.refusedAt ?? move?.givenAwayAt ?? null;
  if (at === null || !(nowMs - Date.parse(at) < cooldownSeconds * 1000)) return null;
  return { at, openRowIds: latest.openRowIds };
}

/** The pool's seats that refused this row (it came back to the model by a reroute) or a row it succeeds by handoff
 *  (its chain of record), however many hops back, and at every move of each (seatPoolMovesOf). Read from the queue
 *  alone, so it holds for the row's whole lineage. */
function readRefusedBy(ctx: SeatPoolRefusalContext, qitemId: string, chain: string | null, poolSeats: ReadonlySet<string>): string[] {
  if (poolSeats.size === 0) return [];
  let ids: unknown = [];
  try {
    ids = chain ? JSON.parse(chain) : [];
  } catch {
    ids = [];
  }
  const refused = new Set<string>();
  for (const id of [...(Array.isArray(ids) ? ids : []), qitemId]) {
    if (typeof id !== "string") continue;
    for (const move of seatPoolMovesOf(ctx, id)) {
      if (move.refusedAt !== null && poolSeats.has(move.seat)) refused.add(move.seat);
    }
  }
  return [...refused];
}

/** The dispatch rank of a queue priority (T-009034): it lives with the planner since T-035776, which ranks the rows a
 *  seat retained above `max` may take by it (seatPoolMayTakeRetained); exported here as before. */
export { forkSeatPoolPriorityRank };

/** The rank a pending row is handed out by (T-010078): its priority's rank, one level up once it has waited
 *  `agingSeconds` or more (since: when it became pending, T-010932), never above routine. So a low row that waited
 *  2 h (the default) goes before newer routine rows (FIFO among routine), and never before an urgent or critical one;
 *  a routine row never ages into urgent. agingSeconds 0, or a since the clock cannot read, keeps the plain rank. */
export function forkSeatPoolEffectiveRank(priority: string | null | undefined, since: string, nowMs: number, agingSeconds: number): number {
  const rank = forkSeatPoolPriorityRank(priority);
  const routine = forkSeatPoolPriorityRank("routine");
  if (agingSeconds <= 0 || rank <= routine) return rank;
  const sinceMs = Date.parse(since);
  if (!Number.isFinite(sinceMs) || nowMs - sinceMs < agingSeconds * 1000) return rank;
  return Math.max(routine, rank - 1);
}

/** Pending rows addressed to any of `sessions` (in any of their addresses), by priority rank (forkSeatPoolPriorityRank:
 *  the planner hands rows out in this order, so an urgent row goes before older routine ones, T-009034), then longest
 *  waiting first, then by id. With every row at the same rank the order is the plain FIFO it always was. A row waits
 *  from its latest reroute, or from its creation. Only pending rows: a claimed, blocked or closed row is never the
 *  pool's to move. With `refusal` (read only with `refused_cooldown_s` above 0: the job, its model and the pool's
 *  seats), each row says which of those seats refused it, or a row it succeeds (refusedBy). With `aging` (the job's
 *  priority_aging_s above 0), the rank is the effective one: a low row that waited that long ranks as routine. */
function readPendingRows(
  deps: ForkSeatPoolStateReaderDeps, sessions: string[], refusal: { ctx: SeatPoolRefusalContext; seats: ReadonlySet<string> } | null = null,
  aging: { seconds: number; nowMs: number } | null = null,
): SeatPoolPendingRow[] {
  const sessionOf = new Map<string, string>();
  for (const session of sessions) {
    for (const address of deps.sessionAddresses(session)) if (!sessionOf.has(address)) sessionOf.set(address, session);
  }
  if (sessionOf.size === 0) return [];
  // since: the FIFO, from the latest reroute of the queue-fallback, or the creation. pending_since: the age the aging
  // reads (T-010932, S1 of the REVISAO of the PR #26): from the latest move INTO pending made outside the pool (a
  // resolve, an unblock: the transition before it was not pending), or the creation. What the pool itself does keeps
  // it: the reroute pending -> pending and the unpark of the queue-fallback, and the unclaim of its reap or drain (the
  // slot's own session writes it, "unclaimed: reap:<slot>"); so does a pending -> pending transition (a note, a summary,
  // a wake-ladder marker). None of them sends an aged low row back.
  // Both the transition before an entry and the latest entry are found in insertion (transition_id) order, never by
  // the wall-clock ts, which cannot stand in for it when the clock moves backwards (T-011880; as migration 098 and
  // pendingSince in queue-waiting.ts): pending at 09:00, blocked at 11:31, pending again at 11:30 waits from 11:30.
  const rows = deps.db.prepare(
    `SELECT q.qitem_id, q.destination_session, q.tags, q.chain_of_record, q.priority,
            COALESCE((SELECT MAX(t.ts) FROM queue_transitions t WHERE t.qitem_id = q.qitem_id AND t.actor_session = ?), q.ts_created) AS since,
            COALESCE((SELECT t.ts FROM queue_transitions t
                       WHERE t.qitem_id = q.qitem_id AND t.state = 'pending' AND t.actor_session <> ?
                         AND COALESCE(t.transition_note, '') NOT LIKE 'unclaimed: ${FORK_SEAT_POOL_REAP_REASON}%'
                         AND COALESCE(t.transition_note, '') NOT LIKE 'unclaimed: ${FORK_SEAT_POOL_DRAIN_REASON}%'
                         AND COALESCE((SELECT p.state FROM queue_transitions p
                                        WHERE p.qitem_id = t.qitem_id AND p.transition_id < t.transition_id
                                        ORDER BY p.transition_id DESC LIMIT 1), '') <> 'pending'
                       ORDER BY t.transition_id DESC LIMIT 1),
                     q.ts_created) AS pending_since
       FROM queue_items q
      WHERE q.state = 'pending' AND q.destination_session IN (${[...sessionOf.keys()].map(() => "?").join(",")})
      ORDER BY since, q.qitem_id`,
  ).all(FALLBACK_ACTOR, FALLBACK_ACTOR, ...sessionOf.keys()) as Array<{ qitem_id: string; destination_session: string; tags: string | null; chain_of_record: string | null; priority: string | null; since: string; pending_since: string }>;
  // A stable sort over the SQL order: within a rank, the rows keep since, then qitem_id; a row that aged into its rank
  // is placed by pending_since, how long it really waited (a low row of 3 h rerouted 1 min ago goes before a routine
  // row of 10 min).
  const keyed = rows.map((row) => {
    const plain = forkSeatPoolPriorityRank(row.priority);
    const rank = aging ? forkSeatPoolEffectiveRank(row.priority, row.pending_since, aging.nowMs, aging.seconds) : plain;
    return { row, rank, key: rank < plain ? row.pending_since : row.since };
  });
  keyed.sort((a, b) => a.rank - b.rank || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  rows.splice(0, rows.length, ...keyed.map((k) => k.row));
  return rows.map((row) => {
    const refusedBy = refusal ? readRefusedBy(refusal.ctx, row.qitem_id, row.chain_of_record, refusal.seats) : [];
    return {
      qitemId: row.qitem_id, destination: sessionOf.get(row.destination_session)!, waitingSince: row.since,
      tags: row.tags ? JSON.parse(row.tags) as string[] : [],
      // T-035776 (L4): what a seat retained above max may take, and for how long the row really waited.
      priority: row.priority, pendingSince: row.pending_since,
      ...(refusedBy.length > 0 ? { refusedBy } : {}),
    };
  });
}

/** The view's `busyProcess`, only when it was read. */
function busyOf(busy: string | null | undefined): { busyProcess?: string | null } {
  return busy === undefined ? {} : { busyProcess: busy };
}

/**
 * For a spec whose `dispatch_to_parked` sets `busy_processes`: the seats that could take a row now (seatPoolCanReceive
 * read without the processes: free, since T-006251 B1, or parked) or that the plan may drain as held by their context
 * (seatPoolHeldByContext, T-017384), and why each is busy with heavy local work, or null
 * (readSeatPoolBusySessions, with the spec's `busy_orphan_max_age_s`). Undefined for any other spec: nothing is read.
 * The daemon's busy read for the plan, the recheck before a move and the demand command (startup.ts).
 */
export function readForkSeatPoolBusyCandidates(
  spec: SeatPoolSpec, slots: readonly SeatPoolSlotView[], nowMs: number, deps: SeatPoolBusyReadDeps, timeoutMs?: number,
): Promise<ReadonlyMap<string, string | null>> | undefined {
  const programs = spec.dispatchToParked?.busyProcesses;
  if (!programs?.length) return undefined;
  // A seat the plan may empty by return_long_gates is read too (T-012673, S1 of the cross review): its rows must not move
  // while it runs a busy program, so the return's recheck asks this read like a move does.
  // A seat held only by its context is read too (T-017384): the plan drains it only while no busy program runs in it.
  const candidates = slots.filter((slot) => seatPoolCanReceive(spec, slot, nowMs) !== null
    || seatPoolLongGateRows(spec, { ...slot, busyProcess: null }, nowMs) !== null
    || seatPoolHeldByContext(spec, slot, nowMs)).map((slot) => slot.sessionName);
  // T-035969: a parked seat is held by its work in a systemd unit too (OPENRIG_SESSION_NAME); the free ones, not yet
  const parked = slots.filter((slot) => seatPoolCanReceive(spec, slot, nowMs) === "parked").map((slot) => slot.sessionName);
  return readSeatPoolBusySessions(candidates, programs, deps, {
    ...(timeoutMs !== undefined ? { timeoutMs } : {}),
    ...(parked.length > 0 ? { sessionNameSeats: parked } : {}),
    // T-016495: a reason that names an ignored program then says nothing else holds the seat (seatPoolLongGateBusy)
    ...(spec.returnLongGates?.ignoreBusyProcesses ? { lastPrograms: spec.returnLongGates.ignoreBusyProcesses } : {}),
    ...(spec.dispatchToParked?.busyOrphanMaxAgeSeconds !== undefined ? { orphanMaxAgeSeconds: spec.dispatchToParked.busyOrphanMaxAgeSeconds } : {}),
  });
}

/**
 * T-021588: the usage-limit pools as a seat pool reads them. The provider reader (deriveUsageLimitPools) puts every Claude
 * seat that declares no home of its own in one pool (`claude:local`), so one seat's reactive failure limits every Claude
 * seat on the host. Behind a proxy that spreads the seats over several accounts, the statusline carries no windows and
 * that pool can't be split, and a seat of another rig out of usage held every seat pool for the retry interval (25/11).
 * The `claude:local` pool whose seats show no fresh statusline window (signalEligibleForAutomation), so the only
 * evidence is a reactive failure, becomes one pool per seat that failed (`claude:seat:<session>`, as the reader's
 * conflicting-windows branch keys it), each with its own expiry: its own stated reset, else its own failure plus
 * `fallbackSeconds`. A pool with a fresh window keeps the reader's sharing; a declared home (`claude:home:<home>`), the
 * seat-keyed pools and a Codex pool are left as they are. The wake ladder reads the provider's
 * pools on its own; this changes only the pools' read (startup.ts, usageLimitedSessions).
 */
export function forkSeatPoolUsageLimitPools(input: {
  pools: readonly UsageLimitPool[]; signals: readonly ProviderSignal[]; now: Date; fallbackSeconds: number;
}): UsageLimitPool[] {
  const nowMs = input.now.getTime();
  const nowIso = input.now.toISOString();
  const result: UsageLimitPool[] = [];
  for (const pool of input.pools) {
    if (pool.poolKey !== "claude:local") {
      result.push(pool);
      continue;
    }
    const seats = new Set(pool.seatSessions);
    const lane = input.signals.filter((signal) => signal.provider === "claude" && signal.seatSession !== undefined && seats.has(signal.seatSession));
    if (lane.some((signal) => signal.window !== undefined && signalEligibleForAutomation(signal, nowIso).eligible)) {
      result.push(pool);
      continue;
    }
    const own = new Map<string, { stated: number[]; fallback: number[] }>();
    for (const signal of lane) {
      if (signal.sourceClass !== "provider_event" || signal.authority !== "reactive_error") continue;
      if (!signalEligibleForAutomation(signal, nowIso).eligible) continue;
      const entry = own.get(signal.seatSession!) ?? { stated: [], fallback: [] };
      const stated = Date.parse(signal.resetsAt ?? "");
      if (Number.isFinite(stated) && stated > nowMs) entry.stated.push(stated);
      const fallback = Date.parse(signal.asOf) + input.fallbackSeconds * 1000;
      if (Number.isFinite(fallback) && fallback > nowMs) entry.fallback.push(fallback);
      own.set(signal.seatSession!, entry);
    }
    for (const [seat, { stated, fallback }] of own) {
      const expiryMs = stated.length > 0 ? Math.max(...stated) : fallback.length > 0 ? Math.max(...fallback) : null;
      if (expiryMs === null) continue;
      result.push({
        poolKey: `claude:seat:${seat}`, provider: "claude", seatSessions: [seat],
        expiresAt: new Date(expiryMs).toISOString(), source: stated.length > 0 ? "provider-reset" : "config-fallback",
      });
    }
  }
  return result.sort((a, b) => a.poolKey.localeCompare(b.poolKey));
}

/** The pool's state as the planner sees it. */
export function readForkSeatPoolState(deps: ForkSeatPoolStateReaderDeps, job: { jobId: string; targetSession: string; spec: SeatPoolSpec }): SeatPoolState {
  const { db } = deps;
  const row = db.prepare(
    `SELECT n.id AS node_id, n.logical_id, r.id AS rig_id, r.name AS rig_name, p.namespace
       FROM sessions s JOIN nodes n ON n.id = s.node_id JOIN rigs r ON r.id = n.rig_id JOIN pods p ON p.id = n.pod_id
      WHERE s.session_name = ? ORDER BY s.id DESC LIMIT 1`,
  ).get(physicalSessionName(db, job.targetSession)) as
    | { node_id: string; logical_id: string; rig_id: string; rig_name: string; namespace: string }
    | undefined;
  const model: SeatPoolModel | null = row && row.logical_id.startsWith(`${row.namespace}.`)
    ? {
        rigId: row.rig_id, rigName: row.rig_name, podNamespace: row.namespace, memberId: row.logical_id.slice(row.namespace.length + 1),
        logicalId: row.logical_id, nodeId: row.node_id, sessionName: job.targetSession,
      }
    : null;
  const empty: SeatPoolState = { model, modelCause: "working", restoring: false, slots: [], adoptable: [], pending: [], demand: null, lastScaleAt: null };
  if (!model) return empty;

  // T-021588, T-021651: a seat is out of usage by its own limit only, never by its model's or another seat's. Behind a
  // proxy that spreads the seats over several accounts, the model's reactive failure says nothing of a seat's account;
  // where the account is shared (a declared home, a pool kept whole), the seat's own signal already puts it in the pool.
  const causeOf = (nodeId: string, sessionName: string, state: ArbitratedSeatState | null): SeatPoolSeatCause => {
    if (deps.usageLimited?.(sessionName)) return "usage_limit";
    if (deps.seatStopped(nodeId)) return "stopped";
    if (state && state.needsInput.count > 0) return "needs_input";
    return state?.activity === "idle-at-prompt" && !state.backgroundWork ? "idle" : "working";
  };
  const nodeExists = (nodeId: string) => !!db.prepare("SELECT 1 FROM nodes WHERE id = ? AND rig_id = ?").get(nodeId, model.rigId);
  // dispatch_to_parked: the view gains what seatPoolCanReceive reads for a parked seat. Without the key the view is the
  // one from before it, field for field.
  const parkedRule = job.spec.dispatchToParked !== undefined;
  // return_long_gates (T-012673): the same facts, with each park's blockedSince, up to max_rows blocked rows. Without
  // either key nothing more is read.
  const longGates = job.spec.returnLongGates;
  const readFacts = parkedRule || longGates !== undefined;
  const maxOpenRows = Math.max(job.spec.dispatchToParked?.maxOpenRows ?? 1, longGates?.maxRows ?? 1);
  const busyRule = parkedRule && (job.spec.dispatchToParked?.busyProcesses?.length ?? 0) > 0 && deps.busyProcess;
  // refused_cooldown_s above 0: each seat's parked refusal and each waiting row's refusing seats (T-008296).
  const refusedCooldown = seatPoolRefusedCooldown(job.spec);
  // context_limit_percent above 0 (absent: 40): each seat the pool added carries its context reading (T-012383).
  const readContext = seatPoolContextLimit(job.spec) > 0 && deps.contextUsage ? deps.contextUsage : null;
  const nowMs = deps.now?.() ?? Date.now();
  const poolMoves = refusedCooldown > 0 ? readPoolMoves(db, job.jobId, nowMs) : [];
  const seatAddresses = new Map<string, string[]>();
  const refusalCtx: SeatPoolRefusalContext = {
    db, jobId: job.jobId, modelAddresses: new Set(deps.sessionAddresses(model.sessionName)), giveBackTags: new Set(seatPoolGiveBackTags(job.spec)),
    addressesOf: (seat) => {
      if (!seatAddresses.has(seat)) seatAddresses.set(seat, deps.sessionAddresses(seat));
      return seatAddresses.get(seat)!;
    },
  };
  const slots = deps.slots.listOpen(job.jobId).map((slot): SeatPoolSlotView => {
    const present = slot.nodeId !== null && nodeExists(slot.nodeId);
    const state = present ? deps.seatState(slot.nodeId!) : null;
    const idle = state?.activity === "idle-at-prompt" && state.needsInput.count === 0 && !state.backgroundWork;
    const sessionName = forkSeatSessionName(slot.logicalId, model.rigName);
    const facts = present && readFacts && deps.rowFacts
      ? (longGates ? deps.rowFacts(sessionName, maxOpenRows, { returnTo: longGates.to, returnGates: longGates.gates }) : deps.rowFacts(sessionName, maxOpenRows))
      : null;
    const refusal = present && refusedCooldown > 0 && slot.opId !== null
      ? parkedRefusalOf(refusalCtx, poolMoves, sessionName, refusedCooldown, nowMs) : null;
    const openRows = present ? (facts ? facts.rows.length : deps.openRows(sessionName).length) : 0;
    // T-018090: an adopted seat is never drained, so no refusal of the release command can hold it.
    const refusedUntil = slot.opId !== null && deps.releaseRefusedUntilMs
      ? deps.releaseRefusedUntilMs(job.jobId, { slotId: slot.slotId, nodeId: slot.nodeId, openRows }) : null;
    return {
      slotId: slot.slotId,
      logicalId: slot.logicalId,
      sessionName,
      nodeId: slot.nodeId,
      phase: slot.phase as Exclude<SeatPoolSlotPhase, "retired">,
      adopted: slot.opId === null,
      nodeExists: present,
      openRows,
      heldMessages: present ? deps.heldMessages(slot.nodeId!) : 0,
      idleSince: idle ? state!.changedAt : null,
      // A seat of the pool whose session is gone is reaped, which a usage limit doesn't hold, so for it a stopped session
      // comes before its account's usage; for the model, which the pool can only launch, the usage limit comes first.
      cause: !present || deps.seatStopped(slot.nodeId!) ? "stopped" : causeOf(slot.nodeId!, sessionName, state),
      ...(present && readFacts
        ? { atPrompt: state?.activity === "idle-at-prompt" && state.needsInput.count === 0, backgroundWork: !!state?.backgroundWork }
        : {}),
      ...(facts?.parked ? { parked: facts.parked } : {}),
      ...(facts?.parkedRows ? { parkedRows: facts.parkedRows } : {}),
      ...busyOf(busyRule && present ? deps.busyProcess!(sessionName) : undefined),
      ...(refusal ? { parkedRefusal: refusal } : {}),
      ...(readContext && present && slot.opId !== null ? contextOf(readContext(slot.nodeId!, sessionName)) : {}),
      ...(typeof refusedUntil === "number" ? { releaseRefusedUntilMs: refusedUntil } : {}),
    };
  });
  const adoptable = job.spec.adopt.flatMap((logicalId) => {
    const node = db.prepare("SELECT id FROM nodes WHERE rig_id = ? AND logical_id = ?").get(model.rigId, logicalId) as { id: string } | undefined;
    return node && node.id !== model.nodeId && !deps.slots.isLinked(node.id) ? [{ logicalId, nodeId: node.id }] : [];
  });
  const retired = deps.slots.listRetired(job.jobId).map((logicalId) => forkSeatSessionName(logicalId, model.rigName));
  const readLoad = parkedRule && (job.spec.dispatchToParked?.parkedMaxLoadPerCpuPercent ?? 0) > 0 && deps.hostSample;
  return {
    model,
    modelCause: causeOf(model.nodeId, model.sessionName, deps.seatState(model.nodeId)),
    restoring: deps.restoring(model.rigId),
    slots,
    adoptable,
    pending: readPendingRows(
      deps, [model.sessionName, ...slots.map((slot) => slot.sessionName), ...retired],
      refusedCooldown > 0 ? { ctx: refusalCtx, seats: new Set(slots.map((slot) => slot.sessionName)) } : null,
      seatPoolPriorityAging(job.spec) > 0 ? { seconds: seatPoolPriorityAging(job.spec), nowMs } : null,
    ),
    demand: job.spec.demandCmd ? deps.demand(job.jobId) : null,
    lastScaleAt: deps.slots.lastScaleAt(job.jobId),
    ...(readLoad ? { forkHostLoadPerCpuPercent: forkHostLoadPerCpuPercent(deps.hostSample!()) } : {}),
    ...(longGates && deps.acceptsDestination && !deps.acceptsDestination(longGates.to) ? { returnLongGatesRefused: true as const } : {}),
  };
}

/** A seat's rows inside a pool's dispatch window, as the parked-owner reminder asks for them (inPoolDispatchWindow). */
export type PoolDispatchWindowReader = (sessionName: string, qitemIds: string[], lastReminder: () => SeatReminder | null) => ReadonlySet<string>;

/** What reading a seat's dispatch window in the fork's pools takes (readForkSeatPoolDispatchWindow, T-031314). */
export interface ForkSeatPoolDispatchWindowReads {
  db: Database.Database;
  jobsRepo: { listActive(): Array<Pick<WatchdogJob, "jobId" | "policy" | "specYaml" | "targetSession" | "intervalSeconds" | "scanIntervalSeconds">> };
  /** The pool's state as the policy's plan reads it (startup.ts's readPoolState), with the usage and busy reads given. */
  readState(
    job: { jobId: string; targetSession: string; spec: SeatPoolSpec },
    usageLimited: ReadonlySet<string>,
    busy: ReadonlyMap<string, string | null> | undefined,
  ): SeatPoolState;
  /** The seats out of provider usage, read without waiting: the limits the pools' latest reads remembered
   *  (SeatPoolUsageLimitMemory, each until its reset). */
  usageLimited(): ReadonlySet<string>;
  /** The pool's latest busy read (readForkSeatPoolBusyCandidates) and when it was made, or undefined. Asked only for a
   *  spec with `dispatch_to_parked.busy_processes`; absent, or older than two of the job's evaluations, none is used. */
  latestBusyRead?(jobId: string): { atMs: number; busy: ReadonlyMap<string, string | null> } | undefined;
  now(): number;
}

/**
 * mvschwarz/openrig#4502 (#4558), ported to the fork's pools (T-031314): which of `qitemIds`, rows of the seat
 * `sessionName`, are inside the dispatch window of an active `fork-seat-pool` job whose model seat that is
 * (forkSeatPoolDispatchWindow). The upstream's reader (readSeatPoolDispatchWindow, seat-pool-executor.ts) reads only the
 * upstream's `seat-pool` jobs and finds their model by the upstream's `model_node_id`, so with the VM's pools, all of them
 * the fork's, it left every row in the reminder (REVISAO-F1 of T-031266, B1). This reader leaves that one as it is.
 *
 * The fork's pool finds its model as its policy does: the job's target (watchdogJobTarget over its stored spec), the seat
 * whose latest session has that name now (readForkSeatPoolState). Only a pool that can dispatch has a window: an active
 * job whose spec reads (parseSeatPoolSpec), not under `drain`, its model found and its rig not being restored. Its state is
 * read as the plan reads it, with the usage limits remembered now (`usageLimited`) and, under `busy_processes`, the
 * pool's latest busy read while it is no older than two of the job's evaluations; without one, every seat counts as busy.
 * The cadence is the job's as the scheduler reads it (`scanIntervalSeconds`, or else `intervalSeconds`), and the demand
 * command's answer counts as the policy counts it (two `intervalSeconds`).
 *
 * The same pool also leaves out the rows it owns whatever its capacity (forkSeatPoolOwnedRows, #5158, T-035450): with a
 * serving seat, a tagged row to the model stays the pool's past the window for SEAT_POOL_OWNED_EVALUATIONS evaluations
 * (or one cooldown) more, but not again once the last reminder to that seat's occupant (`lastReminder`) named it.
 *
 * `sessionName` is the model seat when the queue reaches the model's node by it now (an adopted physical session too), or,
 * when no node holds it now, when it is the pool's target and no other seat's session holds or held that spelling, as the
 * upstream's reader reads its model seat (#4590). A name another node holds now is not the model seat.
 */
export function readForkSeatPoolDispatchWindow(
  deps: ForkSeatPoolDispatchWindowReads, sessionName: string, qitemIds: readonly string[], lastReminder: () => SeatReminder | null = () => null,
): Set<string> {
  const inWindow = new Set<string>();
  const asked = new Set(qitemIds);
  if (asked.size === 0) return inWindow;
  const latestNode = deps.db.prepare("SELECT node_id FROM sessions WHERE session_name = ? ORDER BY id DESC LIMIT 1");
  for (const job of deps.jobsRepo.listActive()) {
    if (job.policy !== FORK_SEAT_POOL_POLICY_NAME) continue;
    let targetSession: string;
    let spec: SeatPoolSpec;
    try {
      const parsed = parseWatchdogSpec(job.specYaml);
      const pool = parseSeatPoolSpec(parsed.context);
      if (!("spec" in pool)) continue;
      targetSession = watchdogJobTarget(job, parsed.target).session;
      spec = pool.spec;
    } catch {
      continue; // a spec that doesn't read holds the pool (makeSeatPoolPolicy): no window
    }
    if (spec.drain) continue;
    // The model's node as readForkSeatPoolState finds it, read first so a seat that is no pool's model costs no pool read.
    const modelNodeId = (latestNode.get(physicalSessionName(deps.db, targetSession)) as { node_id: string } | undefined)?.node_id;
    if (!modelNodeId || !isForkModelSeatName(deps.db, modelNodeId, targetSession, sessionName)) continue;
    const cadence = job.scanIntervalSeconds ?? job.intervalSeconds;
    const nowMs = deps.now();
    const busyRead = spec.dispatchToParked?.busyProcesses?.length ? deps.latestBusyRead?.(job.jobId) : undefined;
    const busy = busyRead && nowMs - busyRead.atMs <= 2 * cadence * 1000 ? busyRead.busy : undefined;
    const state = deps.readState({ jobId: job.jobId, targetSession, spec }, deps.usageLimited(), busy);
    if (state.model?.nodeId !== modelNodeId) continue;
    for (const qitemId of forkSeatPoolDispatchWindow(spec, state, cadence, nowMs, 2 * job.intervalSeconds * 1000)) {
      if (asked.has(qitemId)) inWindow.add(qitemId);
    }
    // #5158 (T-035450): a pool with a serving seat owns its tagged rows to the model whatever its capacity, past the window
    // until the hold ends (forkSeatPoolOwnedRows). A row the last reminder named isn't owned again.
    for (const qitemId of forkSeatPoolOwnedRows(spec, state, cadence, nowMs, lastReminder())) {
      if (asked.has(qitemId)) inWindow.add(qitemId);
    }
  }
  return inWindow;
}

/** Whether the seat named `sessionName` is the fork pool's model seat (readForkSeatPoolDispatchWindow): by the node the name
 *  reaches now, as the queue resolves it (an adopted physical session included); when it reaches no single node now, by
 *  the pool's target, unless another seat's session holds or held that spelling. */
function isForkModelSeatName(db: Database.Database, modelNodeId: string, targetSession: string, sessionName: string): boolean {
  const current = resolveCurrentSessionAddress(db, sessionName);
  if (current !== null) return current.nodeId === modelNodeId;
  return sessionName === targetSession && !hasOtherSeatHistory(db, sessionName, modelNodeId);
}

/**
 * The parked-owner reminder's dispatch window over both pools (startup.ts, T-031314): a row inside the window of any of
 * `readers` (the upstream's `seat-pool`, the fork's `fork-seat-pool`) is left out. A reader that throws gives no row, so
 * every row it would have read stays in the reminder, and the others still answer; an absent reader is skipped.
 */
export function unionPoolDispatchWindows(readers: ReadonlyArray<PoolDispatchWindowReader | undefined>): PoolDispatchWindowReader {
  return (sessionName, qitemIds, lastReminder) => {
    const inWindow = new Set<string>();
    for (const reader of readers) {
      if (!reader) continue;
      try {
        for (const qitemId of reader(sessionName, qitemIds, lastReminder)) inWindow.add(qitemId);
      } catch { /* a window that can't be read leaves its rows in the reminder */ }
    }
    return inWindow;
  };
}

export type ForkSeatPoolEffectResult = { ok: true } | { ok: false; code: string; error: string };

export interface ForkSeatPoolCommandResult {
  exitCode: number | null;
  stdout: string;
  error?: string;
  /** A failed command's stderr, apart from `error` (runForkSeatPoolCommand, T-018178): execFile's `Command failed: <argv>`
   *  can span lines (an argv with a newline), so the log reads the cause from here. Absent: only `error` is known. */
  stderr?: string;
}

/** The daemon operations a run uses, injected so the executor holds no service of its own. */
export interface ForkSeatPoolEffects {
  /** Adds the seat without a session, under the Operation-Id; the same id again returns the node it created. */
  addSlot(input: { model: SeatPoolModel; memberId: string; cwd: string; operationId: string }): Promise<ForkSeatPoolEffectResult & { nodeId?: string }>;
  /** The node an earlier add with this Operation-Id created, without adding anything. */
  operationNodeId(operationId: string): string | null;
  /** The seat's first launch. */
  launchSlot(input: { rigId: string; nodeId: string }): Promise<ForkSeatPoolEffectResult>;
  sessionRunning(nodeId: string): boolean;
  /** Runs `fn` holding the seat's lifecycle lease, so no launch, stop or delivery of the seat comes between its steps. */
  lifecycle<T>(nodeId: string, fn: () => Promise<T>): Promise<T>;
  stopPrecondition(nodeId: string): StopPrecondition;
  /** `killAttempted`: a stop that failed after it tried the kill (stopPhase `kill_attempted`), so the session may be
   *  gone even while its record still reads running. */
  stopSlot(input: { sessionName: string; expected: StopPrecondition }): Promise<ForkSeatPoolEffectResult & { killAttempted?: boolean }>;
  removeSlot(input: { rigId: string; nodeId: string; expected: StopPrecondition }): Promise<ForkSeatPoolEffectResult>;
  runCommand(command: SeatPoolCommand, env: Record<string, string>, signal: AbortSignal): Promise<ForkSeatPoolCommandResult>;
  /** Returns a seat whose session is gone to launchable, after checking in tmux that it is gone. */
  cleanSlot(input: { sessionName: string }): Promise<ForkSeatPoolEffectResult>;
  /** The pending, in-progress and blocked rows addressed to a seat, with their claim time when the queue gives it. */
  openRows(sessionName: string): Array<{ qitemId: string; state: "pending" | "in-progress" | "blocked"; claimedAt?: string | null }>;
  /** A mark on the queue's transitions, taken before the forced pass asks a seat's release command (seatActedSince). */
  queueMark?(): number;
  /** Whether the seat itself claimed, blocked, closed or handed off a row after `mark`, also a row that arrived and was
   *  closed in between (it is in neither picture of its open rows). */
  seatActedSince?(sessionName: string, mark: number): boolean;
  /** Returns an in-progress row to pending, releasing its claim. */
  unclaimRow(input: { qitemId: string; seat: string; reason: string }): ForkSeatPoolEffectResult;
  /** How many reaps moved the row before: its reroutes whose reason is `reap:<seat>`. */
  reapCount(qitemId: string): number;
  /**
   * Moves a row to `to` only if it is still in `state` (pending by default) and addressed to `from`, in one transaction,
   * and wakes `to` when the row is pending. A blocked row (only a reap and a drain's forced pass move one: its seat is
   * going away) keeps what wakes it (QueueRepository.rerouteParked): a timer of its own is armed again for `to`, a live
   * blocker or a person it waits on still wakes it, and a row nothing would wake goes to `to` pending, with a wake.
   * `park` says which.
   */
  moveRow(input: { qitemId: string; from: string; to: string; reason: string; state?: "pending" | "blocked" }):
    ForkSeatPoolEffectResult & { park?: ForkSeatPoolReparkOutcome };
  /**
   * T-012673: hands the rows a seat holds parked on long waits to the fixed seat `to`, each parked there on the same
   * gate, all or none in one transaction (QueueRepository.handoffParkedRows), only while `from` holds exactly these
   * rows and each is still blocked on its `blockedOn`, addressed to `from`; no wake goes to `to`. A destination the
   * queue does not accept is refused (`destination_refused`) before anything is read.
   */
  handoffParked(input: { rows: ReadonlyArray<{ qitemId: string; blockedOn: string; note: string }>; from: string; to: string; dropTags: readonly string[] }):
    ForkSeatPoolEffectResult & { moved?: Array<{ qitemId: string; newQitemId: string; wakeAfterSeconds: number | null; wakeDueAt?: string | null }>; qitemId?: string };
  /** T-012673: whether the queue takes a session as a destination (QueueRepository.acceptsDestination): the
   *  `return_long_gates.to` is checked with it at each run. Absent: not checked. */
  acceptsDestination?(sessionName: string): boolean;
  /** Launches a seat whose session stopped, as `rig launch` does for it. */
  relaunchSeat(input: { rigId: string; logicalId: string }): Promise<ForkSeatPoolEffectResult>;
  /**
   * Where the pool's escalations go, or why there is nowhere: `override` (the spec's `escalation_owner`) when set and
   * the queue accepts it as a destination, otherwise the model's escalation owner. An override the queue refuses is
   * nowhere: an escalation never falls back to the model's owner the spec replaced.
   */
  escalationOwner(modelSession: string, override?: string | null): { owner: string | null; reason: string };
  /** Opens a row to the pool's escalation owner (escalationOwner, with `owner` as the override) about a seat that needs
   *  input, unless one about that seat is open; then the waiting rows the open one doesn't name yet are added to it as
   *  a note (`added`), so an open escalation never hides a row that came after it. */
  escalate(input: { jobId: string; seat: string; model: string; qitemIds: string[]; owner?: string | null }):
    Promise<ForkSeatPoolEffectResult & { qitemId?: string; destination?: string; existing?: boolean; added?: string[] }>;
}

/** How a blocked row of a seat going away was moved (QueueRepository.rerouteParked). */
export type ForkSeatPoolReparkOutcome = "blocker" | "person" | "queue-wait" | "rearmed" | "unparked";

/** The tag on the open escalation about a seat that needs input, followed by that seat: one at a time per seat. */
export const FORK_SEAT_POOL_NEEDS_INPUT_TAG = "seat-pool-needs-input";
/** The reason a reap gives each row it moves, followed by the seat; counting these reroutes counts the row's reaps. */
export const FORK_SEAT_POOL_REAP_REASON = "reap:";
/** The reason the forced pass at a drain's deadline gives each row it moves, followed by the seat. It is not
 *  `reap:`, so a drained row is never counted as one that lost its seat (reapCount). */
export const FORK_SEAT_POOL_DRAIN_REASON = "drain:";

const errorCode = (error: unknown, fallback: string) => {
  const code = (error as { code?: unknown }).code;
  return typeof code === "string" ? code : fallback;
};

/** The executor's row moves and escalations, through the queue repository. */
export function forkSeatPoolQueueEffects(deps: {
  queueRepo: QueueRepository;
  /** Where an escalation about a seat of the pool goes: the model's escalation owner, or why it has none. */
  escalationOwner(modelSession: string): { owner: string | null; reason: string };
}): Pick<ForkSeatPoolEffects, "openRows" | "queueMark" | "seatActedSince" | "unclaimRow" | "reapCount" | "moveRow" | "handoffParked" | "acceptsDestination" | "escalationOwner" | "escalate"> {
  const { queueRepo } = deps;
  const ownerOf = (modelSession: string, override?: string | null): { owner: string | null; reason: string } => {
    if (!override) return deps.escalationOwner(modelSession);
    return queueRepo.acceptsDestination(override)
      ? { owner: override, reason: "the pool's escalation_owner" }
      : { owner: null, reason: `the pool's escalation_owner ${override} is not a destination the queue accepts` };
  };
  return {
    openRows: (sessionName) => queueRepo.listOpenObligationClaims(sessionName, 500),
    queueMark: () => queueRepo.transitionMark(),
    seatActedSince: (sessionName, mark) => queueRepo.sessionActedSince(sessionName, mark),
    unclaimRow: ({ qitemId, seat, reason }) => {
      try {
        queueRepo.unclaim(qitemId, seat, reason);
        return { ok: true };
      } catch (error) {
        return { ok: false, code: errorCode(error, "unclaim_failed"), error: (error as Error).message };
      }
    },
    // The reroute's own transitions, as fallbackLineStart trusts them: written in-process (no identity provenance) by
    // the fallback actor. A transition the update route wrote can carry the same actor and note, and doesn't count.
    reapCount: (qitemId) => queueRepo.listTransitions(qitemId).filter((t) =>
      t.actorSession === FALLBACK_ACTOR && t.identityProvenance === null
      && /^fallback-routed: .* \(reap:[^\s()]+\)$/.test(t.transitionNote ?? "")).length,
    moveRow: ({ qitemId, from, to, reason, state = "pending" }) => {
      try {
        if (state === "blocked") return { ok: true, park: queueRepo.rerouteParked(qitemId, to, reason, { expectDestination: from }).park };
        queueRepo.routeToFallback(qitemId, to, reason, { expectState: state, expectDestination: from, wake: true });
        return { ok: true };
      } catch (error) {
        return { ok: false, code: errorCode(error, "fallback_failed"), error: (error as Error).message };
      }
    },
    handoffParked: ({ rows, from, to, dropTags }) => {
      if (!queueRepo.acceptsDestination(to)) {
        return { ok: false, code: "destination_refused", error: `return_long_gates.to ${to} is not a destination the queue accepts` };
      }
      const moved = queueRepo.handoffParkedRows(rows, to, { expectDestination: from, dropTags, actorSession: OPENRIG_SENDER });
      return moved.ok ? { ok: true, moved: moved.moved } : moved;
    },
    acceptsDestination: (sessionName) => queueRepo.acceptsDestination(sessionName),
    escalationOwner: ownerOf,
    escalate: async ({ jobId, seat, model, qitemIds, owner }) => {
      const tag = `${FORK_SEAT_POOL_NEEDS_INPUT_TAG}:${seat}`;
      const open = queueRepo.list({ tag, activeOnly: true, limit: 1 })[0];
      if (open) {
        const named = [open.body ?? "", ...queueRepo.listTransitions(open.qitemId).map((t) => t.transitionNote ?? "")].join("\n");
        const added = qitemIds.filter((id) => !named.includes(id));
        if (added.length > 0) {
          try {
            queueRepo.update({ qitemId: open.qitemId, actorSession: OPENRIG_SENDER,
              transitionNote: `${seat} still needs input and now also holds: ${added.join(", ")}` });
          } catch (error) {
            return { ok: false, code: errorCode(error, "escalation_note_failed"), error: (error as Error).message };
          }
        }
        return { ok: true, qitemId: open.qitemId, destination: open.destinationSession, existing: true, ...(added.length > 0 ? { added } : {}) };
      }
      const route = ownerOf(model, owner);
      if (!route.owner) return { ok: false, code: "no_escalation_owner", error: route.reason };
      const created = await queueRepo.create({
        sourceSession: OPENRIG_SENDER,
        destinationSession: route.owner,
        summary: `${seat} needs input and holds ${qitemIds.length} waiting row(s)`,
        body: `${seat} is waiting for input (a permission prompt or a question), so it isn't taking the pending row(s) `
          + `addressed to it: ${qitemIds.join(", ")}. Answer its prompt; rig capture ${seat} shows it. `
          + `Raised by seat pool ${jobId}, which opens no other row about ${seat} until this one is closed: rows that `
          + `wait at ${seat} later are added to this row as notes.`,
        tags: [tag],
        wakeTrigger: "openrig",
      });
      return { ok: true, qitemId: created.qitemId, destination: route.owner, existing: false };
    },
  };
}

/** Runs an argv without a shell, with the daemon's environment plus `env`, killed at its timeout or on abort. */
export function runForkSeatPoolCommand(command: SeatPoolCommand, env: Record<string, string>, signal: AbortSignal): Promise<ForkSeatPoolCommandResult> {
  const [file, ...args] = command.argv;
  return new Promise((resolve) => {
    execFile(file!, args, {
      env: { ...process.env, ...env }, signal, timeout: command.timeoutSeconds * 1000, killSignal: "SIGKILL",
      maxBuffer: 1024 * 1024, encoding: "utf8",
    }, (error, stdout, stderr) => {
      if (!error) return resolve({ exitCode: 0, stdout });
      const failure = error as NodeJS.ErrnoException & { code?: number | string; killed?: boolean; signal?: string };
      const timedOut = failure.killed === true && failure.signal === "SIGKILL" && !signal.aborted;
      resolve({
        exitCode: typeof failure.code === "number" ? failure.code : null,
        stdout: stdout ?? "",
        error: timedOut ? `timed out after ${command.timeoutSeconds}s` : failure.message,
        stderr: stderr ?? "",
      });
    });
  });
}

/** The job as stored now, for the re-read before each effect. */
export interface ForkSeatPoolJobView {
  active: boolean;
  targetSession: string;
  /** Null when the stored spec no longer parses: the run stops. */
  spec: SeatPoolSpec | null;
}

export interface ForkSeatPoolExecutorDeps {
  slots: ForkSeatPoolSlots;
  readJob(jobId: string): ForkSeatPoolJobView | null;
  readState(job: { jobId: string; targetSession: string; spec: SeatPoolSpec }): SeatPoolState;
  /** Whether the model or a seat of the pool is out of provider usage, read now. Absent: never. */
  outOfUsage?(job: { jobId: string; targetSession: string; spec: SeatPoolSpec }): Promise<boolean>;
  /** The sessions whose provider account is out of usage, as the plan reads them (its state's "usage_limit" cause),
   *  read before a row moves and before the demand command, so neither gives a row to a seat the plan would not.
   *  Absent: none. */
  usageLimited?(): Promise<ReadonlySet<string>>;
  /** For a spec whose `dispatch_to_parked` sets `busy_processes`: why each seat the plan could give a row (free or
   *  parked, readForkSeatPoolBusyCandidates) is busy with heavy local work, or null, read just before a row moves and before
   *  the demand command. A seat not in the map was not read. Absent: no seat is held back. */
  busySessions?(job: { jobId: string; targetSession: string; spec: SeatPoolSpec }): Promise<ReadonlyMap<string, string | null>>;
  effects: ForkSeatPoolEffects;
  /** The daemon's room for seat launches, shared by every pool. Absent: no limit. */
  launchBudget?: LaunchBudget;
  /** The host's load, read before a row goes to a seat parked on its own wait when the spec's
   *  `dispatch_to_parked.parked_max_load_per_cpu_percent` is set. Default: sampleHost. */
  hostSample?: () => HostSample;
  /** Writes one history entry for the job. */
  record(jobId: string, entry: { failed: boolean; reason: string; notes: Record<string, unknown> }): void;
  /** Told each refusal of the release command with its cause and the backoff it starts (T-018090, the spec's 1.2.6),
   *  for the daemon's log; the history entries stay as they were. Absent: not told. */
  releaseRefusedLog?(jobId: string, event: ForkSeatPoolReleaseRefusal): void;
  /**
   * The drain's history entries for the pool, oldest first. Default: the job's watchdog history in the slots' database
   * (ForkSeatPoolSlots.drainEvents), or, until that shows the job's entries, the ones this executor recorded.
   */
  drainEvents?(jobId: string): SeatPoolDrainEvent[];
  now?: () => Date;
  /** How long one add, launch or drain may take before the run stops waiting for it. Default 10 minutes. */
  effectTimeoutMs?: number;
}

interface Run {
  controller: AbortController;
  /** Effects the run stopped waiting for; the pool stays owned until they settle. */
  lingering: Array<Promise<unknown>>;
  /** Resolves when the run is cancelled. */
  cancelled: Promise<void>;
  /** The plan's own steps, without the effects the run stopped waiting for. */
  applied: Promise<void>;
  done: Promise<void>;
  /** The launch budget's tick the plan was submitted in: every launch of the run counts against it. */
  tick?: LaunchTick;
  /** The usage-limited sessions, read at the run's first move or demand command and again after each lifecycle step
   *  (usageLimitedNow; apply drops it after every step that awaits an effect). */
  usageLimited?: Promise<ReadonlySet<string>>;
}

interface DrainOutcome {
  /** True stops the run. */
  stop: boolean;
  failed?: boolean;
  /** The history entry's reason; null writes none. */
  reason: string | null;
  notes?: Record<string, unknown>;
  /** A reap the release command refused: its result; or, inside the hold the reap's own refusal set (T-018178), when
   *  that hold ends (the command was not asked). */
  refused?: { exitCode: number | null; error: string | null } | { heldUntil: string };
  /** The seat's node was removed: the seat is forgotten next (forget). */
  removed?: true;
}

interface Context {
  jobId: string;
  spec: SeatPoolSpec;
  state: SeatPoolState;
  model: SeatPoolModel;
}

const STOPPED_CODES = new Set(["session_not_live", "no_session"]);
/** The forced pass reads a seat's open rows page by page (openRows is bounded): at most this many reads per seat. */
const SEAT_POOL_DRAIN_MOVE_PASSES = 20;
/** A reroute refused because the row was claimed, closed or moved since the plan: nothing failed. A row fenced by a queue
 *  transfer (`qitem_fenced`, v0.8.0) moved on too: it is another host's work, and it stays pending here behind its fence
 *  (D11 of the v0.8.0 port, T-035222). The slot's removal still waits for the reconciliation (`active_qitems`). */
const ROW_MOVED_ON = new Set(["fallback_state_mismatch", "fallback_destination_mismatch", "qitem_not_found", "qitem_fenced"]);
/** A long-gate handoff refused because the rows or the seat changed since the plan (T-012673), or because a row can't go
 *  as it is (what wakes it, a row of the fixed seat waiting on it; the plan reads both, so only a change since then):
 *  nothing failed, and the rows stay. A destination the queue does not take is a failure (the spec's `to` is wrong),
 *  said once while it lasts (ForkSeatPoolExecutor.longGateTarget). */
const LONG_GATE_SKIPPED = new Set([...ROW_MOVED_ON, "blocked_on_mismatch", "open_rows_mismatch", "wake_kind_unsupported", "dependent_at_target"]);
/** An unclaim refused because the row was closed or released since it was read: the move that follows decides. */
const UNCLAIM_MOVED_ON = new Set(["qitem_not_in_progress", "qitem_not_found"]);
const NO_SESSIONS: ReadonlySet<string> = new Set();

/** The busy seats as the executor read them just before a move or the demand command (busyNow): not read, read, or a
 *  read that failed, which holds back every seat that could take a row (free or parked, T-006251). */
type BusyRead = { notRead: true } | { read: ReadonlyMap<string, string | null> } | { failed: string };
const NOT_READ: BusyRead = { notRead: true };

/** The slot as busyNow read it: its `busyProcess` from the read, or the failure for every seat; unchanged when not
 *  read. A seat the read left out (it could take no row when the read picked its seats, and can now) counts as not
 *  read, which holds it back as a failed read does. */
function withBusy(slot: SeatPoolSlotView, busy: BusyRead): SeatPoolSlotView {
  if ("failed" in busy) return { ...slot, busyProcess: busy.failed };
  if ("read" in busy) {
    return { ...slot, busyProcess: busy.read.has(slot.sessionName) ? busy.read.get(slot.sessionName)! : "busy processes not read for this seat" };
  }
  return slot;
}
const holdsWork = (slot: SeatPoolSlotView) => slot.openRows > 0 || slot.heldMessages > 0;
/** A picture of a seat's open rows: each row's state and claim time, by id. */
const rowPicture = (rows: ReadonlyArray<{ qitemId: string; state: string; claimedAt?: string | null }>): Map<string, string> =>
  new Map(rows.map((row) => [row.qitemId, `${row.state}|${row.claimedAt ?? ""}`]));
/**
 * Whether the seat worked on its rows between two pictures (rowPicture): a row whose state or claim time changed (a
 * claim, a release and claim again, a block, pending straight to blocked), a row gone (closed, handed off), or a new
 * row that is not pending. Only a pending row that arrived is not work: nothing took it.
 */
const tookRowsSince = (before: Map<string, string>, after: Map<string, string>): boolean =>
  [...before].some(([id, face]) => after.get(id) !== face)
  || [...after].some(([id, face]) => !before.has(id) && !face.startsWith("pending|"));
/** What the delivery guard refuses a lifecycle lease with: a typing guard on hold, or a draft-aware seat with input. */
const GUARD_REFUSALS = new Set(["typing_guard_enabled", "draft_aware_lifecycle"]);
interface GuardRefused { guardRefused: string; error: string }
const isGuardRefused = (value: unknown): value is GuardRefused => typeof value === "object" && value !== null && "guardRefused" in value;

/**
 * What the forced pass did with one seat: taken out (no `why`), left with why, or still to ask again (`unavailable`: its
 * release command did not answer); `stop` ends the run. `exitCode`: the release command's in this pass, null when it
 * did not run.
 */
interface ForcedOutcome {
  stop?: true;
  why?: SeatPoolLeftWhy;
  /** Left after its stop (leftStopped). */
  stopped?: true;
  unavailable?: true;
  exitCode?: number | null;
  moved: Array<{ qitemId: string; to: string }>;
}
/** A release command that did not answer, as against one that refused: exit 3 (the pool's stop switch), exit 5 (a
 *  source it reads did not answer) or no exit code (its timeout). The forced pass asks it again. */
const releaseUnanswered = (result: ForkSeatPoolCommandResult) => result.exitCode === null || result.exitCode === 3 || result.exitCode === 5;
/** The wait after a seat's relaunch fails before the pool tries it again: doubled by each failure in a row, up to the
 *  ceiling. A relaunch counts as failed when its launch fails, and when its seat is stopped again at the next plan. */
export const FORK_SEAT_POOL_RELAUNCH_BACKOFF_FIRST_MS = 60_000;
export const FORK_SEAT_POOL_RELAUNCH_BACKOFF_MAX_MS = 30 * 60_000;
/** T-018090 (the head-of-line block): a seat whose release command refused it is held out of the drain order for
 *  `release_refused_backoff_s` (default 300 s, T-018178), doubled by each refusal in a row of the same occupant, at most
 *  30 min (SEAT_POOL_RELEASE_REFUSAL_MAX_SECONDS); a full seat (the context drain, T-017384), whose context only grows,
 *  for a minute first, doubled by each refusal in a row of the same occupant for the same cause, at most 15 min
 *  (FORK_SEAT_POOL_RELEASE_REFUSAL_CONTEXT_MAX_MS; T-020474: the fixed minute asked the full seat again ~6 times an hour). */
export const FORK_SEAT_POOL_RELEASE_REFUSAL_CONTEXT_MS = 60_000;
export const FORK_SEAT_POOL_RELEASE_REFUSAL_CONTEXT_MAX_MS = 15 * 60_000;
/** A refusal of the release command as releaseRefusedLog is told it: where it was asked (`reason`, the variable the
 *  command got), its exit code and the first line of its error (control characters out, secrets redacted, at most
 *  200 characters), the refusals in a row of this occupant and when the plan may ask the seat again. */
export interface ForkSeatPoolReleaseRefusal {
  slot: string;
  sessionName: string;
  sessionId: string | null;
  reason: SeatPoolReleaseReason;
  contextDrain: boolean;
  exitCode: number | null;
  error: string | null;
  streak: number;
  nextEligibleAt: string;
}
/** The refusals in a row of one occupant of a seat (`sessionId`, its latest session) and when the hold ends; with where
 *  the latest was asked (the reap honours only its own, T-018178), the seat's session and the ids of the rows it held
 *  then (not new work: they keep the hold). */
interface ReleaseRefusalBackoff {
  sessionId: string | null; streak: number; untilMs: number; reason: SeatPoolReleaseReason; sessionName: string; rows: string[];
  /** Whether the refusal was of a full seat (the context drain): the streak goes on only for the same cause (T-020474). */
  contextDrain: boolean;
}
/** What the log line says of a failed command with an empty stderr: never its `Command failed: <argv>` (T-018178). */
export const FORK_SEAT_POOL_RELEASE_REFUSAL_NO_STDERR = "command failed (no stderr)";
/** A text's first non-blank line fit for a log line: control characters out, secrets redacted, at most 200 characters. */
const logLine = (text: string): string | null => {
  const line = text.split(/\r?\n/).map((l) => l.replace(/[\u0000-\u001f\u007f]/g, " ").trim()).find((l) => l !== "") ?? "";
  return line === "" ? null : redactTranscriptContent(line).slice(0, 200);
};
/** The cause of a refusal, fit for a log line (ForkSeatPoolReleaseRefusal.error). A failed command's error is execFile's
 *  message, `Command failed: <argv>` and then the command's stderr, and an argv may span lines; so the cause is the
 *  first line of the stderr apart (ForkSeatPoolCommandResult.stderr), a fixed text when it is empty, and the error itself
 *  only when it is not execFile's message (a timeout). An effect that gives no stderr apart: the line after
 *  `Command failed:`, or the fixed text when there is none. The argv never reaches the log (T-018178). */
const errorLine = (result: ForkSeatPoolCommandResult): string | null => {
  const error = result.error ?? "";
  const execFailed = error.startsWith("Command failed:");
  if (error.trim() !== "" && !execFailed) return logLine(error);
  if (result.stderr !== undefined) return logLine(result.stderr) ?? FORK_SEAT_POOL_RELEASE_REFUSAL_NO_STDERR;
  const lines = error.split(/\r?\n/).filter((l) => l.replace(/[\u0000-\u001f\u007f]/g, " ").trim() !== "");
  return lines.length > 1 ? logLine(lines[1]!) : execFailed ? FORK_SEAT_POOL_RELEASE_REFUSAL_NO_STDERR : null;
};
/** A seat whose relaunch failed: how many in a row, when it may be tried again, whether the hold was recorded, and
 *  whether the latest try launched it (its next stop then counts as a failure). */
interface RelaunchBackoff { failures: number; retryAtMs: number; held: boolean; launched: boolean }
const TIMED_OUT = Symbol("timed out");
const NO_ROOM = Symbol("no room");

export class ForkSeatPoolExecutor {
  private readonly runs = new Map<string, Run>();
  private readonly samples = new Map<string, { desired: number; sampledAt: string }>();
  /** The drain entries this executor recorded, read only until the database shows the job's own (drainEvents). */
  private readonly recordedDrain = new Map<string, SeatPoolDrainEvent[]>();
  /**
   * Relaunch backoff, by `<job>|<node>`, in memory: a restart starts it over (one more try per seat, then the backoff
   * again). Kept while the pool's plans keep asking to relaunch the seat; a plan that doesn't (the seat runs again, or
   * holds no waiting row) forgets it.
   */
  private readonly relaunchBackoff = new Map<string, RelaunchBackoff>();
  /**
   * T-018090: the release command's refusals, by `<job>|<slot>`, in memory (a restart forgets them, and each seat is
   * asked once more). A new row on the seat (one it did not hold at the refusal), another occupant, its relaunch by the
   * pool, its retirement, a row the pool moves to it and a release command that agrees forget the seat's entry
   * (releaseRefusedUntilMs, relaunch, pruneReleaseRefusals, dispatch, forgetReleaseRefusal; T-018178).
   */
  private readonly releaseRefusalBackoff = new Map<string, ReleaseRefusalBackoff>();
  /** The `return_long_gates.to` said refused, by job (longGateTarget): said once while the queue refuses it. */
  private readonly longGateRefusedTo = new Map<string, string>();
  private readonly now: () => Date;
  private readonly effectTimeoutMs: number;
  private stopping = false;

  constructor(private readonly deps: ForkSeatPoolExecutorDeps) {
    this.now = deps.now ?? (() => new Date());
    this.effectTimeoutMs = deps.effectTimeoutMs ?? 10 * 60_000;
  }

  /** The demand command's last good answer for the pool, or null. */
  demandSample(jobId: string): { desired: number; sampledAt: string } | null {
    return this.samples.get(jobId) ?? null;
  }

  /** Starts applying a plan; false when the pool already has a run, or the executor is stopping. */
  submit(jobId: string, intents: SeatPoolIntent[]): boolean {
    if (this.stopping || this.runs.has(jobId)) return false;
    const controller = new AbortController();
    const run: Run = {
      controller, lingering: [], applied: Promise.resolve(), done: Promise.resolve(), tick: this.deps.launchBudget?.currentTick(),
      cancelled: new Promise((resolve) => controller.signal.addEventListener("abort", () => resolve(), { once: true })),
    };
    run.applied = this.apply(jobId, intents, run).catch((error) => {
      // openrig#5163 (B2 of the F3): the history entry is another INSERT; with the database still busy it throws too,
      // and an applied/done that rejects has no observer (settled() is only awaited when called): one line, no database.
      try {
        this.deps.record(jobId, { failed: true, reason: "seat_pool_run_failed", notes: { error: (error as Error).message } });
      } catch (recordError) {
        console.warn(`[seat-pool] ${jobId}: run failed (${(error as Error).message}) and its history entry was not recorded: ${(recordError as Error).message}`);
      }
    });
    // The run always ends cleared, so a failed one never leaves the job busy until a restart.
    run.done = run.applied.then(() => Promise.allSettled(run.lingering)).catch(() => undefined).then(() => { this.runs.delete(jobId); });
    this.runs.set(jobId, run);
    return true;
  }

  /** Resolves when the pool's current run, if any, has finished. */
  async settled(jobId: string): Promise<void> {
    await this.runs.get(jobId)?.done;
  }

  /**
   * Cancels every run (commands are killed, no further effect starts) and waits for their steps to end, not for an
   * effect a run stopped waiting for or was waiting for when cancelled: one that never settles can't hold a shutdown.
   * The intent recorded on its seat lets the next start resume it.
   */
  async stop(): Promise<void> {
    this.stopping = true;
    for (const run of this.runs.values()) run.controller.abort();
    await Promise.all([...this.runs.values()].map((run) => run.applied));
  }

  private at(): string {
    return this.now().toISOString();
  }

  private record(jobId: string, failed: boolean, reason: string, notes: Record<string, unknown>): void {
    if ((SEAT_POOL_DRAIN_EVENTS as readonly string[]).includes(reason)) {
      this.recordedDrain.set(jobId, [...(this.recordedDrain.get(jobId) ?? []), { reason, notes }]);
    }
    this.deps.record(jobId, { failed, reason, notes });
  }

  /** The pool's current drain, read from its history entries. */
  private drainEpisode(jobId: string): SeatPoolDrainEpisode | null {
    if (this.deps.drainEvents) return seatPoolDrainEpisode(this.deps.drainEvents(jobId));
    // The history is the clock's source, as the job's stop reads it. What this executor recorded stands in only until
    // the history shows the job's drain entries: the first read that finds them drops the memory, so once the
    // retention prunes them the drain is over here too, and the next run starts a new one (T-004870 r1, rule 2).
    const persisted = this.deps.slots.drainEvents(jobId);
    if (persisted && persisted.length > 0) {
      this.recordedDrain.delete(jobId);
      return seatPoolDrainEpisode(persisted);
    }
    return seatPoolDrainEpisode(this.recordedDrain.get(jobId) ?? []);
  }

  /** The job, spec and pool state read now; null stops the run. */
  private fresh(jobId: string, run: Run): Context | null {
    if (run.controller.signal.aborted) return null;
    const job = this.deps.readJob(jobId);
    if (!job?.active || !job.spec) return null;
    const state = this.deps.readState({ jobId, targetSession: job.targetSession, spec: job.spec });
    if (!state.model || state.restoring) return null;
    return { jobId, spec: job.spec, state, model: state.model };
  }

  /** The usage-limited sessions, read once (the provider's read model is a whole inventory) at the run's first move or
   *  demand command, right after the plan read them, and again after each lifecycle step of the run (apply drops the
   *  read, S3); a failed read is none, as the plan's read is. */
  private usageLimitedNow(run: Run): Promise<ReadonlySet<string>> {
    run.usageLimited ??= (async () => {
      try {
        return (await this.deps.usageLimited?.()) ?? NO_SESSIONS;
      } catch {
        return NO_SESSIONS;
      }
    })();
    return run.usageLimited;
  }

  /** The busy seats read now, only for a spec whose `dispatch_to_parked` sets `busy_processes`. A read that throws
   *  holds back every seat, free or parked (failed), as an unreadable table does in readSeatPoolBusySessions. */
  private async busyNow(jobId: string): Promise<BusyRead> {
    const job = this.deps.readJob(jobId);
    if (!job?.spec || !(job.spec.dispatchToParked?.busyProcesses?.length) || !this.deps.busySessions) return NOT_READ;
    try {
      return { read: await this.deps.busySessions({ jobId, targetSession: job.targetSession, spec: job.spec }) };
    } catch (error) {
      return { failed: `busy processes not read: ${error instanceof Error ? error.message : String(error)}` };
    }
  }

  /** The host's load per CPU read now, only when the spec's parked limit is set (null otherwise or with no reading). */
  private parkedLoadNow(spec: SeatPoolSpec): number | null {
    return (spec.dispatchToParked?.parkedMaxLoadPerCpuPercent ?? 0) > 0 ? forkHostLoadPerCpuPercent((this.deps.hostSample ?? sampleHost)()) : null;
  }

  /** Read just before an add, a launch or a relaunch: the limit can appear after the plan, or while a command runs. */
  private async outOfUsage(ctx: Context): Promise<boolean> {
    return (await this.deps.outOfUsage?.({ jobId: ctx.jobId, targetSession: ctx.model.sessionName, spec: ctx.spec })) ?? false;
  }

  private setIntent(slotId: number, intent: string | null, phase?: Exclude<SeatPoolSlotPhase, "retired">): void {
    this.deps.slots.update(slotId, { intent, ...(phase ? { phase } : {}) });
  }

  /** Waits for an effect until it settles, its timeout passes or the run is cancelled; TIMED_OUT for the last two. */
  private async within<T>(run: Run, start: () => Promise<T>): Promise<T | typeof TIMED_OUT> {
    const pending = start();
    run.lingering.push(pending.catch(() => undefined));
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<typeof TIMED_OUT>((resolve) => { timer = setTimeout(() => resolve(TIMED_OUT), this.effectTimeoutMs); });
    try {
      return await Promise.race([pending, timeout, run.cancelled.then((): typeof TIMED_OUT => TIMED_OUT)]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Runs `fn` under the seat's lifecycle lease (within), or says the delivery guard refused the lease (a typing guard on
   * hold, a draft-aware seat with input): a refusal is that seat's result, never the whole run's.
   */
  private async leased<T>(run: Run, nodeId: string, fn: () => Promise<T>): Promise<T | typeof TIMED_OUT | GuardRefused> {
    try {
      return await this.within(run, () => this.deps.effects.lifecycle(nodeId, fn));
    } catch (error) {
      const code = errorCode(error, "");
      if (GUARD_REFUSALS.has(code)) return { guardRefused: code, error: (error as Error).message };
      throw error;
    }
  }

  /** Records an effect the run stopped waiting for, unless a cancel cut it short, and stops the run. */
  private gaveUp(jobId: string, run: Run, reason: string, notes: Record<string, unknown>): false {
    if (!run.controller.signal.aborted) this.record(jobId, true, reason, { ...notes, code: "effect_timeout" });
    return false;
  }

  /**
   * Runs `start` holding a reservation of the daemon's launch budget, charged to the run's tick, or records why there
   * is no room and returns NO_ROOM without running it. The reservation lasts until every effect `start` began has
   * settled, including one the run stopped waiting for, so a launch past its timeout still counts against the next one.
   */
  private async withLaunchRoom<T>(jobId: string, run: Run, notes: Record<string, unknown>, start: () => Promise<T>): Promise<T | typeof NO_ROOM> {
    if (!this.deps.launchBudget) return start();
    const room = this.deps.launchBudget.reserve(run.tick);
    if (!room.ok) {
      this.record(jobId, false, "seat_pool_held", { reason: "launch_budget", why: room.why, ...room.notes, ...notes });
      return NO_ROOM;
    }
    const started = run.lingering.length;
    try {
      return await start();
    } finally {
      // A cancelled run stops waiting; the room is kept until those effects settle all the same.
      await Promise.race([Promise.allSettled(run.lingering.slice(started)).then(() => room.release()), run.cancelled]);
    }
  }

  private commandEnv(ctx: Context, extra: Record<string, string>): Record<string, string> {
    return { OPENRIG_SEAT_POOL_JOB: ctx.jobId, OPENRIG_SEAT_POOL_MODEL: ctx.model.sessionName, ...extra };
  }

  /** The release command's environment: the slot, and why it is asked. */
  private releaseEnv(ctx: Context, sessionName: string, reason: SeatPoolReleaseReason): Record<string, string> {
    return this.commandEnv(ctx, { OPENRIG_SEAT_POOL_SLOT: sessionName, [SEAT_POOL_RELEASE_REASON_ENV]: reason });
  }

  private async apply(jobId: string, intents: SeatPoolIntent[], run: Run): Promise<void> {
    this.forgetRelaunchBackoff(jobId, intents);
    this.pruneReleaseRefusals(jobId);
    if (!(await this.drainClock(jobId, run))) return;
    this.longGateTarget(jobId);
    for (const intent of intents) {
      if (!this.fresh(jobId, run)) return;
      if (intent.kind === "adopt") this.adopt(jobId, run, intent);
      else if (intent.kind === "add") {
        for (let i = 0; i < intent.count; i++) {
          // The pool's own room is checked before the launch budget's is reserved: an add past `max` is recorded and
          // spends none of the tick's launches.
          const before = this.fresh(jobId, run);
          if (!before) return;
          if (before.spec.drain) break;
          if (seatPoolRoom(before.spec, before.state.slots) === 0) {
            this.recordNoRoom(before, intent.count - i);
            break;
          }
          // The usage check waits on the provider, so it comes before the room is read again and reserved: nothing that
          // changes while it waits (a lowered max, a seat filled) spends the tick's launch on an add that is refused.
          if (await this.outOfUsage(before)) break;
          const ctx = this.fresh(jobId, run);
          if (!ctx) return;
          if (ctx.spec.drain) break;
          if (seatPoolRoom(ctx.spec, ctx.state.slots) === 0) {
            this.recordNoRoom(ctx, intent.count - i);
            break;
          }
          // Room is reserved before the seat is recorded, so a host without room leaves no seat half-added; nothing
          // waits between the room read above, the reservation and the record (allocate).
          const added = await this.withLaunchRoom(jobId, run, { add: intent.count - i }, async () => {
            const slot = this.allocate(jobId, run);
            return !!slot && await this.bringUp(jobId, run, slot.slotId);
          });
          if (added !== true) break;
        }
      } else if (intent.kind === "launch") {
        const slot = this.deps.slots.get(intent.slotId);
        // A retired seat, or one whose launch already ran (its result lost to a restart), starts nothing: no room needed.
        const started = slot && !slot.retiredAt && !(slot.nodeId && this.deps.effects.sessionRunning(slot.nodeId))
          ? await this.withLaunchRoom(jobId, run, { slot: slot.logicalId }, () => this.bringUp(jobId, run, intent.slotId))
          : await this.bringUp(jobId, run, intent.slotId);
        if (started === false) return;
      } else if (intent.kind === "drain") {
        if (!(await this.drain(jobId, run, intent))) return;
      } else if (intent.kind === "remove") {
        if (!(await this.removeUnstarted(jobId, run, intent.slotId))) return;
      } else if (intent.kind === "unlink") {
        this.unlink(jobId, run, intent.slotId);
      } else if (intent.kind === "dispatch") {
        const usageLimited = await this.usageLimitedNow(run);
        // Every move reads the processes (busyNow reads nothing without busy_processes), a free seat's too since
        // T-006251 (B1), and every time (no cache: a suite can start between two moves).
        const busy = await this.busyNow(jobId);
        if (!this.dispatch(jobId, run, intent, usageLimited, busy)) return;
      } else if (intent.kind === "reap") {
        if (!(await this.reap(jobId, run, intent.slotId))) return;
      } else if (intent.kind === "return_long_gate") {
        // The processes are read before the synchronous recheck and move (no await inside them), as a dispatch reads them.
        const busy = await this.busyNow(jobId);
        if (!this.returnLongGate(jobId, run, intent, busy)) return;
      } else if (!(await this.wake(jobId, run, intent))) return;
      // Every step but adopt, unlink, dispatch and return_long_gate awaits a lifecycle effect (a command, a launch, a
      // stop) that can take minutes: an account may run out meanwhile, so the next move or the demand command reads the
      // usage again (S3).
      if (intent.kind !== "adopt" && intent.kind !== "unlink" && intent.kind !== "dispatch" && intent.kind !== "return_long_gate") {
        run.usageLimited = undefined;
      }
    }
    await this.refreshDemand(jobId, run);
  }

  /**
   * Keeps the drain's clock, once per run: records the start of a drain (with its deadline, from `drain_deadline_s`)
   * and its end, and runs the forced pass once the deadline has passed. Only `drain: true` starts the clock, and only
   * while the pool holds a seat it added: a pool shrinking by `idle_grace_s` has no deadline, and one holding only
   * adopted seats (which drain gives back at once) has nothing to time. False stops the run.
   */
  private async drainClock(jobId: string, run: Run): Promise<boolean> {
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const episode = this.drainEpisode(jobId);
    const now = this.now();
    if (!ctx.spec.drain) {
      if (episode) this.record(jobId, false, SEAT_POOL_DRAIN_ENDED, { startedAt: episode.startedAt, endedAt: now.toISOString() });
      return true;
    }
    if (!episode) {
      // Only a seat the pool added can hold a drain: one with none (adopted seats only, or empty) times nothing.
      if (!this.deps.slots.listOpen(jobId).some((slot) => slot.opId !== null)) return true;
      const deadlineAt = ctx.spec.drainDeadlineSeconds > 0 ? new Date(now.getTime() + ctx.spec.drainDeadlineSeconds * 1000).toISOString() : null;
      this.record(jobId, false, SEAT_POOL_DRAIN_STARTED, { startedAt: now.toISOString(), deadlineAt, deadlineSeconds: ctx.spec.drainDeadlineSeconds });
      return true;
    }
    if (episode.deadlineAt === null || episode.expired || now.getTime() < Date.parse(episode.deadlineAt)) return true;
    return this.expireDrain(jobId, run, episode);
  }

  /**
   * The forced pass at a drain's deadline. Each seat the pool added that is still there leaves as a reap takes a seat
   * out, under its lifecycle lease: the release command, told `drain-deadline` (a refusal leaves the seat running, its
   * rows where they are), a stop with the `expected` read at the start, every open row moved to the model (an
   * in-progress one unclaimed first; each only while still addressed to the seat, with the reason `drain:<seat>`), the
   * node's removal, and last `remove_cmd` (forget). A seat whose node is already gone is only forgotten. An adopted seat
   * is never touched. The seats that stay are listed, with why and the release's exit code, in
   * `seat_pool_drain_expired`, recorded once the pass is through.
   *
   * A release command that did not answer (releaseUnanswered) is asked again on the next runs, for up to
   * SEAT_POOL_RELEASE_RETRY_SECONDS after the deadline, and then the seat is left as `release_unavailable`. Until then
   * the pass is not through: each run records `seat_pool_drain_retrying` with what it did so far (the seats left for
   * good, the rows moved, the seats to ask again), and the next run, after a restart too, carries on from it, asking
   * only the seats that did not answer. The pass ends with one `seat_pool_drain_expired` holding all of it.
   */
  private async expireDrain(jobId: string, run: Run, episode: SeatPoolDrainEpisode): Promise<boolean> {
    const left: SeatPoolLeftEntry[] = [...(episode.retry?.left ?? [])];
    const moved: Array<{ qitemId: string; to: string }> = [...(episode.retry?.moved ?? [])];
    const unanswered = new Map((episode.retry?.waiting ?? []).map((w) => [w.slot, w]));
    const waiting: SeatPoolRetryWaiting[] = [];
    const retryUntil = Date.parse(episode.deadlineAt!) + SEAT_POOL_RELEASE_RETRY_SECONDS * 1000;
    // Read at each seat: the commands before it can take minutes, and a seat is never asked again past the window.
    const pastRetry = () => this.now().getTime() >= retryUntil;
    // What the pass did so far (the seats left, the rows moved, the seats still to ask again), kept for the next run
    // when this one stops before the end.
    const keep = () => {
      if (left.length === 0 && moved.length === 0 && waiting.length === 0 && unanswered.size === 0) return;
      this.record(jobId, false, SEAT_POOL_DRAIN_RETRYING, {
        startedAt: episode.startedAt, deadlineAt: episode.deadlineAt, at: this.at(), retryUntil: new Date(retryUntil).toISOString(),
        left, moved, waiting: [...waiting, ...unanswered.values()],
      });
    };
    for (const slot of this.deps.slots.listOpen(jobId)) {
      // An adopted seat was someone else's before the pool: its rows and its session are never the pool's to take.
      if (slot.opId === null) continue;
      if (this.deps.slots.get(slot.slotId)?.retiredAt !== null) continue;
      // Left for good earlier in this pass (refused, or a failed stop or move): not asked, stopped or moved again.
      if (left.some((entry) => entry.slot === slot.logicalId)) continue;
      const asked = unanswered.get(slot.logicalId);
      if (pastRetry() && asked) {
        left.push({ slot: slot.logicalId, why: asked.why ?? "release_unavailable", exitCode: asked.exitCode });
        unanswered.delete(slot.logicalId);
        continue;
      }
      const ctx = this.fresh(jobId, run);
      if (!ctx) { keep(); return false; }
      // Drain turned off during the pass: the drain is over, and the next run records its end.
      if (!ctx.spec.drain) return true;
      const outcome = await this.forceOut(jobId, run, ctx, slot);
      moved.push(...outcome.moved);
      // Cut short: a seat that was waiting stays waiting (with its last exit code) for the next run.
      if (outcome.stop) { keep(); return false; }
      unanswered.delete(slot.logicalId);
      const exitCode = outcome.exitCode ?? null;
      if (outcome.unavailable) {
        if (pastRetry()) left.push({ slot: slot.logicalId, why: "release_unavailable", exitCode });
        else waiting.push({ slot: slot.logicalId, exitCode });
      } else if (outcome.why === "work_arrived" && !pastRetry()) {
        // Working, or only seemed to be (another actor touched its rows): asked again until the window closes.
        waiting.push({ slot: slot.logicalId, exitCode, why: "work_arrived" });
      } else if (outcome.why) left.push({ slot: slot.logicalId, why: outcome.why, exitCode, ...(outcome.stopped ? { stopped: true as const } : {}) });
    }
    if (!this.fresh(jobId, run)) { keep(); return false; }
    // A seat asked again that is gone since (removed by hand, or retired by the stop) is nothing to wait for.
    const notes = { startedAt: episode.startedAt, deadlineAt: episode.deadlineAt, at: this.at(), left, moved };
    if (waiting.length > 0) {
      this.record(jobId, false, SEAT_POOL_DRAIN_RETRYING, { ...notes, retryUntil: new Date(retryUntil).toISOString(), waiting });
      return true;
    }
    this.record(jobId, left.length > 0, SEAT_POOL_DRAIN_EXPIRED, notes);
    return true;
  }

  /**
   * Takes one seat the pool added out at the drain's deadline (expireDrain).
   *
   * A seat the pass already stopped (intent `stop` or `remove`, its session gone), before a restart or a failure, is not
   * asked again: the pass carries on from where it was (its rows to the model, its removal). With its session running
   * it is asked again. Once the seat is stopped, a failure leaves it draining with its intent, never back in admission
   * (where the reap would launch it again). The drain turned off while the release command ran: the seat is not
   * stopped and goes back to admission.
   */
  private async forceOut(jobId: string, run: Run, ctx: Context, slot: ForkSeatPoolSlot): Promise<ForcedOutcome> {
    const view = ctx.state.slots.find((s) => s.slotId === slot.slotId);
    // Never created, or its node is gone already: nothing to stop and no row the pool can still reach there.
    if (!slot.nodeId || !view?.nodeExists) {
      if (!(await this.removeUnstarted(jobId, run, slot.slotId))) return { stop: true, moved: [] };
      if (this.deps.slots.get(slot.slotId)?.retiredAt) return { moved: [] };
      const after = this.fresh(jobId, run)?.state.slots.find((s) => s.slotId === slot.slotId);
      return { why: after?.nodeExists ? "remove_failed" : "remove_cmd_failed", exitCode: null, moved: [] };
    }
    const nodeId = slot.nodeId;
    const sessionName = forkSeatSessionName(slot.logicalId, ctx.model.rigName);
    let exitCode: number | null = null;
    const outcome = await this.leased(run, nodeId, async (): Promise<ForcedOutcome & { removed?: true }> => {
      const inLease = this.fresh(jobId, run);
      // Drain turned off since the deadline: nothing is taken out, and the next run records the drain's end.
      if (!inLease || !inLease.spec.drain) return { stop: true, moved: [] };
      const expected = this.deps.effects.stopPrecondition(nodeId);
      // Before the stop: the seat goes back to admission.
      const leftAs = (why: SeatPoolLeftWhy): ForcedOutcome => {
        this.setIntent(slot.slotId, null, "live");
        return { why, exitCode, moved: [] };
      };
      // After the stop: the seat stays draining, with the intent of the step that failed.
      const leftStopped = (why: SeatPoolLeftWhy, rows: Array<{ qitemId: string; to: string }>): ForcedOutcome => ({ why, stopped: true, exitCode, moved: rows });
      const intent = this.deps.slots.get(slot.slotId)?.intent ?? null;
      const resumed = (intent === "stop" || intent === "remove") && !this.deps.effects.sessionRunning(nodeId);
      if (inLease.spec.releaseCmd && !resumed) {
        // The seat's rows as the release command is asked: the command answers for those.
        const rowsBefore = rowPicture(this.deps.effects.openRows(sessionName));
        const mark = this.deps.effects.queueMark?.() ?? null;
        this.setIntent(slot.slotId, "release");
        const released = await this.deps.effects.runCommand(inLease.spec.releaseCmd, this.releaseEnv(inLease, sessionName, "drain-deadline"), run.controller.signal);
        if (run.controller.signal.aborted) return { stop: true, moved: [] };
        exitCode = released.exitCode;
        if (releaseUnanswered(released)) {
          this.setIntent(slot.slotId, null);
          return { unavailable: true, exitCode, moved: [] };
        }
        // Its work may not be saved: the seat keeps running, and its rows stay with it, held out of the drain order for
        // a while once the drain is turned off (T-018090).
        if (released.exitCode !== 0) {
          this.releaseRefused(jobId, inLease.spec, slot, sessionName, "drain-deadline", seatPoolContextDrainable(inLease.spec, view, this.now().getTime()), released, [...rowsBefore.keys()]);
          return leftAs("release_refused");
        }
        this.forgetReleaseRefusal(jobId, slot.slotId);
        // The drain may have been turned off while the command ran: read it again, as the drain of a free seat does.
        const afterRelease = this.fresh(jobId, run);
        if (!afterRelease) return { stop: true, moved: [] };
        if (!afterRelease.spec.drain) {
          this.setIntent(slot.slotId, null, "live");
          return { stop: true, moved: [] };
        }
        // The lease holds deliveries back, not queue writes (as in the drain of a free seat): a turn already under way
        // may have worked on its rows while the command ran (a claim, a release and claim again, a block, a close),
        // which the command never answered for. That seat is working: it is not stopped, and its rows stay with it. A row
        // that arrived and was closed in between is in neither picture: the queue's transitions say the seat moved it.
        // The pass asks the seat again until the retry window closes (expireDrain): the picture also sees what another
        // actor did to its rows (an auto-unpark, a usage-limit park, a reroute), and the release command answers again.
        if (tookRowsSince(rowsBefore, rowPicture(this.deps.effects.openRows(sessionName)))
          || (mark !== null && this.deps.effects.seatActedSince?.(sessionName, mark) === true)) return leftAs("work_arrived");
      }
      this.setIntent(slot.slotId, "stop", "draining");
      const stopped = await this.deps.effects.stopSlot({ sessionName, expected });
      // A seat whose session is gone (stopped earlier in the pass, or killed by this stop before it failed) stays
      // draining: back in admission, the reap would launch it again.
      if (!stopped.ok && !STOPPED_CODES.has(stopped.code)) {
        // A stop that tried the kill may have failed at the kill itself, the session still alive, or after it (its
        // record already reading exited): tmux says which (the check the reap's clean makes), and only a session it finds
        // gone is a seat stopped. That is the proof a `session_not_live` stop gives: the pass carries on with its rows
        // and its removal.
        const gone = stopped.killAttempted === true
          && await this.deps.effects.cleanSlot({ sessionName }).then((cleaned) => cleaned.ok || cleaned.code === "nothing_to_clean");
        if (!gone) return this.deps.effects.sessionRunning(nodeId) ? leftAs("stop_failed") : leftStopped("stop_failed", []);
      }

      const reason = `${FORK_SEAT_POOL_DRAIN_REASON}${sessionName}`;
      const to = inLease.model.sessionName;
      const rows: Array<{ qitemId: string; to: string }> = [];
      // openRows reads a bounded page: the seat is read again until no row it hasn't seen is left, so a seat with more
      // rows than one page still has them all moved before the removal, which refuses a seat with an open row. The
      // passes are capped against a read that keeps returning rows: a seat that still has rows after the cap is left
      // stopped (move_failed), not handed to a removal that would refuse it.
      const seen = new Set<string>();
      let drained = false;
      for (let pass = 0; pass < SEAT_POOL_DRAIN_MOVE_PASSES; pass++) {
        const page = this.deps.effects.openRows(sessionName).filter((row) => !seen.has(row.qitemId));
        if (page.length === 0) {
          drained = true;
          break;
        }
        for (const row of page) {
          seen.add(row.qitemId);
          if (row.state === "in-progress") {
            const unclaimed = this.deps.effects.unclaimRow({ qitemId: row.qitemId, seat: sessionName, reason });
            if (!unclaimed.ok && !UNCLAIM_MOVED_ON.has(unclaimed.code)) return leftStopped("move_failed", rows);
          }
          // A blocked row keeps what wakes it (moveRow).
          const move = this.deps.effects.moveRow({ qitemId: row.qitemId, from: sessionName, to, reason, state: row.state === "blocked" ? "blocked" : "pending" });
          if (move.ok) rows.push({ qitemId: row.qitemId, to });
          // A row that was claimed, closed or moved since it was read went on without the pool: nothing failed.
          else if (!ROW_MOVED_ON.has(move.code)) return leftStopped("move_failed", rows);
        }
      }
      if (!drained) return leftStopped("move_failed", rows);
      this.setIntent(slot.slotId, "remove");
      // T-007545 (SD2): when it stopped running, before the node (and its sessions) go: a retired seat counts until then
      this.deps.slots.markStopped(slot.slotId, this.at());
      const removed = await this.deps.effects.removeSlot({ rigId: inLease.model.rigId, nodeId, expected });
      if (!removed.ok && removed.code !== "node_not_found") return leftStopped("remove_failed", rows);
      return { moved: rows, exitCode, removed: true };
    });
    if (outcome === TIMED_OUT) {
      this.gaveUp(jobId, run, "seat_pool_drain_failed", { slot: slot.logicalId });
      return { stop: true, moved: [] };
    }
    // The guard refused the lease: nothing was asked or stopped, and the seat is left running, with its rows.
    if (isGuardRefused(outcome)) return { why: "delivery_guard", exitCode: null, moved: [] };
    if (outcome.stop || !outcome.removed) return outcome;
    if (!(await this.forget(jobId, run, slot.slotId))) return { stop: true, moved: outcome.moved };
    return this.deps.slots.get(slot.slotId)?.retiredAt
      ? { moved: outcome.moved, exitCode }
      : { why: "remove_cmd_failed", exitCode, moved: outcome.moved };
  }

  /**
   * Finishes the removal of a seat the drain already stopped (its session gone, its intent `stop` or `remove`), under its
   * lifecycle lease, without asking the release command or stopping again. A seat that holds work since (an open row or
   * a held message), or whose session came back, goes back to admission instead: the reap gives a dead seat's rows back.
   */
  private async resumeRemoval(jobId: string, run: Run, slot: ForkSeatPoolSlot): Promise<boolean> {
    const nodeId = slot.nodeId!;
    const outcome = await this.leased(run, nodeId, async (): Promise<DrainOutcome> => {
      const inLease = this.fresh(jobId, run);
      if (!inLease) return { stop: true, reason: null };
      const view = inLease.state.slots.find((s) => s.slotId === slot.slotId);
      if (!view || holdsWork(view) || this.deps.effects.sessionRunning(nodeId)) {
        this.setIntent(slot.slotId, null, "live");
        return { stop: false, reason: "seat_pool_returned", notes: { why: "work_arrived" } };
      }
      this.setIntent(slot.slotId, "remove", "draining");
      this.deps.slots.markStopped(slot.slotId, this.at());   // T-007545 (SD2), as in the other removals
      const removed = await this.deps.effects.removeSlot({ rigId: inLease.model.rigId, nodeId, expected: this.deps.effects.stopPrecondition(nodeId) });
      if (!removed.ok && removed.code !== "node_not_found") {
        return { stop: false, failed: true, reason: "seat_pool_remove_failed", notes: { code: removed.code, error: removed.error } };
      }
      return { stop: false, reason: "seat_pool_removed", notes: { resumed: true }, removed: true };
    });
    if (outcome === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_drain_failed", { slot: slot.logicalId });
    if (isGuardRefused(outcome)) {
      this.record(jobId, true, "seat_pool_remove_failed", { slot: slot.logicalId, code: outcome.guardRefused, error: outcome.error });
      return true;
    }
    if (outcome.reason) this.record(jobId, outcome.failed === true, outcome.reason, { slot: slot.logicalId, ...outcome.notes });
    return outcome.removed ? this.forget(jobId, run, slot.slotId) : !outcome.stop;
  }

  private adopt(jobId: string, run: Run, intent: Extract<SeatPoolIntent, { kind: "adopt" }>): void {
    const ctx = this.fresh(jobId, run);
    if (!ctx || ctx.spec.drain || !ctx.state.adoptable.some((seat) => seat.nodeId === intent.nodeId)) return;
    const slot = this.deps.slots.adopt({ poolJobId: jobId, logicalId: intent.logicalId, nodeId: intent.nodeId, at: this.at() });
    this.record(jobId, false, "seat_pool_adopted", { slot: slot.logicalId, nodeId: intent.nodeId });
  }

  /** Gives back an adopted seat while the pool drains: its link is retired, and its node and session are left alone. */
  private unlink(jobId: string, run: Run, slotId: number): void {
    const slot = this.deps.slots.get(slotId);
    if (!slot || slot.retiredAt || slot.opId !== null || !this.fresh(jobId, run)?.spec.drain) return;
    this.deps.slots.retire(slotId, this.at());
    this.record(jobId, false, "seat_pool_unlinked", { slot: slot.logicalId });
  }

  /** An add the pool has no room for under `max` (seatPoolRoom): said in the history, never a silent no-op. */
  private recordNoRoom(ctx: Context, add: number): void {
    this.record(ctx.jobId, false, "seat_pool_held", { reason: "max_reached", max: ctx.spec.max, seats: ctx.state.slots.length, add });
  }

  /** Records a new seat (phase `adding`) if the pool, read again, still has room for it. The add checked the usage and
   *  the room just before, with nothing awaited since: this read is the guard of record, not a second wait. */
  private allocate(jobId: string, run: Run): ForkSeatPoolSlot | null {
    const ctx = this.fresh(jobId, run);
    if (!ctx || ctx.spec.drain) return null;
    if (seatPoolRoom(ctx.spec, ctx.state.slots) === 0) {
      this.recordNoRoom(ctx, 1);
      return null;
    }
    const logicalId = this.deps.slots.nextLogicalId(ctx.model);
    return this.deps.slots.insert({ poolJobId: jobId, logicalId, nodeId: null, phase: "adding", intent: "add", opId: randomUUID(), at: this.at() });
  }

  /** Adds (or resolves the add of), prepares and launches a seat. False stops the run. */
  private async bringUp(jobId: string, run: Run, slotId: number): Promise<boolean> {
    let slot = this.deps.slots.get(slotId);
    if (!slot || slot.retiredAt) return true;
    let ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const memberId = slot.logicalId.slice(ctx.model.podNamespace.length + 1);
    const cwd = slotWorkingDirectory(ctx.spec.cwdTemplate, ctx.model.rigName, memberId);

    if (slot.phase === "adding") {
      this.setIntent(slotId, "add");
      const added = await this.within(run, () => this.deps.effects.addSlot({ model: ctx!.model, memberId, cwd, operationId: slot!.opId! }));
      if (added === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_add_failed", { slot: slot.logicalId });
      if (!added.ok || !added.nodeId) {
        // The name is spent; the next add would most likely fail the same way, so the run stops here.
        this.deps.slots.retire(slotId, this.at());
        this.record(jobId, true, "seat_pool_add_failed", { slot: slot.logicalId, ...(added.ok ? { code: "no_node" } : { code: added.code, error: added.error }) });
        return false;
      }
      this.deps.slots.update(slotId, { nodeId: added.nodeId, phase: "added", intent: null });
      slot = this.deps.slots.get(slotId)!;
    }
    if (slot.phase !== "added") return true;

    ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    // Drain turned on since the plan: a seat that hasn't started is removed instead.
    if (ctx.spec.drain) return this.removeUnstarted(jobId, run, slotId);
    const nodeId = slot.nodeId!;
    const sessionName = forkSeatSessionName(slot.logicalId, ctx.model.rigName);
    // A launch that ran but whose result was lost: the session is the evidence.
    if (!this.deps.effects.sessionRunning(nodeId)) {
      if (ctx.spec.prepareCmd) {
        if (await this.outOfUsage(ctx)) return this.holdStart(jobId, slotId, slot.logicalId);
        this.setIntent(slotId, "prepare");
        const prepared = await this.deps.effects.runCommand(ctx.spec.prepareCmd,
          this.commandEnv(ctx, { OPENRIG_SEAT_POOL_SLOT: sessionName, OPENRIG_SEAT_POOL_SLOT_CWD: cwd }), run.controller.signal);
        if (run.controller.signal.aborted) return false;
        if (prepared.exitCode !== 0) {
          this.record(jobId, true, "seat_pool_prepare_failed", { slot: slot.logicalId, exitCode: prepared.exitCode, error: prepared.error ?? null });
          return this.removeUnstarted(jobId, run, slotId);
        }
      }
      ctx = this.fresh(jobId, run);
      if (!ctx) return false;
      if (ctx.spec.drain) return this.removeUnstarted(jobId, run, slotId);
      if (await this.outOfUsage(ctx)) return this.holdStart(jobId, slotId, slot.logicalId);
      this.setIntent(slotId, "launch");
      const launched = await this.within(run, () => this.deps.effects.launchSlot({ rigId: ctx!.model.rigId, nodeId }));
      if (launched === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_launch_failed", { slot: slot.logicalId });
      if (!launched.ok) {
        this.record(jobId, true, "seat_pool_launch_failed", { slot: slot.logicalId, code: launched.code, error: launched.error });
        return this.removeUnstarted(jobId, run, slotId);
      }
    }
    this.setIntent(slotId, null, "live");
    this.deps.slots.markLive(slotId, this.at());   // T-007545 (B1): when the pool started it
    this.record(jobId, false, "seat_pool_launched", { slot: slot.logicalId, nodeId });
    return true;
  }

  /** Leaves a seat added but not launched as it is, while a seat of the pool is out of usage: a later plan launches it. */
  private holdStart(jobId: string, slotId: number, logicalId: string): boolean {
    this.setIntent(slotId, null);
    this.record(jobId, false, "seat_pool_held", { reason: "usage_limit", slot: logicalId });
    return true;
  }

  /**
   * Takes a free seat out of admission and removes it: the release command, a checked stop and a checked removal, all
   * under one lifecycle lease. A seat that gets work (an open row or a held message) before the stop, that isn't idle
   * since the moment the plan read (a message or a nudge woke it, even one that left nothing behind), or whose release
   * command refuses, returns to admission.
   */
  private async drain(jobId: string, run: Run, intent: Extract<SeatPoolIntent, { kind: "drain" }>): Promise<boolean> {
    const { slotId } = intent;
    const slot = this.deps.slots.get(slotId);
    // An adopted seat is never stopped or removed by the pool.
    if (!slot?.nodeId || slot.retiredAt || slot.opId === null) return true;
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const view = ctx.state.slots.find((s) => s.slotId === slotId);
    if (!view?.nodeExists) return this.removeUnstarted(jobId, run, slotId);
    // A seat stopped on its way out (by the forced pass, or by a drain a restart cut short), its session gone, is the
    // forced pass's to finish while the pool drains toward a deadline: it is never put back in admission, where the
    // reap would launch it again, and nothing else is done with it here (forceOut carries on from its intent).
    // A seat the pass left stopped on its way out (listed in its `seat_pool_drain_retrying` or `seat_pool_drain_expired`,
    // which the job's stop shows) is held whatever its session's record reads: a stop that failed after the kill can leave it
    // reading running. Once the drain expired the pass never runs again, so it holds no other seat: one this drain
    // stopped and a restart cut short before its removal is this drain's again, or it would stay draining for ever.
    const episode = this.drainEpisode(jobId);
    const leftByPass = (entries: SeatPoolLeftEntry[] | undefined) =>
      !!entries?.some((entry) => entry.slot === slot.logicalId && seatPoolLeftStopped(entry));
    if (slot.phase === "draining" && (slot.intent === "stop" || slot.intent === "remove") && ctx.spec.drain
      && episode && episode.deadlineAt !== null
      && (leftByPass(episode.expired?.left) || leftByPass(episode.retry?.left)
        || (!episode.expired && !this.deps.effects.sessionRunning(slot.nodeId)))) return true;
    // Any other seat this drain stopped, its removal cut short by a restart (its session gone), carries on to the
    // removal: back in admission, the reap would launch it again only for the drain to take it out once more.
    if (slot.phase === "draining" && (slot.intent === "stop" || slot.intent === "remove") && !this.deps.effects.sessionRunning(slot.nodeId)) {
      return this.resumeRemoval(jobId, run, slot);
    }
    const stillFree = (s: SeatPoolSlotView) => !holdsWork(s) && s.cause === "idle" && s.idleSince === intent.idleSince;
    if (slot.phase === "live") {
      if (!stillFree(view)) return true;
      this.setIntent(slotId, null, "draining");
    } else if (slot.phase !== "draining") return true;

    const nodeId = slot.nodeId;
    const sessionName = forkSeatSessionName(slot.logicalId, ctx.model.rigName);
    const tookWork = (read: Context) => !read.state.slots.some((s) => s.slotId === slotId && stillFree(s));
    const returned = (): DrainOutcome => {
      this.setIntent(slotId, null, "live");
      return { stop: false, reason: "seat_pool_returned", notes: { why: "work_arrived" } };
    };
    const outcome = await this.leased(run, nodeId, async (): Promise<DrainOutcome> => {
      const inLease = this.fresh(jobId, run);
      if (!inLease) return { stop: true, reason: null };
      if (tookWork(inLease)) return returned();
      const expected = this.deps.effects.stopPrecondition(nodeId);
      if (inLease.spec.releaseCmd) {
        // T-018178: the rows as the command is asked (none, for a free seat): one that arrives while it runs is new work.
        const rowsAsked = this.deps.effects.openRows(sessionName).map((row) => row.qitemId);
        this.setIntent(slotId, "release");
        const released = await this.deps.effects.runCommand(inLease.spec.releaseCmd, this.releaseEnv(inLease, sessionName, "idle"), run.controller.signal);
        if (run.controller.signal.aborted) return { stop: true, reason: null };
        if (released.exitCode !== 0) {
          this.setIntent(slotId, null, "live");
          // T-018090: held out of the drain order, so the next plan drains the next seat down; a full seat (as the plan
          // read it, before the drain) for a minute only.
          this.releaseRefused(jobId, inLease.spec, slot, sessionName, "idle", seatPoolContextDrainable(inLease.spec, view, this.now().getTime()), released, rowsAsked);
          return { stop: false, reason: "seat_pool_returned", notes: { why: "release_refused", exitCode: released.exitCode, error: released.error ?? null } };
        }
        this.forgetReleaseRefusal(jobId, slotId);
        // The lease holds deliveries back, not queue writes: a row may have arrived while the command ran.
        const afterRelease = this.fresh(jobId, run);
        if (!afterRelease) return { stop: true, reason: null };
        if (tookWork(afterRelease)) return returned();
      }
      this.setIntent(slotId, "stop");
      const stopped = await this.deps.effects.stopSlot({ sessionName, expected });
      if (!stopped.ok && !STOPPED_CODES.has(stopped.code)) {
        // A seat relaunched since the read is someone's seat now: it goes back to admission, untouched.
        if (stopped.code === "selection_changed") this.setIntent(slotId, null, "live");
        return { stop: false, failed: true, reason: "seat_pool_stop_failed", notes: { code: stopped.code, error: stopped.error } };
      }
      this.setIntent(slotId, "remove");
      // T-007545 (SD2): when it stopped running, before the node (and its sessions) go: a retired seat counts until then
      this.deps.slots.markStopped(slotId, this.at());
      const removed = await this.deps.effects.removeSlot({ rigId: inLease.model.rigId, nodeId, expected });
      if (!removed.ok && removed.code !== "node_not_found") {
        return { stop: false, failed: true, reason: "seat_pool_remove_failed", notes: { code: removed.code, error: removed.error } };
      }
      return { stop: false, reason: "seat_pool_removed", notes: {}, removed: true };
    });
    if (outcome === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_drain_failed", { slot: slot.logicalId });
    // The guard refused the lease: the seat goes back to admission, untouched.
    if (isGuardRefused(outcome)) {
      this.setIntent(slotId, null, "live");
      this.record(jobId, false, "seat_pool_returned", { slot: slot.logicalId, why: "delivery_guard", code: outcome.guardRefused, error: outcome.error });
      return true;
    }
    if (outcome.reason) this.record(jobId, outcome.failed === true, outcome.reason, { slot: slot.logicalId, ...outcome.notes });
    return outcome.removed ? this.forget(jobId, run, slotId) : !outcome.stop;
  }

  /** Removes a seat that never took work, or forgets one whose node is gone. */
  private async removeUnstarted(jobId: string, run: Run, slotId: number): Promise<boolean> {
    const slot = this.deps.slots.get(slotId);
    if (!slot || slot.retiredAt) return true;
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const nodeId = slot.nodeId ?? (slot.opId ? this.deps.effects.operationNodeId(slot.opId) : null);
    const view = ctx.state.slots.find((s) => s.slotId === slotId);
    if (!nodeId) {
      this.deps.slots.retire(slotId, this.at());
      this.record(jobId, false, "seat_pool_removed", { slot: slot.logicalId, why: "never_created" });
      return true;
    }
    if (slot.nodeId && view && !view.nodeExists) {
      if (!(await this.forget(jobId, run, slotId))) return false;
      if (this.deps.slots.get(slotId)?.retiredAt) this.record(jobId, false, "seat_pool_removed", { slot: slot.logicalId, why: "node_gone" });
      return true;
    }
    // An admitted seat may hold work: it leaves only by draining.
    if (slot.phase === "live" || slot.phase === "draining") return true;
    if (!slot.nodeId) this.deps.slots.update(slotId, { nodeId });
    if (this.deps.effects.sessionRunning(nodeId)) {
      // Launched after all: it is a live seat now, and leaves only by draining.
      this.setIntent(slotId, null, "live");
      this.deps.slots.markLive(slotId, this.at());   // T-007545 (B1): its start, as a launch that worked records it
      this.record(jobId, false, "seat_pool_launched", { slot: slot.logicalId, nodeId });
      return true;
    }
    this.setIntent(slotId, "remove");
    const removed = await this.within(run, () => this.deps.effects.removeSlot({ rigId: ctx.model.rigId, nodeId, expected: this.deps.effects.stopPrecondition(nodeId) }));
    if (removed === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_remove_failed", { slot: slot.logicalId });
    if (!removed.ok && removed.code !== "node_not_found") {
      this.record(jobId, true, "seat_pool_remove_failed", { slot: slot.logicalId, code: removed.code, error: removed.error });
      return true;
    }
    this.record(jobId, false, "seat_pool_removed", { slot: slot.logicalId });
    return this.forget(jobId, run, slotId);
  }

  /**
   * Forgets a seat whose node is gone. For a seat the pool added, `remove_cmd` runs first, so what `prepare_cmd` set up
   * can be undone; while it refuses, the seat stays on record, counted against `max` but taking no row, and the next
   * plan, or the next start, runs it again. False stops the run.
   */
  private async forget(jobId: string, run: Run, slotId: number): Promise<boolean> {
    const slot = this.deps.slots.get(slotId);
    if (!slot || slot.retiredAt) return true;
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    if (slot.opId !== null && ctx.spec.removeCmd) {
      const sessionName = forkSeatSessionName(slot.logicalId, ctx.model.rigName);
      const result = await this.deps.effects.runCommand(ctx.spec.removeCmd, this.commandEnv(ctx, { OPENRIG_SEAT_POOL_SLOT: sessionName }), run.controller.signal);
      if (run.controller.signal.aborted) return false;
      if (result.exitCode !== 0) {
        this.record(jobId, true, "seat_pool_remove_cmd_failed", { slot: slot.logicalId, exitCode: result.exitCode, error: result.error ?? null });
        return true;
      }
    }
    this.deps.slots.retire(slotId, this.at());
    return true;
  }

  /**
   * Reaps a seat whose session is gone, under its lifecycle lease, after checking again that it is gone: a seat that
   * came back since the plan is left alone.
   *
   * The release command runs first, as for a drained seat: the session is gone, but its work may not be saved. When it
   * refuses, the seat is launched again instead (its session resumes where it can), and reaped without asking again
   * only if that launch fails. Then the seat is cleaned, which checks in tmux that the session is gone before anything
   * else changes; then `reap_cmd` runs; then each in-progress row is unclaimed and every open row is moved back to the
   * model (a pending one with a wake), each only if it is still addressed to the seat, with the reason `reap:<seat>`. A
   * row that a reap already moved once goes to the model's escalation owner instead, so a row that keeps losing its
   * seat stops cycling through the pool. Then the node is removed with the `expected` read at the start, and last the
   * seat is forgotten (forget). A failed step stops the reap there; the next plan picks it up again.
   */
  private async reap(jobId: string, run: Run, slotId: number, released = false): Promise<boolean> {
    const slot = this.deps.slots.get(slotId);
    if (!slot?.nodeId || slot.retiredAt || slot.phase !== "live") return true;
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const nodeId = slot.nodeId;
    const sessionName = forkSeatSessionName(slot.logicalId, ctx.model.rigName);
    const outcome = await this.leased(run, nodeId, async (): Promise<DrainOutcome> => {
      const inLease = this.fresh(jobId, run);
      if (!inLease) return { stop: true, reason: null };
      const view = inLease.state.slots.find((s) => s.slotId === slotId);
      if (!view || !seatPoolReapable(view)) return { stop: false, reason: null };
      const expected = this.deps.effects.stopPrecondition(nodeId);
      const failed = (step: string, notes: Record<string, unknown>): DrainOutcome => {
        this.setIntent(slotId, null);
        return { stop: false, failed: true, reason: "seat_pool_reap_failed", notes: { step, ...notes } };
      };

      if (!released && inLease.spec.releaseCmd) {
        // T-018178: inside the hold its own refusal set, the reap asks the release command nothing (the same occupant
        // would refuse again) and goes straight to what a refusal leads to, the relaunch; no new refusal is counted.
        const held = this.reapHeldUntilMs(jobId, slot);
        if (held !== null) return { stop: false, reason: null, refused: { heldUntil: new Date(held).toISOString() } };
        const rowsAsked = this.deps.effects.openRows(sessionName).map((row) => row.qitemId);
        this.setIntent(slotId, "release");
        const release = await this.deps.effects.runCommand(inLease.spec.releaseCmd, this.releaseEnv(inLease, sessionName, "reap"), run.controller.signal);
        if (run.controller.signal.aborted) return { stop: true, reason: null };
        if (release.exitCode !== 0) {
          this.setIntent(slotId, null);
          // T-018090: recorded for the occupant that refused; its relaunch below (another occupant) forgets it.
          this.releaseRefused(jobId, inLease.spec, slot, sessionName, "reap", false, release, rowsAsked);
          return { stop: false, reason: null, refused: { exitCode: release.exitCode, error: release.error ?? null } };
        }
        this.forgetReleaseRefusal(jobId, slotId);
      }
      this.setIntent(slotId, "reap");
      // T-007545 (B1 of its review): when it stopped running, before the clean writes its sessions exited now (a seat
      // that died on its own is still 'running' in sessions until then) and before the node goes
      this.deps.slots.markStopped(slotId, this.at());
      const cleaned = await this.deps.effects.cleanSlot({ sessionName });
      if (!cleaned.ok && cleaned.code !== "nothing_to_clean") return failed("clean", { code: cleaned.code, error: cleaned.error });
      if (inLease.spec.reapCmd) {
        const reaped = await this.deps.effects.runCommand(inLease.spec.reapCmd, this.commandEnv(inLease, { OPENRIG_SEAT_POOL_SLOT: sessionName }), run.controller.signal);
        if (run.controller.signal.aborted) return { stop: true, reason: null };
        if (reaped.exitCode !== 0) return failed("reap_cmd", { exitCode: reaped.exitCode, error: reaped.error ?? null });
      }
      const reason = `${FORK_SEAT_POOL_REAP_REASON}${sessionName}`;
      const rows: Array<{ qitemId: string; to: string; escalated?: true; park?: ForkSeatPoolReparkOutcome }> = [];
      for (const row of this.deps.effects.openRows(sessionName)) {
        if (row.state === "in-progress") {
          const unclaimed = this.deps.effects.unclaimRow({ qitemId: row.qitemId, seat: sessionName, reason });
          if (!unclaimed.ok && !UNCLAIM_MOVED_ON.has(unclaimed.code)) return failed("unclaim", { qitemId: row.qitemId, code: unclaimed.code, error: unclaimed.error });
        }
        let to = inLease.model.sessionName;
        let escalated = false;
        if (this.deps.effects.reapCount(row.qitemId) > 0) {
          const route = this.deps.effects.escalationOwner(inLease.model.sessionName, inLease.spec.escalationOwner);
          if (route.owner) [to, escalated] = [route.owner, true];
          else this.record(jobId, true, "seat_pool_escalation_failed", { seat: sessionName, qitemId: row.qitemId, code: "no_escalation_owner", error: route.reason });
        }
        // A blocked row keeps what wakes it (moveRow); `park` is noted when the move changed that.
        const moved = this.deps.effects.moveRow({ qitemId: row.qitemId, from: sessionName, to, reason, state: row.state === "blocked" ? "blocked" : "pending" });
        const park = moved.ok && (moved.park === "rearmed" || moved.park === "unparked") ? { park: moved.park } : {};
        if (moved.ok) rows.push({ qitemId: row.qitemId, to, ...(escalated ? { escalated: true as const } : {}), ...park });
        else if (!ROW_MOVED_ON.has(moved.code)) return failed("move", { qitemId: row.qitemId, code: moved.code, error: moved.error });
      }
      this.setIntent(slotId, "remove");
      const removed = await this.deps.effects.removeSlot({ rigId: inLease.model.rigId, nodeId, expected });
      if (!removed.ok && removed.code !== "node_not_found") return failed("remove", { code: removed.code, error: removed.error, rows });
      return { stop: false, reason: "seat_pool_reaped", notes: { rows }, removed: true };
    });
    if (outcome === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_reap_failed", { slot: slot.logicalId });
    // The guard refused the lease: nothing changed, and the next plan reaps it again; the rest of this plan goes on.
    if (isGuardRefused(outcome)) {
      this.record(jobId, true, "seat_pool_reap_failed", { slot: slot.logicalId, step: "lease", code: outcome.guardRefused, error: outcome.error });
      return true;
    }
    if (outcome.refused) {
      const inRun = this.fresh(jobId, run);
      if (!inRun) return false;
      const launched = await this.relaunch(jobId, run, inRun, sessionName, slot.logicalId, { why: "release_refused", ...outcome.refused });
      if (launched === "failed") return this.reap(jobId, run, slotId, true);
      return launched !== "timed_out";
    }
    if (outcome.reason) this.record(jobId, outcome.failed === true, outcome.reason, { slot: slot.logicalId, ...outcome.notes });
    return outcome.removed ? this.forget(jobId, run, slotId) : !outcome.stop;
  }

  /**
   * T-012673: hands the rows of a seat parked on a long wait (return_long_gates) to the fixed seat, each parked there
   * on the same gate. Synchronous from the read to the last write, with no await between them: nothing of the daemon
   * (a CLI write comes through its HTTP, in this process) runs between the recheck and the move. The recheck is the
   * planner's own predicate (seatPoolLongGateRows) on the state read now: a seat that took work, got a row, was woken
   * or parked a row elsewhere since the plan keeps its rows (`seat_pool_long_gate_skipped`, code `seat_changed` or
   * `rows_changed`), as does the pool set to drain. All the rows go in one transaction, which checks again that the
   * seat holds exactly them and that each is still blocked on its gate, addressed to the seat and free to go: a refusal
   * of any row moves none. False stops the run.
   */
  private returnLongGate(
    jobId: string, run: Run, intent: Extract<SeatPoolIntent, { kind: "return_long_gate" }>, busy: BusyRead,
  ): boolean {
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    const rule = ctx.spec.returnLongGates;
    const found = ctx.state.slots.find((s) => s.slotId === intent.slotId);
    // The busy read just made (busyNow): a seat running a busy program keeps its rows (`busy`, with what it runs).
    const slot = found ? withBusy(found, busy) : undefined;
    const nowMs = this.now().getTime();
    const usable = rule && slot && !ctx.state.returnLongGatesRefused;
    const parks = usable ? seatPoolLongGateRows(ctx.spec, slot, nowMs) : null;
    const base = { slot: slot?.sessionName ?? null, to: intent.to };
    if (usable && !parks && slot.busyProcess && seatPoolLongGateRows(ctx.spec, { ...slot, busyProcess: null }, nowMs)) {
      this.record(jobId, false, "seat_pool_long_gate_skipped", { ...base, qitemIds: intent.qitemIds, code: "busy", busyProcess: slot.busyProcess });
      return true;
    }
    if (!rule || !slot || !parks || rule.to !== intent.to) {
      this.record(jobId, false, "seat_pool_long_gate_skipped", { ...base, qitemIds: intent.qitemIds, code: "seat_changed" });
      return true;
    }
    const planned = [...intent.qitemIds].sort();
    const now = parks.map((park) => park.qitemId).sort();
    if (planned.length !== now.length || planned.some((id, i) => id !== now[i])) {
      this.record(jobId, false, "seat_pool_long_gate_skipped", { ...base, qitemIds: intent.qitemIds, code: "rows_changed" });
      return true;
    }
    const rows = parks.map((park) => {
      const since = new Date(park.blockedSince!).toISOString();
      return {
        qitemId: park.qitemId, blockedOn: park.blockedOn, gate: seatPoolLongGateOf(rule, park.blockedOn)!, blockedSince: since,
        note: `seat-pool ${jobId}: returned from ${slot.sessionName}, parked on ${park.blockedOn} since ${since}; the successor `
          + `waits on the same gate at ${intent.to}, and the work done so far stays on ${park.qitemId} (its chainOfRecord)`,
      };
    });
    const moved = this.deps.effects.handoffParked({
      rows: rows.map(({ qitemId, blockedOn, note }) => ({ qitemId, blockedOn, note })), from: slot.sessionName, to: intent.to,
      dropTags: ctx.spec.dispatchTag !== null ? [ctx.spec.dispatchTag] : [],
    });
    if (!moved.ok) {
      const notes = { slot: slot.sessionName, to: intent.to, qitemIds: intent.qitemIds, ...(moved.qitemId ? { qitemId: moved.qitemId } : {}), code: moved.code };
      if (moved.code === "destination_refused") this.longGateTargetRefusedOnce(jobId, intent.to, moved.error ?? null);
      else if (LONG_GATE_SKIPPED.has(moved.code)) this.record(jobId, false, "seat_pool_long_gate_skipped", notes);
      else this.record(jobId, true, "seat_pool_long_gate_failed", { ...notes, error: moved.error });
      return true;
    }
    for (const row of rows) {
      const done = moved.moved?.find((m) => m.qitemId === row.qitemId);
      this.record(jobId, false, "seat_pool_long_gate_returned", {
        slot: slot.sessionName, qitemId: row.qitemId, to: intent.to, gate: row.gate, blockedOn: row.blockedOn, blockedSince: row.blockedSince,
        newQitemId: done?.newQitemId ?? null, wakeAfterSeconds: done?.wakeAfterSeconds ?? null, wakeDueAt: done?.wakeDueAt ?? null,
      });
    }
    return true;
  }

  /**
   * T-012673: a `return_long_gates.to` the queue does not take (a wrong address in the spec, a seat gone from its rig)
   * fails the rule for every seat, on every pass. The plan leaves the seats alone then (SeatPoolState.
   * returnLongGatesRefused); this says it once, as `seat_pool_long_gate_failed` (code `destination_refused`), and again
   * only after the queue took it and refused it anew. Read at each run from the job and the queue, without the state.
   */
  private longGateTarget(jobId: string): void {
    const to = this.deps.readJob(jobId)?.spec?.returnLongGates?.to;
    const accepts = this.deps.effects.acceptsDestination;
    if (!to || !accepts || accepts(to)) {
      this.longGateRefusedTo.delete(jobId);
      return;
    }
    this.longGateTargetRefusedOnce(jobId, to, null);
  }

  private longGateTargetRefusedOnce(jobId: string, to: string, error: string | null): void {
    if (this.longGateRefusedTo.get(jobId) === to) return;
    this.longGateRefusedTo.set(jobId, to);
    this.record(jobId, true, "seat_pool_long_gate_failed", {
      to, code: "destination_refused", error: error ?? `return_long_gates.to ${to} is not a destination the queue accepts`,
    });
  }

  /**
   * Moves a waiting row to a seat that may still receive it (seatPoolReceives, asked again now). A seat planned as
   * free that took work since the plan is left to the next plan, as before; a seat planned as parked on its own wait that
   * no longer is (it left its prompt, got another row, its wake fired, it began to drain) is recorded as skipped
   * (`parked_changed`), and so is one the host's load keeps from a second row (`parked_load`). A seat planned as parked
   * that became free takes the row as a free seat. A pool set to drain since the plan moves nothing. A seat whose provider
   * account ran out of usage since the plan (`usageLimited`, read just before this) is a seat that changed, as the plan
   * would read it.
   */
  private dispatch(
    jobId: string, run: Run, intent: Extract<SeatPoolIntent, { kind: "dispatch" }>, usageLimited: ReadonlySet<string>, busy: BusyRead,
  ): boolean {
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    if (ctx.spec.drain) return true;
    const read = ctx.state.slots.find((s) => s.slotId === intent.slotId);
    if (!read) return true;
    const slot = withBusy(read, busy);
    const nowMs = this.now().getTime();
    const limited = usageLimited.has(slot.sessionName);
    const mode = seatPoolReceives(ctx.spec, slot, nowMs, { usageLimited: limited });
    const base = { qitemId: intent.qitemId, from: intent.from, to: slot.sessionName };
    // A row the seat refused (T-008296) never goes to it while it is parked. The plan already leaves such a pair out
    // (its refusedBy comes from closed rows, which a later read cannot add to the planned row itself), so this fires
    // only for an intent that did not come from that plan: a guard of the executor's own, as the other rechecks here.
    const pendingRow = ctx.state.pending.find((row) => row.qitemId === intent.qitemId);
    const refused = pendingRow?.refusedBy?.includes(slot.sessionName) ?? false;
    if (refused && mode === "parked") {
      this.record(jobId, false, "seat_pool_dispatch_skipped", { ...base, code: "refused_row" });
      return true;
    }
    // Past its context limit since the plan (T-012383): it would give the row straight back. Said once, with the reading.
    if (mode === null && seatPoolContextOver(ctx.spec, slot, nowMs)
      && seatPoolReceives(ctx.spec, { ...slot, context: undefined }, nowMs, { usageLimited: limited }) === (intent.mode === "parked" ? "parked" : "free")) {
      this.record(jobId, false, "seat_pool_dispatch_skipped", {
        ...base, code: intent.mode === "parked" ? "parked_context" : "free_context",
        usedPercentage: slot.context!.usedPercentage, sampledAt: slot.context!.sampledAt, limit: seatPoolContextLimit(ctx.spec),
      });
      return true;
    }
    // T-035776 (L1, L4): a pool above its max retains its free seats idle longest (seatPoolRetained, asked again now over
    // the seats as they read now). A row that may not go to such a seat (seatPoolMayTakeRetained) is left to the next
    // plan, which hands it to a seat that is not retained; so is an urgent (or high) one while another seat that is not
    // retained receives now (it goes to a retained seat only when none does: Astra S1 of the cross-review). A critical
    // row always goes. A row still addressed to a seat the pool removed is that seat's continuity (L3) and goes as before.
    let overMax = false;
    if (mode === "free" && pendingRow && pendingRow.destination === ctx.model.sessionName) {
      // As the plan reads them: the host's load holds a parked seat back (seatPoolParkedLoadOver), Sol S2 of round 2.
      const loadPerCpuPercent = this.parkedLoadNow(ctx.spec);
      const modeNow = (s: SeatPoolSlotView) => {
        const view = withBusy(s, busy);
        return seatPoolReceives(ctx.spec, view, nowMs, { usageLimited: usageLimited.has(view.sessionName), loadPerCpuPercent });
      };
      const retained = seatPoolRetained(ctx.spec, ctx.state.slots, nowMs, modeNow);
      if (retained.has(slot.slotId)) {
        const may = seatPoolMayTakeRetained(pendingRow, nowMs);
        // Another receiver as the plan would pick it (Sol S1 of round 2): a seat that refused the row never takes it while
        // parked, and takes it while free only by B1, when no seat is starting (above max the pool has no room to add).
        const starting = ctx.state.slots.some((s) => (s.phase === "adding" || s.phase === "added") && (s.nodeId === null || s.nodeExists));
        const takes = (s: SeatPoolSlotView) => {
          const m = modeNow(s);
          if (m === null) return false;
          return pendingRow.refusedBy?.includes(s.sessionName) !== true || (m === "free" && !starting);
        };
        const otherReceiver = may && forkSeatPoolPriorityRank(pendingRow.priority) !== 0
          ? ctx.state.slots.find((s) => s.slotId !== slot.slotId && !retained.has(s.slotId) && takes(s)) ?? null
          : null;
        if (!may || otherReceiver) {
          this.record(jobId, false, "seat_pool_dispatch_skipped", {
            ...base, code: "retained_over_max", priority: pendingRow.priority ?? null, retained: [...retained],
            ...(otherReceiver ? { receiver: otherReceiver.sessionName } : {}),
          });
          return true;
        }
        overMax = true;
      }
    }
    if (intent.mode !== "parked") {
      if (mode !== "free") {
        // Free as the plan read it, but busy with heavy local work it does not track (T-006251, B1): said once here.
        if (slot.busyProcess && seatPoolReceives(ctx.spec, { ...read, busyProcess: null }, nowMs, { usageLimited: limited }) === "free") {
          this.record(jobId, false, "seat_pool_dispatch_skipped", { ...base, code: "free_busy", busyProcess: slot.busyProcess });
        }
        return true;
      }
    } else if (mode === null && slot.busyProcess
      && seatPoolReceives(ctx.spec, { ...read, busyProcess: null, parkedRefusal: undefined }, nowMs, { usageLimited: limited }) === "parked") {
      // Parked as the plan read it, but busy with heavy local work under its pane (T-006090); said so also when it
      // refused a row besides (the refusal alone is parked_refused).
      this.record(jobId, false, "seat_pool_dispatch_skipped", { ...base, code: "parked_busy", busyProcess: slot.busyProcess });
      return true;
    } else if (mode === null && slot.parkedRefusal
      && seatPoolReceives(ctx.spec, { ...slot, parkedRefusal: undefined }, nowMs, { usageLimited: limited }) === "parked") {
      // Parked as the plan read it, but it gave a row it got as parked straight back since (T-008296).
      this.record(jobId, false, "seat_pool_dispatch_skipped", { ...base, code: "parked_refused" });
      return true;
    } else if (mode === null) {
      this.record(jobId, false, "seat_pool_dispatch_skipped", { ...base, code: "parked_changed" });
      return true;
    } else if (mode === "parked") {
      // The plan read the load too (SeatPoolState.forkHostLoadPerCpuPercent): this catches a load that rose since.
      const loadPerCpuPercent = this.parkedLoadNow(ctx.spec);
      if (seatPoolParkedLoadOver(ctx.spec, loadPerCpuPercent)) {
        this.record(jobId, false, "seat_pool_dispatch_skipped", {
          ...base, code: "parked_load", loadPerCpuPercent: Math.round(loadPerCpuPercent! * 100) / 100,
          limit: ctx.spec.dispatchToParked!.parkedMaxLoadPerCpuPercent,
        });
        return true;
      }
    }
    // With max_open_rows above 1 a seat parked on 2 or more rows carries parkedRows, not parked: the audit names the
    // newest (parkedRows keeps listOpenObligations' order, newest first) and counts them.
    const park = mode === "parked" ? (slot.parked ?? slot.parkedRows?.[0] ?? null) : null;
    // Without dispatch_to_parked the entry is the one from before the key: no mode.
    const notes: Record<string, unknown> = {
      ...base,
      ...(ctx.spec.dispatchToParked ? { mode } : {}),
      ...(park ? { parkedQitemId: park.qitemId } : {}),
      // T-035776 (L4): a row the pool lets onto a seat it retains above max says so.
      ...(overMax ? { overMax: true } : {}),
      // Every park, so a give-back of this row can be told apart from a seat whose waits changed (parkedRefusal).
      ...(mode === "parked" && (slot.parkedRows?.length ?? 0) > 1
        ? { parkedRows: slot.parkedRows!.length, parkedQitemIds: slot.parkedRows!.map((p) => p.qitemId) } : {}),
    };
    const moved = this.deps.effects.moveRow({ ...base, reason: seatPoolMoveReason(jobId, intent.from, slot.sessionName, park ? park.blockedOn : null) });
    if (moved.ok) {
      // T-018178: work for the seat, so it is asked afresh once that work is done (the row may close before any read).
      this.forgetReleaseRefusal(jobId, intent.slotId);
      this.record(jobId, false, "seat_pool_dispatched", notes);
    }
    else if (ROW_MOVED_ON.has(moved.code)) this.record(jobId, false, "seat_pool_dispatch_skipped", { ...notes, code: moved.code });
    else this.record(jobId, true, "seat_pool_dispatch_failed", { ...notes, code: moved.code, error: moved.error });
    return true;
  }

  /**
   * Wakes a seat holding a waiting row, by why it isn't taking it: launches it when it stopped, escalates when it needs
   * input. Nothing happens when the seat's cause changed since the plan, or the pool was set to drain. False stops the
   * run.
   */
  private async wake(jobId: string, run: Run, intent: Extract<SeatPoolIntent, { kind: "relaunch" | "escalate" }>): Promise<boolean> {
    const ctx = this.fresh(jobId, run);
    if (!ctx) return false;
    if (ctx.spec.drain) return true;
    const slot = ctx.state.slots.find((s) => s.sessionName === intent.seat && s.phase === "live" && s.nodeExists);
    const seat = intent.seat === ctx.model.sessionName
      ? { logicalId: ctx.model.logicalId, nodeId: ctx.model.nodeId, cause: ctx.state.modelCause }
      : slot ? { logicalId: slot.logicalId, nodeId: slot.nodeId!, cause: slot.cause } : null;
    if (!seat) return true;

    if (intent.kind === "relaunch") {
      if (seat.cause !== "stopped" || seat.nodeId !== intent.nodeId) return true;
      // A relaunch that keeps failing would take the launch budget every tick, and no add would start (the budget is
      // the daemon's, so no other pool's either): it waits out its backoff first, and takes no room while it waits.
      const key = `${jobId}|${seat.nodeId}`;
      const nowMs = this.now().getTime();
      const backoff = this.relaunchBackoff.get(key);
      // Launched at the last try and stopped again by this plan: that try failed too.
      if (backoff?.launched) this.relaunchFailed(key, nowMs);
      const waiting = this.relaunchBackoff.get(key);
      if (waiting && nowMs < waiting.retryAtMs) {
        if (!waiting.held) {
          waiting.held = true;
          this.record(jobId, false, "seat_pool_held", {
            reason: "relaunch_backoff", seat: intent.seat, failures: waiting.failures, retryAt: new Date(waiting.retryAtMs).toISOString(),
          });
        }
        return true;
      }
      let launched: Awaited<ReturnType<ForkSeatPoolExecutor["relaunch"]>>;
      try {
        launched = await this.relaunch(jobId, run, ctx, intent.seat, seat.logicalId);
      } catch (error) {
        // A relaunch that throws (the delivery guard's lifecycle, a database read) failed like one that answered so: it
        // waits out its backoff, and the rest of the plan (an add) still runs.
        this.record(jobId, true, "seat_pool_relaunch_failed", { seat: intent.seat, code: "relaunch_threw", error: error instanceof Error ? error.message : String(error) });
        this.relaunchFailed(key, this.now().getTime());
        return true;
      }
      // A relaunch past the effect timeout failed as well (a cancel only stops waiting: it counts nothing).
      if (launched === "failed" || (launched === "timed_out" && !run.controller.signal.aborted)) this.relaunchFailed(key, this.now().getTime());
      else if (launched === "launched") {
        const entry = this.relaunchBackoff.get(key);
        if (entry) Object.assign(entry, { launched: true, held: false });
        else this.relaunchBackoff.set(key, { failures: 0, retryAtMs: 0, held: false, launched: true });
      }
      return launched !== "timed_out";
    }

    if (seat.cause !== "needs_input") return true;
    const escalated = await this.within(run, () => this.deps.effects.escalate({
      jobId, seat: intent.seat, model: ctx.model.sessionName, qitemIds: intent.qitemIds, owner: ctx.spec.escalationOwner,
    }));
    if (escalated === TIMED_OUT) return this.gaveUp(jobId, run, "seat_pool_escalation_failed", { seat: intent.seat });
    if (!escalated.ok) this.record(jobId, true, "seat_pool_escalation_failed", { seat: intent.seat, code: escalated.code, error: escalated.error });
    // An escalation about the seat is already open: it is the one; only rows it didn't name yet are recorded.
    else if (!escalated.existing) {
      this.record(jobId, false, "seat_pool_escalated", { seat: intent.seat, to: escalated.destination, qitemId: escalated.qitemId, rows: intent.qitemIds });
    } else if (escalated.added?.length) {
      this.record(jobId, false, "seat_pool_escalated", { seat: intent.seat, to: escalated.destination, qitemId: escalated.qitemId, rows: escalated.added, existing: true });
    }
    return true;
  }

  /**
   * T-018090: one more refusal of the release command in a row for the seat's current occupant (its latest session, the
   * one the stop's precondition reads): the plan leaves it out of the drain order for 300 s, doubled per refusal, at
   * most 30 min, or, when it is a full seat (`contextDrain`), for a minute doubled per refusal, at most 15 min
   * (T-020474). Another occupant, or a refusal for the other cause (full seat or not), starts the count over.
   */
  private releaseRefused(
    jobId: string, spec: SeatPoolSpec, slot: ForkSeatPoolSlot, sessionName: string, reason: SeatPoolReleaseReason, contextDrain: boolean,
    result: ForkSeatPoolCommandResult, rowsAsked: string[],
  ): void {
    if (!slot.nodeId) return;
    const key = `${jobId}|${slot.slotId}`;
    const sessionId = this.deps.effects.stopPrecondition(slot.nodeId).sessionId ?? null;
    const before = this.releaseRefusalBackoff.get(key);
    const streak = (before && before.sessionId === sessionId && before.contextDrain === contextDrain ? before.streak : 0) + 1;
    const holdMs = contextDrain
      ? Math.min(FORK_SEAT_POOL_RELEASE_REFUSAL_CONTEXT_MAX_MS, FORK_SEAT_POOL_RELEASE_REFUSAL_CONTEXT_MS * 2 ** Math.min(streak - 1, 16))
      : Math.min(SEAT_POOL_RELEASE_REFUSAL_MAX_SECONDS, seatPoolReleaseRefusalBaseSeconds(spec) * 2 ** Math.min(streak - 1, 16)) * 1000;
    const untilMs = this.now().getTime() + holdMs;
    // The rows the seat held as the command was asked (the forced pass and the reap ask a seat with rows): not new work.
    // A row that arrived while the command ran is.
    this.releaseRefusalBackoff.set(key, { sessionId, streak, untilMs, reason, sessionName, rows: rowsAsked, contextDrain });
    this.deps.releaseRefusedLog?.(jobId, {
      slot: slot.logicalId, sessionName, sessionId, reason, contextDrain, exitCode: result.exitCode, error: errorLine(result),
      streak, nextEligibleAt: new Date(untilMs).toISOString(),
    });
  }

  /**
   * T-018090: until when the seat's refused release holds it out of the drain order, or null. A new open row on the seat
   * (work for it: one it did not hold when it refused, T-018178), another occupant (a relaunch, or a launch by hand
   * outside the pool) and its retirement forget it. A hold that is over is still returned (the plan reads it as past),
   * so the next refusal of the same occupant doubles.
   */
  releaseRefusedUntilMs(jobId: string, slot: { slotId: number; nodeId: string | null; openRows: number }): number | null {
    const key = `${jobId}|${slot.slotId}`;
    const entry = this.releaseRefusalBackoff.get(key);
    if (!entry) return null;
    const record = this.deps.slots.get(slot.slotId);
    const sessionId = slot.nodeId ? this.deps.effects.stopPrecondition(slot.nodeId).sessionId ?? null : null;
    const newWork = slot.openRows > 0
      && this.deps.effects.openRows(entry.sessionName).some((row) => !entry.rows.includes(row.qitemId));
    if (newWork || !record || record.retiredAt || !slot.nodeId || sessionId !== entry.sessionId) {
      this.releaseRefusalBackoff.delete(key);
      return null;
    }
    return entry.untilMs;
  }

  /** T-018178: the end of the hold a refusal of the reap set for the seat's current occupant, while it lasts; else null. */
  private reapHeldUntilMs(jobId: string, slot: ForkSeatPoolSlot): number | null {
    const entry = this.releaseRefusalBackoff.get(`${jobId}|${slot.slotId}`);
    if (!entry || entry.reason !== "reap" || !slot.nodeId || entry.untilMs <= this.now().getTime()) return null;
    return this.deps.effects.stopPrecondition(slot.nodeId).sessionId === entry.sessionId ? entry.untilMs : null;
  }

  /** T-018178: a release command that agreed, or a row the pool moved to the seat: its refusals are over. */
  private forgetReleaseRefusal(jobId: string, slotId: number): void {
    this.releaseRefusalBackoff.delete(`${jobId}|${slotId}`);
  }

  /** T-018090: drops the refusals of the job's seats that are retired or gone, which no plan reads again. */
  private pruneReleaseRefusals(jobId: string): void {
    const prefix = `${jobId}|`;
    for (const key of this.releaseRefusalBackoff.keys()) {
      if (!key.startsWith(prefix)) continue;
      const record = this.deps.slots.get(Number(key.slice(prefix.length)));
      if (!record || record.retiredAt) this.releaseRefusalBackoff.delete(key);
    }
  }

  /** One more relaunch failure in a row for the seat: its next try waits 60 s, doubled per failure, at most 30 min. */
  private relaunchFailed(key: string, nowMs: number): void {
    const failures = (this.relaunchBackoff.get(key)?.failures ?? 0) + 1;
    const delay = Math.min(FORK_SEAT_POOL_RELAUNCH_BACKOFF_MAX_MS, FORK_SEAT_POOL_RELAUNCH_BACKOFF_FIRST_MS * 2 ** Math.min(failures - 1, 30));
    this.relaunchBackoff.set(key, { failures, retryAtMs: nowMs + delay, held: false, launched: false });
  }

  /** Forgets the backoff of every seat of the pool this plan doesn't ask to relaunch: it runs again, or holds no row. */
  private forgetRelaunchBackoff(jobId: string, intents: SeatPoolIntent[]): void {
    const asked = new Set(intents.flatMap((intent) => (intent.kind === "relaunch" ? [`${jobId}|${intent.nodeId}`] : [])));
    for (const key of this.relaunchBackoff.keys()) if (key.startsWith(`${jobId}|`) && !asked.has(key)) this.relaunchBackoff.delete(key);
  }

  /**
   * Launches a stopped seat again, as `rig launch` does, within the launch budget and only while no seat of the pool is
   * out of usage. `held` started nothing; the next plan tries again. The reap's relaunch (a refused release) calls this
   * directly, without the backoff: the reap goes on only once that launch fails.
   */
  private async relaunch(jobId: string, run: Run, ctx: Context, seat: string, logicalId: string, notes: Record<string, unknown> = {}):
    Promise<"launched" | "failed" | "held" | "timed_out"> {
    if (await this.outOfUsage(ctx)) {
      this.record(jobId, false, "seat_pool_held", { reason: "usage_limit", seat, ...notes });
      return "held";
    }
    const launched = await this.withLaunchRoom(jobId, run, { seat, ...notes },
      () => this.within(run, () => this.deps.effects.relaunchSeat({ rigId: ctx.model.rigId, logicalId })));
    if (launched === NO_ROOM) return "held";
    if (launched === TIMED_OUT) {
      this.gaveUp(jobId, run, "seat_pool_relaunch_failed", { seat, ...notes });
      return "timed_out";
    }
    if (!launched.ok) {
      this.record(jobId, true, "seat_pool_relaunch_failed", { seat, code: launched.code, error: launched.error, ...notes });
      return "failed";
    }
    // T-007545 (cross review S2, B1): the seat runs again from now, so its next stop starts afresh even when it comes
    // before a sweep, and it counts as a seat the pool had only once it ran for a sweep period from now
    this.deps.slots.markLiveFor(jobId, logicalId, this.at());
    // T-018090: a new occupant, whose release is asked afresh.
    for (const open of this.deps.slots.listOpen(jobId)) if (open.logicalId === logicalId) this.releaseRefusalBackoff.delete(`${jobId}|${open.slotId}`);
    this.record(jobId, false, "seat_pool_relaunched", { seat, ...notes });
    return "launched";
  }

  /** Asks the demand command for the next plan. A failure keeps the previous answer, which ages until it holds the pool. */
  private async refreshDemand(jobId: string, run: Run): Promise<void> {
    if (run.controller.signal.aborted || !this.deps.readJob(jobId)?.spec?.demandCmd) return;
    const usageLimited = await this.usageLimitedNow(run);
    const busy = await this.busyNow(jobId);
    const ctx = this.fresh(jobId, run);
    if (!ctx?.spec.demandCmd) return;
    // `receives`: how each seat may take a row now, by the same function the planner and the dispatch ask, with the same
    // usage limit and load they read, so the demand command never counts a seat the pool would not give a row to.
    const nowMs = this.now().getTime();
    const loadPerCpuPercent = this.parkedLoadNow(ctx.spec);
    // `held: "busy"` (T-007527): the free seat in usage held only by a busy_processes program the read found, the one
    // the plan counts as occupied for it; absent for every other seat (a null `receives` says no more than "no row now").
    // `held: "context"` (T-012383): a quiet seat in usage past `context_limit_percent`, also occupied in the plan (a
    // seat held both ways says "busy"); not one the plan drains (seatPoolContextDrainable, T-017384), which is on its
    // way out and, counted as held, would hold the demand's target up for ever.
    // T-008466 SH-B: a row a parked seat refused never goes to it while it is parked (refusedBy), so while such a row
    // waits that seat is given to the demand command as receiving nothing: counted as a receiver, the row it refused
    // would wait for it with no seat added, up to max_claim_age_s. A seat that is free takes the row, and stays one.
    const refusing = new Set(ctx.state.pending.flatMap((row) => row.refusedBy ?? []));
    const slots = ctx.state.slots.map((slot) => {
      const read = withBusy(slot, busy);
      const limited = usageLimited.has(slot.sessionName);
      const receives = seatPoolReceives(ctx.spec, read, nowMs, { usageLimited: limited, loadPerCpuPercent });
      return {
        session: forkSeatSessionName(slot.logicalId, ctx.model.rigName), phase: slot.phase,
        receives: receives === "parked" && refusing.has(slot.sessionName) ? null : receives,
        ...(seatPoolHeldByProcess(ctx.spec, read, { usageLimited: limited })
          ? { held: "busy" as const }
          : seatPoolHeldByContext(ctx.spec, read, nowMs, { usageLimited: limited })
            && !seatPoolContextDrainable(ctx.spec, read, nowMs, { usageLimited: limited }) ? { held: "context" as const } : {}),
      };
    });
    const result = await this.deps.effects.runCommand(ctx.spec.demandCmd, this.commandEnv(ctx, { OPENRIG_SEAT_POOL_SLOTS: JSON.stringify(slots) }), run.controller.signal);
    if (run.controller.signal.aborted) return;
    let desired: unknown;
    try { desired = result.exitCode === 0 ? (JSON.parse(result.stdout) as { desired?: unknown }).desired : undefined; } catch { desired = undefined; }
    if (Number.isInteger(desired) && (desired as number) >= 0) {
      this.samples.set(jobId, { desired: desired as number, sampledAt: this.at() });
      return;
    }
    this.record(jobId, true, "seat_pool_demand_failed", {
      exitCode: result.exitCode, error: result.error ?? (result.exitCode === 0 ? "stdout is not {\"desired\": <whole number>}" : null),
    });
  }
}
