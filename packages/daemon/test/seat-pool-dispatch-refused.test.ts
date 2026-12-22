// A seat parked on its own waits (dispatch_to_parked) that hands a dispatched row straight back to the model, without
// taking it, is out of the parked receivers for refused_cooldown_s or until its own open rows change, and the row (and
// its successor) never goes back to it. Without this memory the pool gives the same seat a new row every minute and the
// seat gives each one back (06:55-07:01Z of 14/11: one seat 4 times, another 3 times in 6 minutes).
//
// The harness is seat-pool-c1b's (the production schema, the real queue, slots, reader, planner, policy, executor and
// history; tmux, the seats' activity, the host's load and the demand command faked), with the row facts read up to
// max_open_rows, as startup.ts reads them.

import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import type Database from "better-sqlite3";
import { createDb } from "../src/db/connection.js";
import { migrate } from "../src/db/migrate.js";
import { ALL_MIGRATIONS } from "../src/db/all-migrations.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { PodRepository } from "../src/domain/pod-repository.js";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { WatchdogJobsRepository } from "../src/domain/watchdog-jobs-repository.js";
import { archiveAgedTerminalTransitions } from "../src/domain/queue-retention.js";
import { WatchdogHistoryLog, type WatchdogHistoryEntry } from "../src/domain/watchdog-history-log.js";
import { parseWatchdogSpec, watchdogJobTarget } from "../src/domain/watchdog-policy-engine.js";
import type { HostSample } from "../src/domain/launch-budget.js";
import {
  readForkSeatPoolState,
  ForkSeatPoolExecutor,
  forkSeatPoolQueueEffects,
  ForkSeatPoolSlots,
  forkSeatSessionName,
  type ForkSeatPoolEffects,
} from "../src/domain/fork-seat-pool-executor.js";
import {
  makeSeatPoolPolicy,
  parseSeatPoolSpec,
  planSeatPool,
  seatPoolCanReceive,
  seatPoolRefusedCooldown,
  seatPoolGiveBackTags,
  type ParkFacts,
  type SeatPoolIntent,
  type SeatPoolSlotView,
  type SeatPoolSpec,
  type SeatPoolState,
} from "../src/domain/policies/fork-seat-pool.js";
import type { Policy, PolicyJob } from "../src/domain/policies/types.js";

const RIG = "r";
const MODEL = "dev-impl@r";
const MODEL_LOGICAL = "dev.impl";
const LEAD = "lead@r";
const T0 = Date.parse("2026-11-11T04:00:00.000Z");
const IDLE_SINCE = new Date(T0 - 7_200_000).toISOString();
const iso = (ms: number) => new Date(ms).toISOString();
const QUIET = new Set(["seat_pool_steady", "seat_pool_busy", "not_due"]);
/** idle_grace_s high: no free seat drains during a case; cooldown 0. */
const BASE: Record<string, unknown> = { min: 0, cooldown_s: 0, idle_grace_s: 86400, dispatch_after_s: 60, cwd_template: "/work/{rig}/{slot}" };
const DISPATCHED = "seat_pool_dispatched";
const SKIPPED = "seat_pool_dispatch_skipped";

type Mode = "idle" | "working" | "background" | "needs_input";
interface Seat { logicalId: string; session: string; nodeId: string }
interface PoolSeat extends Seat { slotId: number }

class Harness {
  readonly db: Database.Database;
  readonly rigRepo: RigRepository;
  readonly queue: QueueRepository;
  readonly outbox: OutboxHandler;
  readonly jobs: WatchdogJobsRepository;
  readonly history: WatchdogHistoryLog;
  readonly slots: ForkSeatPoolSlots;
  readonly rigId: string;
  readonly podId: string;
  readonly model: Seat;
  private clockMs = T0;
  get nowMs(): number { return this.clockMs; }
  set nowMs(ms: number) { this.clockMs = ms; vi.setSystemTime(ms); }
  jobId = "";
  calls: string[] = [];
  readonly mode = new Map<string, Mode>();
  host: HostSample = { cpuCount: 4, load1: 0.4, freeMemoryBytes: 1e10 };
  demandDesired = 0;
  /** Every OPENRIG_SEAT_POOL_SLOTS the demand command was given, parsed. */
  demandSlots: Array<Array<{ session: string; phase: string; receives?: string | null }>> = [];
  /** Sessions whose provider account is out of usage, as startup's usageLimitedSessions reads them. */
  limited = new Set<string>();
  /** The executor's usage read fails (the provider is down); counts every read. */
  limitedThrows = false;
  limitedReads = 0;
  executor!: ForkSeatPoolExecutor;
  policy!: Policy;

  constructor() {
    this.nowMs = T0;
    this.db = createDb();
    migrate(this.db, ALL_MIGRATIONS);
    const bus = new EventBus(this.db);
    this.rigRepo = new RigRepository(this.db);
    const rig = this.rigRepo.createRig(RIG);
    this.rigId = rig.id;
    this.podId = new PodRepository(this.db).createPod(rig.id, "dev", "Dev").id;
    this.queue = new QueueRepository(this.db, bus);
    this.outbox = new OutboxHandler(this.db);
    this.queue.attachOutbox(this.outbox);
    this.jobs = new WatchdogJobsRepository(this.db);
    this.history = new WatchdogHistoryLog(this.db);
    this.slots = new ForkSeatPoolSlots(this.db);
    this.model = this.addSeat(MODEL_LOGICAL, "working");
    this.boot();
  }

  // ---- the rig ---------------------------------------------------------------------------------------------------
  addSeat(logicalId: string, mode: Mode): Seat {
    const node = this.rigRepo.addNode(this.rigId, logicalId, { runtime: "claude-code", cwd: "/tmp", podId: this.podId });
    const session = forkSeatSessionName(logicalId, RIG);
    this.db.prepare("INSERT INTO sessions (id, node_id, session_name, status) VALUES (?, ?, ?, 'running')").run(`sess-${logicalId}`, node.id, session);
    this.mode.set(node.id, mode);
    return { logicalId, session, nodeId: node.id };
  }

  /** A seat the pool added (it has an Operation-Id), live. */
  poolSeat(logicalId: string, mode: Mode): PoolSeat {
    const seat = this.addSeat(logicalId, mode);
    const slot = this.slots.insert({ poolJobId: this.jobId, logicalId, nodeId: seat.nodeId, phase: "live", intent: null, opId: `op-${logicalId}`, at: iso(T0 - 7_200_000) });
    return { ...seat, slotId: slot.slotId };
  }

  setMode(seat: Seat, mode: Mode): void { this.mode.set(seat.nodeId, mode); }

  sessionRunning(nodeId: string): boolean {
    const row = this.db.prepare("SELECT status FROM sessions WHERE node_id = ? ORDER BY rowid DESC LIMIT 1").get(nodeId) as { status: string } | undefined;
    return row?.status === "running";
  }

  endSession(seat: Seat): void {
    this.db.prepare("UPDATE sessions SET status = 'exited' WHERE node_id = ?").run(seat.nodeId);
  }

  // ---- the queue -------------------------------------------------------------------------------------------------
  async row(destination: string, tags: string[] = ["tarefa-nova"], source = LEAD): Promise<string> {
    return (await this.queue.create({ sourceSession: source, destinationSession: destination, body: "work", tags, nudge: false } as never)).qitemId;
  }

  /** Row A, sent to the seat, claimed by it `claimAgoS` ago and parked by it `parkAgoS` ago with a timer of its own. */
  async park(seat: Seat, opts: { gate?: string; wakeAfter?: number; claimAgoS?: number; parkAgoS?: number } = {}): Promise<string> {
    const { gate = "external:x", wakeAfter = 2700, claimAgoS = 3600, parkAgoS = 1800 } = opts;
    const back = this.nowMs;
    this.nowMs = back - claimAgoS * 1000;
    const a = await this.row(seat.session);
    this.queue.claim({ qitemId: a, destinationSession: seat.session });
    this.nowMs = back - parkAgoS * 1000;
    this.queue.update({ qitemId: a, actorSession: seat.session, state: "blocked", blockedOn: gate, wakeAfterSeconds: wakeAfter, transitionNote: `parked on ${gate}` } as never);
    this.nowMs = back;
    return a;
  }

  get(qitemId: string): { destinationSession: string; state: string; tags: string[] | null; resolution: string | null; blockedOn: string | null } {
    return this.queue.getById(qitemId)! as never;
  }

  // ---- the job ---------------------------------------------------------------------------------------------------
  register(context: Record<string, unknown>): void {
    this.jobId = this.jobs.register({
      policy: "fork-seat-pool", specYaml: JSON.stringify({ policy: "fork-seat-pool", target: { session: MODEL }, context }), targetSession: MODEL,
      intervalSeconds: 30, registeredBySession: LEAD,
    } as never).jobId;
  }

  readJob(jobId: string): { active: boolean; targetSession: string; spec: SeatPoolSpec | null } | null {
    const job = this.jobs.getById(jobId);
    if (!job) return null;
    const parsed = parseWatchdogSpec(job.specYaml);
    const pool = parseSeatPoolSpec(parsed.context);
    return { active: job.state === "active", targetSession: watchdogJobTarget(job, parsed.target).session, spec: "spec" in pool ? pool.spec : null };
  }

  spec(): SeatPoolSpec { return this.readJob(this.jobId)!.spec!; }

  /** As startup.ts: the plan's read passes the usage-limited sessions; both reads pass the host's load. */
  readState(job: { jobId: string; targetSession: string; spec: SeatPoolSpec }, usageLimited?: ReadonlySet<string>): SeatPoolState {
    return readForkSeatPoolState({
      usageLimited: usageLimited ? (sessionName: string) => usageLimited.has(sessionName) : undefined,
      hostSample: () => this.host,
      db: this.db,
      slots: this.slots,
      openRows: (sessionName) => this.queue.listOpenObligations(sessionName, 500),
      rowFacts: (sessionName, max) => this.queue.listPoolSeatRowFacts(sessionName, max),
      sessionAddresses: (sessionName) => [sessionName],
      heldMessages: (nodeId) => this.outbox.heldCount(nodeId),
      seatStopped: (nodeId) => !this.sessionRunning(nodeId),
      seatState: (nodeId) => {
        if (!this.sessionRunning(nodeId)) return null;
        const mode = this.mode.get(nodeId) ?? "idle";
        return {
          activity: mode === "working" ? "running" : "idle-at-prompt",
          needsInput: { count: mode === "needs_input" ? 1 : 0 },
          backgroundWork: mode === "background" ? { rung: "self-report", observedAt: IDLE_SINCE } : null,
          changedAt: IDLE_SINCE,
        } as never;
      },
      restoring: () => false,
      demand: (jobId) => this.executor.demandSample(jobId),
    }, job);
  }

  state(): SeatPoolState { return this.readState({ jobId: this.jobId, targetSession: MODEL, spec: this.spec() }, this.limited); }

  effects(): ForkSeatPoolEffects {
    const queueEffects = forkSeatPoolQueueEffects({ queueRepo: this.queue, escalationOwner: () => ({ owner: LEAD, reason: "eval" }) });
    const logicalOf = (nodeId: string) =>
      (this.db.prepare("SELECT logical_id FROM nodes WHERE id = ?").get(nodeId) as { logical_id: string } | undefined)?.logical_id ?? null;
    return {
      ...queueEffects,
      addSlot: async ({ memberId }) => { this.calls.push(`add ${memberId}`); return { ok: false, code: "eval_no_add", error: "the eval adds no seat" }; },
      operationNodeId: () => null,
      launchSlot: async () => ({ ok: false, code: "eval_no_launch", error: "the eval launches no seat" }),
      sessionRunning: (nodeId) => this.sessionRunning(nodeId),
      lifecycle: async (_nodeId, fn) => fn(),
      stopPrecondition: (nodeId) => ({ nodeId, sessionId: `sess-${logicalOf(nodeId)}` }) as never,
      stopSlot: async ({ sessionName }) => { this.calls.push(`stop ${sessionName}`); return { ok: false, code: "eval_no_stop", error: "the eval stops no seat" }; },
      removeSlot: async ({ nodeId }) => {
        const logical = logicalOf(nodeId);
        this.calls.push(`remove ${logical ?? nodeId}`);
        if (!logical) return { ok: false, code: "node_not_found", error: "the node is gone" };
        if (this.queue.listOpenObligations(forkSeatSessionName(logical, RIG), 10).length > 0) return { ok: false, code: "active_qitems", error: `${logical} still has open rows` };
        this.db.prepare("DELETE FROM sessions WHERE node_id = ?").run(nodeId);
        this.rigRepo.deleteNode(nodeId);
        return { ok: true };
      },
      runCommand: async (command, env) => {
        this.calls.push(`run ${command.argv.join(" ")}`);
        if (env["OPENRIG_SEAT_POOL_SLOTS"] !== undefined) this.demandSlots.push(JSON.parse(env["OPENRIG_SEAT_POOL_SLOTS"]));
        return { exitCode: 0, stdout: JSON.stringify({ desired: this.demandDesired }) };
      },
      cleanSlot: async ({ sessionName }) => { this.calls.push(`clean ${sessionName}`); return { ok: true }; },
      relaunchSeat: async ({ logicalId }) => { this.calls.push(`relaunch ${logicalId}`); return { ok: false, code: "eval_no_relaunch", error: "the eval relaunches no seat" }; },
    };
  }

  boot(): void {
    const executor = new ForkSeatPoolExecutor({
      slots: this.slots,
      readJob: (jobId) => this.readJob(jobId),
      readState: (job) => this.readState(job),
      effects: this.effects(),
      hostSample: () => this.host,
      usageLimited: async () => {
        this.limitedReads += 1;
        if (this.limitedThrows) throw new Error("provider read failed");
        return this.limited;
      },
      record: (jobId, entry) => {
        this.history.record({ jobId, evaluatedAt: iso(this.nowMs), outcome: entry.failed ? "failed" : "skipped", skipReason: entry.reason, evaluationNotes: entry.notes });
      },
      now: () => new Date(this.nowMs),
      effectTimeoutMs: 15_000,
    });
    this.executor = executor;
    this.policy = makeSeatPoolPolicy({
      readState: async (job) => this.readState(job, this.limited),
      submit: (jobId, intents) => executor.submit(jobId, intents),
      now: () => this.nowMs,
    });
  }

  /** One scheduler pass for the job, as the watchdog engine runs it: evaluate, record a loud skip, wait for the run. */
  async tick(): Promise<void> {
    const job = this.jobs.getByIdOrThrow(this.jobId);
    const parsed = parseWatchdogSpec(job.specYaml);
    const policyJob = {
      jobId: job.jobId, policy: job.policy, target: watchdogJobTarget(job, parsed.target), message: parsed.message ?? undefined,
      intervalSeconds: job.intervalSeconds, activeWakeIntervalSeconds: job.activeWakeIntervalSeconds, scanIntervalSeconds: job.scanIntervalSeconds,
      context: parsed.context, lastEvaluationAt: job.lastEvaluationAt, lastFireAt: job.lastFireAt, registeredBySession: job.registeredBySession,
      registeredAt: job.registeredAt, watchedFilePath: null, thresholdBytes: null, thresholdTokens: null, thresholdPercent: null,
    } as unknown as PolicyJob;
    const outcome = await this.policy.evaluate(policyJob);
    if (outcome.action === "skip" && !QUIET.has(outcome.reason)) {
      this.history.record({ jobId: job.jobId, evaluatedAt: iso(this.nowMs), outcome: "skipped", skipReason: outcome.reason, evaluationNotes: outcome.notes ?? null });
    }
    await this.executor.settled(job.jobId);
  }

  async tickAt(offsetSeconds: number): Promise<void> {
    this.nowMs = T0 + offsetSeconds * 1000;
    await this.tick();
  }

  async submit(intents: SeatPoolIntent[]): Promise<void> {
    expect(this.executor.submit(this.jobId, intents)).toBe(true);
    await this.executor.settled(this.jobId);
  }

  events(reason: string): WatchdogHistoryEntry[] {
    return this.history.listForJob(this.jobId, 100_000).filter((e) => e.skipReason === reason).reverse();
  }

  notes(reason: string): Array<Record<string, unknown>> {
    return this.events(reason).map((e) => e.evaluationNotes as Record<string, unknown>);
  }
}

/** Two parks of the seat's own, each with a live one-hour timer armed a minute ago: they stay its waits for the case. */
async function twoParks(h: Harness, seat: Seat): Promise<[string, string]> {
  const a = await h.park(seat, { gate: "external:x1", wakeAfter: 3600, claimAgoS: 120, parkAgoS: 60 });
  const b = await h.park(seat, { gate: "external:x2", wakeAfter: 3600, claimAgoS: 120, parkAgoS: 60 });
  return [a, b];
}

/** The seat hands its pending row (the one the pool just moved to it) back to the model, without taking it. */
async function giveBack(h: Harness, seat: Seat): Promise<string> {
  const row = h.queue.listOpenObligations(seat.session, 10).find((r) => r.state === "pending");
  expect(row, `${seat.session} holds a pending row to give back`).toBeDefined();
  return (await h.queue.handoff({ qitemId: row!.qitemId, fromSession: seat.session, toSession: MODEL, nudge: false })).created.qitemId;
}

const to = (h: Harness, seat: Seat) => h.notes(DISPATCHED).filter((n) => n["to"] === seat.session);

describe("seat pool: a parked seat that gives a dispatched row back untaken is not given rows again", () => {
  let h: Harness;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"] });
    h = new Harness();
  });
  afterEach(async () => {
    await h.executor.stop();
    h.db.close();
    vi.useRealTimers();
  });

  it("a seat with 2 parks that gives the row back 3 times in a row receives it once: the successor stays with the model", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    const parks = await twoParks(h, p);
    await h.row(MODEL);
    let at = 0;
    for (let round = 0; round < 3; round++) {
      at += 61;
      await h.tickAt(at);
      if (h.queue.listOpenObligations(p.session, 10).some((r) => r.state === "pending")) await giveBack(h, p);
    }
    at += 61;
    await h.tickAt(at);
    expect(to(h, p)).toHaveLength(1);
    expect((to(h, p)[0]!["parkedQitemIds"] as string[]).sort()).toEqual([...parks].sort());
    const open = h.queue.listOpenObligations(MODEL, 10);
    expect(open).toHaveLength(1);
    expect(open[0]!.state).toBe("pending");
    expect(h.queue.listOpenObligations(p.session, 10).map((r) => r.state)).toEqual(["blocked", "blocked"]);
  });

  it("with a 2nd parked seat, the row the 1st gave back goes to the 2nd, never back to the 1st", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2 } });
    const p1 = h.poolSeat("dev.impl-s1", "idle");
    const p2 = h.poolSeat("dev.impl-s2", "idle");
    await twoParks(h, p1);
    await twoParks(h, p2);
    await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, p1)).toHaveLength(1);
    const successor = await giveBack(h, p1);
    await h.tickAt(122);
    expect(to(h, p2).map((n) => n["qitemId"])).toEqual([successor]);
    expect(to(h, p1)).toHaveLength(1);
  });

  it("once refused_cooldown_s passes the seat receives a new row again, but never the row it gave back", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    await h.tickAt(122);
    expect(to(h, p)).toHaveLength(1);
    h.nowMs = T0 + 400_000;
    const fresh = await h.row(MODEL);
    await h.tickAt(500);
    expect(to(h, p).map((n) => n["qitemId"]).slice(1)).toEqual([fresh]);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("when the seat's own open rows change (a park closes) it receives a new row before the cooldown ends", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    const [a] = await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    await h.tickAt(122);
    expect(to(h, p)).toHaveLength(1);
    h.queue.update({ qitemId: a, actorSession: p.session, state: "done", closureReason: "no-follow-on", transitionNote: "done" } as never);
    h.nowMs = T0 + 130_000;
    const fresh = await h.row(MODEL);
    await h.tickAt(200);
    expect(to(h, p).map((n) => n["qitemId"]).slice(1)).toEqual([fresh]);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("a row the seat took (in progress) and then handed back is no refusal: the seat receives again", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    h.queue.claim({ qitemId: b, destinationSession: p.session });
    const successor = (await h.queue.handoff({ qitemId: b, fromSession: p.session, toSession: MODEL, nudge: false })).created.qitemId;
    await h.tickAt(122);
    await h.tickAt(183);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b, successor]);
  });

  it("a row that reached the seat by another fallback (not the pool's parked move) and went back is no refusal", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    h.queue.routeToFallback(b, p.session, "explicit fallback while removing node x");
    const successor = await giveBack(h, p);
    await h.tickAt(61);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([successor]);
  });

  it("the row given back never returns to the seat while it is parked, a day later (past the job's history) nor once its transitions are archived", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    const [a, b] = await twoParks(h, p);
    const first = await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    const repark = async (parks: string[]) => {
      for (const park of parks) {
        h.queue.update({ qitemId: park, actorSession: p.session, state: "done", closureReason: "no-follow-on", transitionNote: "done" } as never);
      }
      return twoParks(h, p);
    };
    // A day and an hour on: the seat is parked again, on other waits; the dispatch has left the history's window.
    h.nowMs = T0 + 90_000_000;
    const again = await repark([a, b]);
    await h.tickAt(90_000);
    expect(to(h, p).map((n) => n["qitemId"])).not.toContain(successor);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
    // 31 days on, the retention sweep archives the row given back (closed, handed off): still never to the parked seat.
    const later = 31 * 86_400;
    h.nowMs = T0 + later * 1000;
    const archived = archiveAgedTerminalTransitions(h.db, { nowIso: iso(h.nowMs), transitionsRetentionDays: 30 });
    expect(archived.archivedQitems).toBeGreaterThan(0);
    expect(h.db.prepare("SELECT COUNT(*) AS n FROM queue_transitions_archive WHERE qitem_id = ?").get(first) as { n: number }).not.toEqual({ n: 0 });
    await repark(again);
    await h.tickAt(later + 1);
    expect(to(h, p).map((n) => n["qitemId"])).not.toContain(successor);
    const fresh = await h.row(MODEL);
    await h.tickAt(later + 62);
    expect(to(h, p).map((n) => n["qitemId"]).slice(1)).toEqual([fresh]);
  });

  it("a seat that refused a row and then goes free (no open row) takes that row in the next evaluation: it never waits with no seat able to take it", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    const parks = await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    for (const park of parks) {
      h.queue.update({ qitemId: park, actorSession: p.session, state: "done", closureReason: "no-follow-on", transitionNote: "done" } as never);
    }
    await h.tickAt(122);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([to(h, p)[0]!["qitemId"], successor]);
    expect(to(h, p)[1]).toMatchObject({ mode: "free" });
  });

  it("a row the parked seat hands on untaken to anyone but the model is no refusal of the row, but holds the seat back for the cooldown (T-035969)", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    await h.queue.handoff({ qitemId: b, fromSession: p.session, toSession: LEAD, nudge: false });
    // the seat that gave it away untaken while parked gets no new row within refused_cooldown_s (givenAwayAt)
    const fresh = await h.row(MODEL);
    await h.tickAt(122);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    expect(h.get(fresh)).toMatchObject({ destinationSession: MODEL, state: "pending" });
    // past the cooldown it receives again
    await h.tickAt(400);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b, fresh]);
  });

  it("T-035969, the loop: the parked seat hands its rows to the lead who opened them, the lead sends them back to the model; the pool does not resend to that seat within the cooldown", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    // the seat gives it back to the lead (who opened it), untaken; the lead hands it back to the model
    const toLead = (await h.queue.handoff({ qitemId: b, fromSession: p.session, toSession: LEAD, nudge: false })).created.qitemId;
    const again = (await h.queue.handoff({ qitemId: toLead, fromSession: LEAD, toSession: MODEL, nudge: false })).created.qitemId;
    // the row is not refused by the seat (no refusedBy): handing it to the lead is routing, as before
    expect(h.state().pending.find((r) => r.qitemId === again)?.refusedBy ?? []).toEqual([]);
    for (const t of [122, 183, 244]) await h.tickAt(t);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    expect(h.get(again)).toMatchObject({ destinationSession: MODEL, state: "pending" });
    // once the cooldown passes the row may go to the seat again (it never refused it)
    await h.tickAt(400);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b, again]);
  });

  it("T-035969 control: a parked seat that took the row (in progress) and then handed it to the lead is not held back", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    h.queue.claim({ qitemId: b, destinationSession: p.session });
    await h.queue.handoff({ qitemId: b, fromSession: p.session, toSession: LEAD, nudge: false });
    const fresh = await h.row(MODEL);
    await h.tickAt(122);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b, fresh]);
  });

  it("T-035969: a parked seat that hands the row on untaken to another seat is held back too (to any destination)", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    const other = h.poolSeat("dev.impl-s2", "working");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    await h.queue.handoff({ qitemId: b, fromSession: p.session, toSession: other.session, nudge: false });
    const fresh = await h.row(MODEL);
    await h.tickAt(122);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    expect(h.get(fresh).destinationSession).toBe(MODEL);
  });

  it("a seat that sends the row back to the model by a reroute (not a handoff) refused it too", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const b = await h.row(MODEL);
    await h.tickAt(61);
    h.queue.routeToFallback(b, MODEL, "devolvida pelo slot", { expectDestination: p.session });
    await h.tickAt(122);
    await h.tickAt(183);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([b]);
    expect(h.get(b)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("the exclusion follows the whole lineage: a row refused by s1, then its successor by s2, never goes to s1 nor s2 while they are parked", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p1 = h.poolSeat("dev.impl-s1", "idle");
    const p2 = h.poolSeat("dev.impl-s2", "idle");
    await twoParks(h, p1);
    await twoParks(h, p2);
    await h.row(MODEL);
    await h.tickAt(61);
    const second = await giveBack(h, p1);
    await h.tickAt(122);
    expect(to(h, p2).map((n) => n["qitemId"])).toEqual([second]);
    const third = await giveBack(h, p2);
    // Past the cooldown of both, still parked on the same waits: a fresh row goes, the twice-refused one does not.
    h.nowMs = T0 + 600_000;
    const fresh = await h.row(MODEL);
    await h.tickAt(700);
    const given = h.notes(DISPATCHED).map((n) => n["qitemId"]);
    expect(given).toContain(fresh);
    expect(given).not.toContain(third);
    expect(h.get(third)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("the executor's own guard: an intent that moves a refused row to the parked seat that refused it moves nothing (refused_row)", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    h.nowMs = T0 + 600_000; // past the cooldown: the seat receives as parked again, just not this row
    await h.submit([{ kind: "dispatch", qitemId: successor, from: MODEL, slotId: p.slotId, mode: "parked" }]);
    expect(h.notes(SKIPPED)).toEqual([{ qitemId: successor, from: MODEL, to: p.session, code: "refused_row" }]);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("refused_cooldown_s: 0 turns the memory off: the seat is given the row each time, as before the field", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 0 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.row(MODEL);
    let at = 0;
    for (let round = 0; round < 3; round++) {
      at += 61;
      await h.tickAt(at);
      if (h.queue.listOpenObligations(p.session, 10).some((r) => r.state === "pending")) await giveBack(h, p);
    }
    expect(to(h, p)).toHaveLength(3);
  });

  it("the executor's recheck: a plan made before the seat gave a row back moves nothing to it after (parked_refused)", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    h.nowMs = T0 + 70_000;
    const other = await h.row(MODEL);
    h.nowMs = T0 + 140_000;
    const intent = planSeatPool(h.spec(), h.state(), h.nowMs, 600_000).intents.find((i) => i.kind === "dispatch");
    expect(intent).toBeUndefined(); // the seat holds the dispatched row, pending: it is not parked now
    await giveBack(h, p);
    const planned: SeatPoolIntent = { kind: "dispatch", qitemId: other, from: MODEL, slotId: p.slotId, mode: "parked" };
    await h.submit([planned]);
    expect(h.notes(SKIPPED)).toEqual([{ qitemId: other, from: MODEL, to: p.session, code: "parked_refused" }]);
    expect(h.get(other)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });
});

/** The seat sends its pending row (the one the pool just moved to it) back to the model by a reroute of the queue's
 *  fallback, which keeps the row's id. */
function rerouteBack(h: Harness, seat: Seat, reason = "devolvida pelo slot"): string {
  const row = h.queue.listOpenObligations(seat.session, 10).find((r) => r.state === "pending");
  expect(row, `${seat.session} holds a pending row to send back`).toBeDefined();
  h.queue.routeToFallback(row!.qitemId, MODEL, reason, { expectDestination: seat.session });
  return row!.qitemId;
}

describe("seat pool: every move of a row counts, and the demand command (T-008466)", () => {
  let h: Harness;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"] });
    h = new Harness();
  });
  afterEach(async () => {
    await h.executor.stop();
    h.db.close();
    vi.useRealTimers();
  });

  it("SH-A: two parked seats that each send the same row back by a reroute keep it from both, also past the cooldown", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p1 = h.poolSeat("dev.impl-s1", "idle");
    const p2 = h.poolSeat("dev.impl-s2", "idle");
    await twoParks(h, p1);
    await twoParks(h, p2);
    const r = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, p1).map((n) => n["qitemId"])).toEqual([r]);
    rerouteBack(h, p1);
    await h.tickAt(122);
    expect(to(h, p2).map((n) => n["qitemId"])).toEqual([r]);
    rerouteBack(h, p2);
    for (const at of [183, 244, 305]) await h.tickAt(at);
    expect(to(h, p1)).toHaveLength(1);
    expect(to(h, p2)).toHaveLength(1);
    expect(h.state().pending.find((row) => row.qitemId === r)?.refusedBy?.sort()).toEqual([p1.session, p2.session].sort());
    // Past both cooldowns, still parked on the same waits: a fresh row goes, the row both sent back does not.
    h.nowMs = T0 + 700_000;
    const fresh = await h.row(MODEL);
    await h.tickAt(800);
    const given = h.notes(DISPATCHED).map((n) => n["qitemId"]);
    expect(given.filter((id) => id === r)).toHaveLength(2);
    expect(given).toContain(fresh);
    expect(h.get(r)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("a free seat that gives a row back is given it again only with no other seat and no room to add one (max 1, the only seat)", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const s = h.poolSeat("dev.impl-s1", "idle");
    await h.row(MODEL);
    for (let at = 61; at <= 61 * 3; at += 61) {
      await h.tickAt(at);
      if (h.queue.listOpenObligations(s.session, 10).some((r) => r.state === "pending")) await giveBack(h, s);
    }
    expect(to(h, s)).toHaveLength(3);
    expect(to(h, s).every((n) => n["mode"] === "free")).toBe(true);
    expect(h.state().slots[0]!.parkedRefusal).toBeUndefined();
  });

  it("SH-B: while a row a parked seat refused waits, the demand command is given that seat as receiving nothing; before, as parked", async () => {
    h.register({ ...BASE, max: 1, demand_cmd: { argv: ["demand"] }, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.tickAt(1);
    expect(h.demandSlots.at(-1)!.find((x) => x.session === p.session)?.receives).toBe("parked");
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, p);
    // Past the cooldown, parked on the same waits: the planner would give it a fresh row, never the one it refused.
    h.nowMs = T0 + 600_000;
    await h.tickAt(600);
    expect(seatPoolCanReceive(h.spec(), h.state().slots[0]!, h.nowMs)).toBe("parked");
    expect(h.demandSlots.at(-1)!.find((x) => x.session === p.session)?.receives).toBeNull();
    // The row it refused leaves the queue (another seat took it elsewhere): the seat counts as parked again.
    h.queue.update({ qitemId: successor, actorSession: MODEL, state: "done", closureReason: "no-follow-on", transitionNote: "done" } as never);
    await h.tickAt(660);
    expect(h.demandSlots.at(-1)!.find((x) => x.session === p.session)?.receives).toBe("parked");
  });

  it("SH-C (D3): a reroute of the seat's row to the model by the pool's own drain or reap is no refusal", async () => {
    for (const reason of ["drain: slot dev.impl-s1 draining", "reap: slot dev.impl-s1 reaped"]) {
      const local = new Harness();
      try {
        local.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
        const p = local.poolSeat("dev.impl-s1", "idle");
        await twoParks(local, p);
        const r = await local.row(MODEL);
        await local.tickAt(61);
        rerouteBack(local, p, reason);
        await local.tickAt(122);
        expect(to(local, p).map((n) => n["qitemId"]), reason).toEqual([r, r]);
      } finally {
        await local.executor.stop();
        local.db.close();
      }
    }
  });

  it("SH-C (D4): a reroute of the seat's row to anyone but the model is routing, no refusal: the seat keeps receiving", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const r = await h.row(MODEL);
    await h.tickAt(61);
    h.queue.routeToFallback(r, LEAD, "ao lead", { expectDestination: p.session });
    const fresh = await h.row(MODEL);
    await h.tickAt(122);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([r, fresh]);
  });

  it("SH-C (D6): a row the parked seat sent back by a reroute (its own id) stays kept from it past the cooldown", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: 300 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    const r = await h.row(MODEL);
    await h.tickAt(61);
    rerouteBack(h, p);
    h.nowMs = T0 + 600_000;
    await h.tickAt(600);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([r]);
    const fresh = await h.row(MODEL);
    await h.tickAt(700);
    expect(to(h, p).map((n) => n["qitemId"])).toEqual([r, fresh]);
    expect(h.get(r)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("SH-C (D9): a record of 2 parks from a daemon before parkedQitemIds reads as parks not known: the refusal holds whatever its parks", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 2 } });
    const p = h.poolSeat("dev.impl-s1", "idle");
    await twoParks(h, p);
    await h.row(MODEL);
    await h.tickAt(61);
    // Rewrite the dispatch record as an older daemon wrote it: parkedRows 2 and the newest park only.
    const entry = h.db.prepare("SELECT rowid, evaluation_notes FROM watchdog_history WHERE job_id = ? AND skip_reason = ?").get(h.jobId, DISPATCHED) as { rowid: number; evaluation_notes: string };
    const notes = JSON.parse(entry.evaluation_notes) as Record<string, unknown>;
    expect(notes["parkedQitemIds"]).toHaveLength(2);
    delete notes["parkedQitemIds"];
    h.db.prepare("UPDATE watchdog_history SET evaluation_notes = ? WHERE rowid = ?").run(JSON.stringify(notes), entry.rowid);
    await giveBack(h, p);
    expect(h.state().slots[0]!.parkedRefusal).toMatchObject({ openRowIds: null });
  });
});

describe("seat pool: a free seat that gives a row back untaken does not get it again while another seat or room can take it", () => {
  let h: Harness;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"] });
    h = new Harness();
  });
  afterEach(async () => {
    await h.executor.stop();
    h.db.close();
    vi.useRealTimers();
  });

  const adds = () => h.calls.filter((c) => c.startsWith("add "));

  it("the row a free seat gave back goes to the other free seat, never back to the one that gave it", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    const s2 = h.poolSeat("dev.impl-s2", "idle");
    const r = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, s1).map((n) => n["qitemId"])).toEqual([r]);
    const successor = await giveBack(h, s1);
    expect(h.state().pending.find((row) => row.qitemId === successor)?.refusedBy).toEqual([s1.session]);
    await h.tickAt(122);
    expect(to(h, s1)).toHaveLength(1);
    expect(to(h, s2).map((n) => n["qitemId"])).toEqual([successor]);
  });

  it("with the free seat that gave it back the only one and room below max, the row waits for a seat the pool adds", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, s1);
    h.nowMs = T0 + 122_000;
    const plan = planSeatPool(h.spec(), h.state(), h.nowMs, 600_000);
    expect(plan.intents.filter((i) => i.kind === "dispatch")).toEqual([]);
    expect(plan.intents).toContainEqual({ kind: "add", count: 1 });
    await h.tickAt(122);
    expect(to(h, s1)).toHaveLength(1);
    expect(adds()).toHaveLength(1);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("with demand_cmd the pool adds that seat also when the demand counts the seat that gave the row back as free", async () => {
    h.register({ ...BASE, max: 2, demand_cmd: { argv: ["demand"] }, dispatch_to_parked: { max_open_rows: 2 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    h.demandDesired = 1;
    await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, s1)).toHaveLength(1);
    await giveBack(h, s1);
    // The plan reads the demand sampled at the tick before (the first tick after the give-back finds it stale).
    await h.tickAt(122);
    await h.tickAt(124);
    expect(to(h, s1)).toHaveLength(1);
    expect(adds()).toHaveLength(1);
  });

  it("the free seat that gave a row back takes a new row, and the pool still adds the seat for the row it gave back", async () => {
    h.register({ ...BASE, max: 2, demand_cmd: { argv: ["demand"] }, dispatch_to_parked: { max_open_rows: 2 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    h.demandDesired = 1;
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, s1);
    const fresh = await h.row(MODEL);
    await h.tickAt(100);
    await h.tickAt(122);
    expect(to(h, s1).map((n) => n["qitemId"]).slice(1)).toEqual([fresh]);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
    expect(adds()).toHaveLength(1);
  });

  it("at max with no other seat the row goes back to the free seat that gave it, rather than wait with no seat to take it", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    h.poolSeat("dev.impl-s2", "working");
    await h.row(MODEL);
    await h.tickAt(61);
    const successor = await giveBack(h, s1);
    await h.tickAt(122);
    expect(to(h, s1).map((n) => n["qitemId"]).at(-1)).toBe(successor);
    expect(adds()).toEqual([]);
  });
});

describe("seat pool: refused_cooldown_s and the parked refusal (pure)", () => {
  const dtp = (extra: Record<string, unknown>) => parseSeatPoolSpec({ ...BASE, max: 2, dispatch_to_parked: { ...extra } });

  it("refused_cooldown_s: absent reads as 1800 (no property, so {} parses as before the field), takes 0 to 86400 and refuses anything else", () => {
    const off = dtp({}) as { spec: SeatPoolSpec };
    expect(off.spec.dispatchToParked).not.toHaveProperty("refusedCooldownSeconds");
    expect(seatPoolRefusedCooldown(off.spec)).toBe(1800);
    expect(seatPoolRefusedCooldown((parseSeatPoolSpec({ ...BASE, max: 2 }) as { spec: SeatPoolSpec }).spec)).toBe(0);
    expect(dtp({ refused_cooldown_s: 0 })).toMatchObject({ spec: { dispatchToParked: { refusedCooldownSeconds: 0 } } });
    expect(dtp({ refused_cooldown_s: 86_400 })).toMatchObject({ spec: { dispatchToParked: { refusedCooldownSeconds: 86_400 } } });
    for (const bad of [86_401, -1, 1.5, "60", null]) {
      expect(dtp({ refused_cooldown_s: bad })).toMatchObject({ problem: { field: "dispatch_to_parked.refused_cooldown_s" } });
    }
  });

  const NOW = Date.parse("2026-11-14T08:00:00.000Z");
  const park = (qitemId: string): ParkFacts => ({
    qitemId, blockedOn: "external:x", timerIntervalS: 3600, timerArmedLive: true, parkActor: "s@r",
    parkedAt: new Date(NOW - 60_000).toISOString(), takenAt: new Date(NOW - 120_000).toISOString(),
  });
  const view = (refusal?: SeatPoolSlotView["parkedRefusal"]): SeatPoolSlotView => ({
    slotId: 1, logicalId: "dev.impl-s1", sessionName: "s@r", nodeId: "n1", phase: "live", adopted: false, nodeExists: true,
    openRows: 2, heldMessages: 0, idleSince: null, cause: "idle", atPrompt: true, backgroundWork: false,
    parkedRows: [park("a"), park("b")], ...(refusal ? { parkedRefusal: refusal } : {}),
  });
  const spec = (cooldown: number) => (parseSeatPoolSpec({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 2, refused_cooldown_s: cooldown } }) as { spec: SeatPoolSpec }).spec;
  const ago = (s: number) => new Date(NOW - s * 1000).toISOString();

  it("a refusal within the cooldown with the same open rows refuses; past the cooldown, with other rows or with the memory off it does not", () => {
    expect(seatPoolCanReceive(spec(1800), view(), NOW)).toBe("parked");
    expect(seatPoolCanReceive(spec(1800), view({ at: ago(60), openRowIds: ["b", "a"] }), NOW)).toBeNull();
    expect(seatPoolCanReceive(spec(1800), view({ at: ago(60), openRowIds: null }), NOW)).toBeNull();
    expect(seatPoolCanReceive(spec(1800), view({ at: ago(1801), openRowIds: ["a", "b"] }), NOW)).toBe("parked");
    expect(seatPoolCanReceive(spec(1800), view({ at: ago(60), openRowIds: ["a", "c"] }), NOW)).toBe("parked");
    expect(seatPoolCanReceive(spec(0), view({ at: ago(60), openRowIds: ["a", "b"] }), NOW)).toBe("parked");
  });
});

// T-028041 (T-023555 item b): a seat of the Billverso pool always claims a row before it parks it, so a row it gave back
// AFTER the claim, saying its context is the reason (the tag contexto-do-slot on the row it hands to the model), counted
// as no refusal: refusedBy stayed empty and the planner handed the same row straight back to that seat (s636, 28/11:
// qitem-20261128063400-86e7de81, given back at 06:33:30Z, was moved to s636 again at 06:36:35Z). A row handed on with
// the tag only inherited, to anyone but the model (a delivery, a routing: 5 of the 10 rows of the diagnosis), is still no
// refusal; nor is a row handed back to the model after the claim without the tag.
describe("seat pool: a row given back to the model after the claim, tagged contexto-do-slot, is that seat's refusal (T-028041)", () => {
  let h: Harness;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"] });
    h = new Harness();
  });
  afterEach(async () => {
    await h.executor.stop();
    h.db.close();
    vi.useRealTimers();
  });

  const GIVE_BACK = ["tarefa-nova", "contexto-do-slot"];

  /** The seat claims its pending row (the one the pool just moved to it), parks it on its own ceiling, as the slot
   *  does (external:suite-flock-teto-<slot>), and later hands it back to the model with `tags`. */
  async function claimParkAndGiveBack(seat: Seat, tags: string[] | undefined): Promise<{ row: string; successor: string }> {
    const row = h.queue.listOpenObligations(seat.session, 10).find((r) => r.state === "pending");
    expect(row, `${seat.session} holds a pending row to take`).toBeDefined();
    h.queue.claim({ qitemId: row!.qitemId, destinationSession: seat.session });
    h.queue.update({ qitemId: row!.qitemId, actorSession: seat.session, state: "blocked", blockedOn: "external:suite-flock-teto-s636", wakeAfterSeconds: 1800, transitionNote: "parked on its ceiling" } as never);
    const successor = (await h.queue.handoff({ qitemId: row!.qitemId, fromSession: seat.session, toSession: MODEL, nudge: false, ...(tags ? { tags } : {}) })).created.qitemId;
    return { row: row!.qitemId, successor };
  }

  /** The pool's seats the waiting row says refused it (none: the reader leaves refusedBy out). */
  const refusersOf = (qitemId: string): string[] => {
    const row = h.state().pending.find((r) => r.qitemId === qitemId);
    expect(row, `${qitemId} waits for a seat`).toBeDefined();
    return row!.refusedBy ?? [];
  };

  const closeAll = (seat: Seat, ids: string[]) => {
    for (const id of ids) h.queue.update({ qitemId: id, actorSession: seat.session, state: "done", closureReason: "no-follow-on", transitionNote: "done" } as never);
  };

  it("s636: the row the parked seat claimed, parked on its ceiling and gave back tagged goes to the other free seat, never back to it", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 3 } });
    const s636 = h.poolSeat("dev.impl-s636", "idle");
    const s642 = h.poolSeat("dev.impl-s642", "working");
    const parks = await twoParks(h, s636);
    const r = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, s636).map((n) => n["qitemId"])).toEqual([r]);
    expect(to(h, s636)[0]).toMatchObject({ mode: "parked" });
    const { successor } = await claimParkAndGiveBack(s636, GIVE_BACK);
    // 3 minutes on, as at 06:36:35Z: the seat is free (its parks closed) and so is another one.
    closeAll(s636, parks);
    h.setMode(s642, "idle");
    h.nowMs = T0 + 240_000;
    expect(refusersOf(successor)).toEqual([s636.session]);
    await h.tickAt(240);
    expect(to(h, s636)).toHaveLength(1);
    expect(to(h, s642).map((n) => n["qitemId"])).toEqual([successor]);
  });

  it("a parked seat that gave it back so is out of the parked receivers (its parked refusal) while it keeps the same parks, at max", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 3 } });
    const s636 = h.poolSeat("dev.impl-s636", "idle");
    await twoParks(h, s636);
    await h.row(MODEL);
    await h.tickAt(61);
    const { successor } = await claimParkAndGiveBack(s636, GIVE_BACK);
    h.nowMs = T0 + 100_000;
    expect(h.state().slots[0]!.parkedRefusal).toBeDefined();
    await h.tickAt(122);
    expect(to(h, s636)).toHaveLength(1);
    expect(h.get(successor)).toMatchObject({ destinationSession: MODEL, state: "pending" });
  });

  it("with the seat that gave it back the only one and no room to add one (max 1), the row goes back to it once it is free, as before", async () => {
    h.register({ ...BASE, max: 1, dispatch_to_parked: { max_open_rows: 3 } });
    const s636 = h.poolSeat("dev.impl-s636", "idle");
    const parks = await twoParks(h, s636);
    await h.row(MODEL);
    await h.tickAt(61);
    const { successor } = await claimParkAndGiveBack(s636, GIVE_BACK);
    closeAll(s636, parks);
    await h.tickAt(240);
    expect(to(h, s636).map((n) => n["qitemId"]).at(-1)).toBe(successor);
    expect(to(h, s636).at(-1)).toMatchObject({ mode: "free" });
  });

  it("a free seat that claimed the row and gave it back tagged: the row goes to the other free seat", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 3 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    const s2 = h.poolSeat("dev.impl-s2", "working");
    const r = await h.row(MODEL);
    await h.tickAt(61);
    expect(to(h, s1).map((n) => n["qitemId"])).toEqual([r]);
    const { successor } = await claimParkAndGiveBack(s1, GIVE_BACK);
    h.setMode(s2, "idle");
    await h.tickAt(122);
    expect(to(h, s1)).toHaveLength(1);
    expect(to(h, s2).map((n) => n["qitemId"])).toEqual([successor]);
  });

  it("handed back to the model after the claim WITHOUT the tag is no refusal: the seat receives the row again", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 3 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    h.poolSeat("dev.impl-s2", "idle");
    await h.row(MODEL);
    await h.tickAt(61);
    const { successor } = await claimParkAndGiveBack(s1, ["tarefa-nova", "pool-devolvida"]);
    expect(refusersOf(successor)).toEqual([]);
    await h.tickAt(122);
    expect(to(h, s1).map((n) => n["qitemId"]).at(-1)).toBe(successor);
  });

  it("the tag only inherited, on a delivery to the lead and on a routing to another seat after the claim, is no refusal of either seat", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 3 } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    const s2 = h.poolSeat("dev.impl-s2", "working");
    // A row that already carries the tag (a give-back before), moved to s1.
    const r = await h.row(MODEL, GIVE_BACK);
    await h.tickAt(61);
    expect(to(h, s1).map((n) => n["qitemId"])).toEqual([r]);
    h.queue.claim({ qitemId: r, destinationSession: s1.session });
    // s1 routes it to s2, the live owner of the tarefa (s620 -> s572), the tags inherited...
    const routed = (await h.queue.handoff({ qitemId: r, fromSession: s1.session, toSession: s2.session, nudge: false })).created.qitemId;
    expect(h.get(routed).tags).toEqual(GIVE_BACK);
    h.queue.claim({ qitemId: routed, destinationSession: s2.session });
    // ...s2 delivers to the lead (s629, s642, s572, s792), inherited again, and the lead sends the next step to the model.
    const delivered = (await h.queue.handoff({ qitemId: routed, fromSession: s2.session, toSession: LEAD, nudge: false })).created.qitemId;
    expect(h.get(delivered).tags).toEqual(GIVE_BACK);
    const next = (await h.queue.handoff({ qitemId: delivered, fromSession: LEAD, toSession: MODEL, nudge: false })).created.qitemId;
    h.setMode(s2, "idle");
    expect(refusersOf(next)).toEqual([]);
    await h.tickAt(122);
    expect(to(h, s1).map((n) => n["qitemId"]).at(-1)).toBe(next);
  });

  it("dispatch_to_parked.give_back_tags: [] turns it off: the tagged give-back after the claim counts as before (no refusal)", async () => {
    h.register({ ...BASE, max: 2, dispatch_to_parked: { max_open_rows: 3, give_back_tags: [] } });
    const s1 = h.poolSeat("dev.impl-s1", "idle");
    h.poolSeat("dev.impl-s2", "idle");
    await h.row(MODEL);
    await h.tickAt(61);
    const { successor } = await claimParkAndGiveBack(s1, GIVE_BACK);
    expect(refusersOf(successor)).toEqual([]);
  });

  it("dispatch_to_parked.give_back_tags: absent reads as [contexto-do-slot] (no property); a list of tags; anything else is refused", () => {
    const parse = (extra: Record<string, unknown>) => parseSeatPoolSpec({ ...BASE, max: 2, dispatch_to_parked: { ...extra } });
    const absent = parse({}) as { spec: SeatPoolSpec };
    expect(absent.spec.dispatchToParked).not.toHaveProperty("giveBackTags");
    expect(seatPoolGiveBackTags(absent.spec)).toEqual(["contexto-do-slot"]);
    expect(seatPoolGiveBackTags((parseSeatPoolSpec({ ...BASE, max: 2 }) as { spec: SeatPoolSpec }).spec)).toEqual([]);
    expect(parse({ give_back_tags: [] })).toMatchObject({ spec: { dispatchToParked: { giveBackTags: [] } } });
    expect(parse({ give_back_tags: ["a", "b"] })).toMatchObject({ spec: { dispatchToParked: { giveBackTags: ["a", "b"] } } });
    for (const bad of ["contexto-do-slot", [""], ["com espaço"], [1], null]) {
      expect(parse({ give_back_tags: bad })).toMatchObject({ problem: { field: "dispatch_to_parked.give_back_tags" } });
    }
  });
});
