// mvschwarz/openrig#4502 (#4558), ported to the fork's pool (T-031314). The upstream's dispatch window
// (readSeatPoolDispatchWindow, seat-pool-dispatch.test.ts) leaves out of the parked-owner reminder a row a seat pool is
// about to move away from its model seat, but it reads only the upstream's `seat-pool` jobs, and every pool of the VM is
// the fork's `fork-seat-pool` (REVISAO-F1 of T-031266, B1): installed, it took no row out of the reminder. The fork's
// window (readForkSeatPoolDispatchWindow, over forkSeatPoolDispatchWindow) asks the fork's own planner whether it moves the
// row by the end of the row's window (`dispatch_after_s` plus the job's next evaluation), and keeps the row in the
// reminder on every doubt: a pool draining, full, cooling down or out of usage, a seat whose busy read is not current, a
// row without the dispatch tag, a name that is not the model seat's.
//
// #5158 (#5187, T-035450): a pool with a live seat within max owns its tagged rows to the model whatever its capacity
// (forkSeatPoolOwnedRows), so a full pool, one cooling down and a seat whose busy read is not current no longer put the row
// back in the reminder; past the row's window the pool holds it for 5 more evaluations (or one cooldown_s), then it
// reminds again. A free seat gives nothing back early: the fork's pool has no dispatch guard. A row the last reminder to the
// model seat's occupant named isn't owned again in the same wait, so its escalation comes on time.
//
// The harness is seat-pool-dispatch-refused's (the production schema, the real queue, sessions, slots, reader, planner,
// policy and executor; the seats' activity faked), with the parked-owner consumer as seat-pool-dispatch.test.ts composes
// it and its window wired as startup.ts wires it. Before this port (48cd20734) the daemon wired the upstream's reader
// alone, which `asStartup` reproduces when the fork's reader is not there, so case (a) reads red on that tree.

import { describe, it, expect, afterEach, vi } from "vitest";
import type Database from "better-sqlite3";
import { ulid } from "ulid";
import { createDb } from "../src/db/connection.js";
import { migrate } from "../src/db/migrate.js";
import { ALL_MIGRATIONS } from "../src/db/all-migrations.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { PodRepository } from "../src/domain/pod-repository.js";
import { SessionRegistry } from "../src/domain/session-registry.js";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { WatchdogJobsRepository } from "../src/domain/watchdog-jobs-repository.js";
import { parseWatchdogSpec, watchdogJobTarget } from "../src/domain/watchdog-policy-engine.js";
import { SeatPoolSlotsRepository } from "../src/domain/seat-pool-slots.js";
import * as poolExecutor from "../src/domain/seat-pool-executor.js";
import * as forkExecutor from "../src/domain/fork-seat-pool-executor.js";
import {
  ForkSeatPoolExecutor,
  ForkSeatPoolSlots,
  forkSeatPoolQueueEffects,
  forkSeatSessionName,
  readForkSeatPoolState,
  type ForkSeatPoolEffects,
} from "../src/domain/fork-seat-pool-executor.js";
import { forkSeatPoolDispatchWindow, forkSeatPoolOwnedRows, makeSeatPoolPolicy, parseSeatPoolSpec, SEAT_POOL_OWNED_EVALUATIONS, type SeatPoolSlotView, type SeatPoolSpec, type SeatPoolState } from "../src/domain/policies/fork-seat-pool.js";
import { makeParkedOwnerConsumerPolicy, makeRigAnchor, PARKED_OWNER_POLICY_NAME } from "../src/domain/policies/parked-owner-consumer.js";
import type { Policy, PolicyJob } from "../src/domain/policies/types.js";
import type { SeatReminder } from "../src/domain/policies/seat-pool.js";
import type { WatchdogHistoryEntry } from "../src/domain/watchdog-history-log.js";
import type { ArbitratedSeatState } from "../src/domain/activity-taxonomy.js";

const RIG = "r";
const MODEL = "dev-impl@r";
const LEAD = "lead@r";
const TAG = "tarefa-nova";
const T0 = Date.parse("2026-12-12T12:00:00.000Z");
const IDLE_SINCE = new Date(T0 - 7_200_000).toISOString();
const iso = (ms: number) => new Date(ms).toISOString();
/** dispatch_after_s 60 and a job every 30 s: a row's window ends 90 s after it reached the model. */
const DISPATCH_AFTER_S = 60;
const INTERVAL_S = 30;
const WINDOW_S = DISPATCH_AFTER_S + INTERVAL_S;
/** The VM's shape: only a row carrying the dispatch tag is the pool's. idle_grace_s high: no free seat drains in a case. */
const BASE: Record<string, unknown> = {
  min: 0, max: 3, cooldown_s: 0, idle_grace_s: 86400, dispatch_after_s: DISPATCH_AFTER_S, dispatch_tag: TAG, cwd_template: "/work/{rig}/{slot}",
};

type Mode = "idle" | "working";
interface Seat { logicalId: string; session: string; nodeId: string }

class World {
  readonly db: Database.Database;
  readonly rigRepo: RigRepository;
  readonly sessions: SessionRegistry;
  readonly queue: QueueRepository;
  readonly outbox: OutboxHandler;
  readonly jobs: WatchdogJobsRepository;
  readonly slots: ForkSeatPoolSlots;
  readonly rigId: string;
  readonly podId: string;
  readonly model: Seat;
  jobId = "";
  readonly mode = new Map<string, Mode>();
  /** The seats out of usage, as the pools' usage memory remembers them (startup.ts's seatPoolUsageLimitMemory). */
  limited = new Set<string>();
  /** The pool's latest busy read, as startup.ts keeps it from busyPoolSessions. */
  busyRead: { atMs: number; busy: ReadonlyMap<string, string | null> } | undefined;
  /** The pool's state read fails (the fork's reader then throws). */
  readStateThrows = false;
  executor!: ForkSeatPoolExecutor;
  policy!: Policy;
  private clockMs = T0;
  get nowMs(): number { return this.clockMs; }
  set nowMs(ms: number) { this.clockMs = ms; vi.setSystemTime(ms); }

  /** `adopted`: the model seat runs in an adopted physical session (`adopted-pane`), with no session under its canonical
   *  name, as adopting it records the session and its binding. */
  constructor(context: Record<string, unknown> = {}, opts: { adopted?: boolean } = {}) {
    this.nowMs = T0;
    this.db = createDb();
    migrate(this.db, ALL_MIGRATIONS);
    const bus = new EventBus(this.db);
    this.rigRepo = new RigRepository(this.db);
    const rig = this.rigRepo.createRig(RIG);
    this.rigId = rig.id;
    this.podId = new PodRepository(this.db).createPod(rig.id, "dev", "Dev").id;
    this.sessions = new SessionRegistry(this.db);
    this.queue = new QueueRepository(this.db, bus, { resolveSessionAddresses: (name) => this.sessions.sessionAddresses(name) });
    this.outbox = new OutboxHandler(this.db);
    this.queue.attachOutbox(this.outbox);
    this.jobs = new WatchdogJobsRepository(this.db);
    this.slots = new ForkSeatPoolSlots(this.db);
    if (opts.adopted) {
      const node = this.rigRepo.addNode(this.rigId, "dev.impl", { runtime: "claude-code", cwd: "/tmp", podId: this.podId });
      this.adopt(node.id, "adopted-pane", "%1");
      this.mode.set(node.id, "working");
      this.model = { logicalId: "dev.impl", session: MODEL, nodeId: node.id };
    } else {
      this.model = this.addSeat("dev.impl", "working");
    }
    this.jobId = this.jobs.register({
      policy: "fork-seat-pool", specYaml: JSON.stringify({ policy: "fork-seat-pool", target: { session: MODEL }, context: { ...BASE, ...context } }),
      targetSession: MODEL, intervalSeconds: INTERVAL_S, registeredBySession: LEAD,
    } as never).jobId;
    this.boot();
  }

  // ---- the rig ---------------------------------------------------------------------------------------------------
  addSeat(logicalId: string, mode: Mode): Seat {
    const node = this.rigRepo.addNode(this.rigId, logicalId, { runtime: "claude-code", cwd: "/tmp", podId: this.podId });
    const session = forkSeatSessionName(logicalId, RIG);
    this.sessions.updateStatus(this.sessions.registerSession(node.id, session).id, "running");
    this.mode.set(node.id, mode);
    return { logicalId, session, nodeId: node.id };
  }

  /** A seat running in an adopted physical session of its own: its session and its tmux binding. */
  adopt(nodeId: string, name: string, pane: string): void {
    this.sessions.registerClaimedSession(nodeId, name);
    this.sessions.updateBinding(nodeId, { tmuxSession: name, tmuxPane: pane });
  }

  /** A seat the pool added (it has an Operation-Id), `phase` (live by default). */
  poolSeat(logicalId: string, mode: Mode): Seat {
    const seat = this.addSeat(logicalId, mode);
    this.slots.insert({ poolJobId: this.jobId, logicalId, nodeId: seat.nodeId, phase: "live", intent: null, opId: `op-${logicalId}`, at: iso(T0 - 7_200_000) });
    return seat;
  }

  running(nodeId: string): boolean {
    return (this.db.prepare("SELECT status FROM sessions WHERE node_id = ? ORDER BY id DESC LIMIT 1").get(nodeId) as { status: string } | undefined)?.status === "running";
  }

  seatState(nodeId: string): ArbitratedSeatState | null {
    if (!this.running(nodeId)) return null;
    const mode = this.mode.get(nodeId) ?? "idle";
    return {
      seatNodeId: nodeId, activity: mode === "working" ? "running" : "idle-at-prompt", needsInput: { count: 0, reason: null },
      needsInputEvidence: null, backgroundWork: null, decidedBy: null, seq: 1, changedAt: IDLE_SINCE, rungs: [], lastSwap: null,
    } as unknown as ArbitratedSeatState;
  }

  // ---- the queue -------------------------------------------------------------------------------------------------
  async row(destination: string, tags: string[] = [TAG]): Promise<string> {
    return (await this.queue.create({ sourceSession: LEAD, destinationSession: destination, body: "work", tags, nudge: false } as never)).qitemId;
  }

  destinationOf(qitemId: string): string {
    return this.queue.getById(qitemId)!.destinationSession;
  }

  // ---- the pool --------------------------------------------------------------------------------------------------
  readJob(jobId: string): { active: boolean; targetSession: string; spec: SeatPoolSpec | null } | null {
    const job = this.jobs.getById(jobId);
    if (!job) return null;
    const parsed = parseWatchdogSpec(job.specYaml);
    const pool = parseSeatPoolSpec(parsed.context);
    return { active: job.state === "active", targetSession: watchdogJobTarget(job, parsed.target).session, spec: "spec" in pool ? pool.spec : null };
  }

  /** As startup.ts's readPoolState: the usage-limited sessions and the busy map, when given. */
  readState(
    job: { jobId: string; targetSession: string; spec: SeatPoolSpec }, usageLimited?: ReadonlySet<string>, busy?: ReadonlyMap<string, string | null>,
  ): SeatPoolState {
    if (this.readStateThrows) throw new Error("pool state unreadable");
    return readForkSeatPoolState({
      db: this.db,
      slots: this.slots,
      openRows: (sessionName) => this.queue.listOpenObligations(sessionName, 500),
      rowFacts: (sessionName, maxBlocked, opts) => this.queue.listPoolSeatRowFacts(sessionName, maxBlocked, opts),
      sessionAddresses: (sessionName) => this.sessions.sessionAddresses(sessionName),
      heldMessages: (nodeId) => this.outbox.heldCount(nodeId),
      seatStopped: (nodeId) => !this.running(nodeId),
      seatState: (nodeId) => this.seatState(nodeId),
      usageLimited: usageLimited ? (sessionName) => usageLimited.has(sessionName) : undefined,
      restoring: () => false,
      demand: (jobId) => this.executor.demandSample(jobId),
      busyProcess: busy ? (sessionName) => busy.get(sessionName) : undefined,
      now: () => this.nowMs,
    }, job);
  }

  /** The fork's reader as startup.ts composes it. */
  forkWindow(sessionName: string, qitemIds: string[], lastReminder?: () => SeatReminder | null): string[] {
    return [...forkExecutor.readForkSeatPoolDispatchWindow({
      db: this.db,
      jobsRepo: this.jobs,
      readState: (job, usageLimited, busy) => this.readState(job, usageLimited, busy),
      usageLimited: () => this.limited,
      latestBusyRead: () => this.busyRead,
      now: () => this.nowMs,
    }, sessionName, qitemIds, lastReminder)].sort();
  }

  /** The upstream's reader as startup.ts composes it (the `seat-pool` jobs only; there are none here). */
  upstreamWindow(sessionName: string, qitemIds: string[]): ReadonlySet<string> {
    return poolExecutor.readSeatPoolDispatchWindow({
      db: this.db,
      queue: poolExecutor.seatPoolQueueEffects(this.queue),
      heldCount: (nodeId) => this.outbox.heldCount(nodeId),
      confirmedStopped: () => false,
      seatState: (nodeId) => this.seatState(nodeId),
      now: () => new Date(this.nowMs),
      rigRepo: this.rigRepo,
      slots: new SeatPoolSlotsRepository(this.db),
      jobsRepo: this.jobs,
    }, sessionName, qitemIds);
  }

  /** The parked-owner reminder's window as the daemon wires it: since T-031314 the union of the upstream's reader and the
   *  fork's; before it (48cd20734), the upstream's reader alone. */
  asStartup(): (sessionName: string, qitemIds: string[], lastReminder: () => SeatReminder | null) => ReadonlySet<string> {
    const upstream = (sessionName: string, qitemIds: string[]) => this.upstreamWindow(sessionName, qitemIds);
    const port = forkExecutor as Partial<typeof forkExecutor>;
    if (!port.unionPoolDispatchWindows || !port.readForkSeatPoolDispatchWindow) return upstream;
    return port.unionPoolDispatchWindows([upstream,
      (sessionName, qitemIds, lastReminder) => new Set(this.forkWindow(sessionName, qitemIds, lastReminder))]);
  }

  /** The last reminder, as the engine records it once typed and sent (`sent`), and the rows each escalation named. */
  lastSent: WatchdogHistoryEntry | null = null;
  readonly told: string[][] = [];
  generation = "gen-1";
  private notes: Record<string, unknown> | undefined;
  sent(): void {
    this.lastSent = {
      historyId: ulid(this.nowMs), jobId: "job-parked-owner", evaluatedAt: iso(this.nowMs), outcome: "sent", skipReason: null,
      deliveryTargetSession: MODEL, deliveryStatus: "ok", deliveryMessage: "wake", evaluationNotes: { ...this.notes, deliveryFact: "accepted" },
    };
  }

  /** The parked-owner consumer as the daemon composes it, the seat parked holding its open rows. */
  async remind(seat = MODEL): Promise<{ action: string; named: string[] | undefined; skipped: unknown }> {
    const open = () => this.queue.listOpenObligations(seat, 100);
    const policy = makeParkedOwnerConsumerPolicy({
      diagnoseRig: () => ({ seats: [{
        sessionName: seat,
        parked: true,
        activity: { value: "idle-at-prompt", needsInput: { count: 0, reason: null } },
        obligations: { items: open().map((r) => ({ qitemId: r.qitemId, state: r.state, summary: null })), held: [] },
      }] }),
      history: {
        listForJob: () => (this.lastSent ? [this.lastSent] : []), countForJob: () => 0,
        latestAcceptedSendTo: (_job, _seat, generation) => (this.lastSent?.evaluationNotes?.["occupantGeneration"] === generation ? this.lastSent : null),
      },
      rows: {
        listTransitions: (qitemId) => this.queue.listTransitions(qitemId).map((t) => ({
          ts: t.ts, transitionNote: t.transitionNote ?? null, actorSession: t.actorSession, state: t.state, transitionId: t.transitionId,
        })),
        appendNote: (qitemId, note) => {
          this.queue.update({ qitemId, actorSession: "watchdog@system", transitionNote: note });
          return { ok: true };
        },
        recordNudgeResult: () => {},
        listOpenIds: () => open().map((r) => r.qitemId),
        inPoolDispatchWindow: this.asStartup(),
      },
      occupantGeneration: () => this.generation,
      escalateUnclaimed: async ({ qitemIds }) => { this.told.push([...qitemIds].sort()); return [LEAD]; },
      now: () => this.nowMs,
    } as Parameters<typeof makeParkedOwnerConsumerPolicy>[0]);
    const job = {
      jobId: "job-parked-owner", policy: PARKED_OWNER_POLICY_NAME, target: { session: makeRigAnchor(RIG) }, intervalSeconds: 120,
      activeWakeIntervalSeconds: null, scanIntervalSeconds: null, context: {}, lastEvaluationAt: null, lastFireAt: null,
      registeredBySession: "daemon@kernel", registeredAt: iso(T0 - 86_400_000),
    } as PolicyJob;
    const result = await policy.evaluate(job);
    if (result.action === "send") this.notes = result.notes;
    return {
      action: result.action,
      named: result.action === "send" ? (result.notes as { obligations?: string[] }).obligations : undefined,
      skipped: (result as { notes?: { skippedSeats?: unknown } }).notes?.skippedSeats,
    };
  }

  effects(): ForkSeatPoolEffects {
    const queueEffects = forkSeatPoolQueueEffects({ queueRepo: this.queue, escalationOwner: () => ({ owner: LEAD, reason: "test" }) });
    return {
      ...queueEffects,
      addSlot: async () => ({ ok: false, code: "test_no_add", error: "the test adds no seat" }),
      operationNodeId: () => null,
      launchSlot: async () => ({ ok: false, code: "test_no_launch", error: "the test launches no seat" }),
      sessionRunning: (nodeId) => this.running(nodeId),
      lifecycle: async (_nodeId, fn) => fn(),
      stopPrecondition: (nodeId) => ({ nodeId, sessionId: null }) as never,
      stopSlot: async () => ({ ok: false, code: "test_no_stop", error: "the test stops no seat" }),
      removeSlot: async () => ({ ok: false, code: "test_no_remove", error: "the test removes no seat" }),
      runCommand: async () => ({ exitCode: 0, stdout: "" }),
      cleanSlot: async () => ({ ok: true }),
      relaunchSeat: async () => ({ ok: false, code: "test_no_relaunch", error: "the test relaunches no seat" }),
    };
  }

  boot(): void {
    this.executor = new ForkSeatPoolExecutor({
      slots: this.slots,
      readJob: (jobId) => this.readJob(jobId),
      readState: (job) => this.readState(job),
      effects: this.effects(),
      hostSample: () => ({ cpuCount: 4, load1: 0.4, freeMemoryBytes: 1e10 }),
      usageLimited: async () => this.limited,
      record: () => {},
      now: () => new Date(this.nowMs),
      effectTimeoutMs: 15_000,
    });
    this.policy = makeSeatPoolPolicy({
      readState: async (job) => this.readState(job, this.limited),
      submit: (jobId, intents) => this.executor.submit(jobId, intents),
      now: () => this.nowMs,
    });
  }

  /** One scheduler pass of the pool's job, as the watchdog engine runs it, and the run it starts. */
  async tick(): Promise<void> {
    const job = this.jobs.getByIdOrThrow(this.jobId);
    const parsed = parseWatchdogSpec(job.specYaml);
    await this.policy.evaluate({
      jobId: job.jobId, policy: job.policy, target: watchdogJobTarget(job, parsed.target), message: parsed.message ?? undefined,
      intervalSeconds: job.intervalSeconds, activeWakeIntervalSeconds: job.activeWakeIntervalSeconds, scanIntervalSeconds: job.scanIntervalSeconds,
      context: parsed.context, lastEvaluationAt: job.lastEvaluationAt, lastFireAt: job.lastFireAt, registeredBySession: job.registeredBySession,
      registeredAt: job.registeredAt, watchedFilePath: null, thresholdBytes: null, thresholdTokens: null, thresholdPercent: null,
    } as unknown as PolicyJob);
    await this.executor.settled(job.jobId);
  }

  async close(): Promise<void> {
    await this.executor.stop();
    this.db.close();
  }
}

const LEFT_OUT = (seat = MODEL) => ({ action: "skip", named: undefined, skipped: [{ seat, why: "pool-dispatch-window" }] });
const NAMED = (...ids: string[]) => ({ action: "send", named: [...ids].sort(), skipped: [] });

describe("fork seat pool: the parked-owner reminder and the pool's dispatch window (T-031314, #4502)", () => {
  let w: World | undefined;
  const world = (context: Record<string, unknown> = {}, opts: { adopted?: boolean } = {}) => {
    vi.useFakeTimers({ toFake: ["Date"] });
    w = new World(context, opts);
    return w;
  };
  afterEach(async () => {
    await w?.close();
    w = undefined;
    vi.useRealTimers();
  });

  it("(a) A tarefa-nova row to the model of a fork seat pool, inside dispatch_after_s, gets no parked-owner reminder; past dispatch_after_s and before the job's next evaluation it still doesn't, and the pool's evaluation then moves it to the free seat.", async () => {
    const w = world();
    const s1 = w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);

    w.nowMs = T0 + 10_000;
    expect(await w.remind()).toEqual(LEFT_OUT());
    w.nowMs = T0 + (DISPATCH_AFTER_S + 20) * 1000;
    expect(await w.remind()).toEqual(LEFT_OUT());
    await w.tick();
    expect(w.destinationOf(q)).toBe(s1.session);
  });

  it("(b) Once dispatch_after_s plus the job's evaluation has passed, the dispatch window ends exactly there; a row the pool has not moved reminds again once the pool's hold past the window (#5158) ends too, even with a free seat.", async () => {
    const w = world();
    w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);
    const spec = () => w.readJob(w.jobId)!.spec!;
    const dispatchWindow = () => [...forkSeatPoolDispatchWindow(
      spec(), w.readState({ jobId: w.jobId, targetSession: MODEL, spec: spec() }), INTERVAL_S, w.nowMs, 2 * INTERVAL_S * 1000,
    )];

    w.nowMs = T0 + 10_000;
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.nowMs = T0 + WINDOW_S * 1000 - 1;
    expect(dispatchWindow()).toEqual([q]);
    w.nowMs = T0 + WINDOW_S * 1000;
    expect(dispatchWindow()).toEqual([]);
    // the free seat (idle for 2 h) gives nothing back early: the pool still owns the row
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.nowMs = T0 + (WINDOW_S + 5 * INTERVAL_S) * 1000;
    expect(w.forkWindow(MODEL, [q])).toEqual([]);
    expect(await w.remind()).toEqual(NAMED(q));
  });

  it("Only the rows of the pool's own window are left out: the model's rows without the dispatch tag (its own work) still remind, beside a pooled row.", async () => {
    const w = world();
    w.poolSeat("dev.impl-s1", "idle");
    const pooled = await w.row(MODEL);
    const own = await w.row(MODEL, ["outra-coisa"]);
    w.nowMs = T0 + 10_000;

    expect(w.forkWindow(MODEL, [pooled, own])).toEqual([pooled]);
    expect(await w.remind()).toEqual(NAMED(own));
  });

  it("A pool under drain has no window: the row reminds.", async () => {
    const w = world({ drain: true });
    w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;

    expect(w.forkWindow(MODEL, [q])).toEqual([]);
    expect(await w.remind()).toEqual(NAMED(q));
  });

  it("A row to another seat has no window, and the model's row asked for under another seat's name has none either.", async () => {
    const w = world();
    w.poolSeat("dev.impl-s1", "idle");
    const other = w.addSeat("dev.other", "working");
    const theirs = await w.row(other.session);
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;

    expect(w.forkWindow(other.session, [theirs])).toEqual([]);
    expect(w.forkWindow(other.session, [q])).toEqual([]);
    expect(await w.remind(other.session)).toEqual(NAMED(theirs));
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
  });

  it("#5158: a pool with a live seat owns its tagged rows whatever its capacity (full, cooling down, or with room for fewer seats than rows): no reminder.", async () => {
    // every seat working, max reached: the dispatch window has no row, the pool owns it
    const full = world({ max: 1 });
    full.poolSeat("dev.impl-s1", "working");
    const q1 = await full.row(MODEL);
    full.nowMs = T0 + 10_000;
    expect(full.forkWindow(MODEL, [q1])).toEqual([q1]);
    expect(await full.remind()).toEqual(LEFT_OUT());
    // past its window too
    full.nowMs = T0 + (WINDOW_S + 30) * 1000;
    expect(full.forkWindow(MODEL, [q1])).toEqual([q1]);
    await full.close();

    // room under max, but the cooldown after the latest add (the seat's, 2 h ago) lasts past the row's window
    const cooling = world({ cooldown_s: 86400 });
    cooling.poolSeat("dev.impl-s1", "working");
    const q2 = await cooling.row(MODEL);
    cooling.nowMs = T0 + 10_000;
    expect(cooling.forkWindow(MODEL, [q2])).toEqual([q2]);
    await cooling.close();

    // room for one seat under max: the seat the plan adds takes the older row, and the pool owns the newer one too
    const room = world({ max: 2 });
    room.poolSeat("dev.impl-s1", "working");
    const q3 = await room.row(MODEL);
    room.nowMs = T0 + 10_000;
    const q4 = await room.row(MODEL);
    room.nowMs = T0 + 20_000;
    expect(room.forkWindow(MODEL, [q3, q4])).toEqual([q3, q4].sort());
    expect(await room.remind()).toEqual(LEFT_OUT());
  });

  it("#5158: a busy live seat holds the row only until SEAT_POOL_OWNED_EVALUATIONS evaluations past its window, or one cooldown_s if that is longer.", async () => {
    const evaluations = world({ max: 1 });
    evaluations.poolSeat("dev.impl-s1", "working");
    const q = await evaluations.row(MODEL);
    const ownedFor = (WINDOW_S + 5 * INTERVAL_S) * 1000;
    evaluations.nowMs = T0 + ownedFor - 1;
    expect(evaluations.forkWindow(MODEL, [q])).toEqual([q]);
    evaluations.nowMs = T0 + ownedFor;
    expect(evaluations.forkWindow(MODEL, [q])).toEqual([]);
    expect(await evaluations.remind()).toEqual(NAMED(q));
    await evaluations.close();

    // a 600 s cooldown, longer than 5 evaluations of 30 s: the hold past the window is one cooldown_s
    const cooling = world({ max: 1, cooldown_s: 600 });
    cooling.poolSeat("dev.impl-s1", "working");
    const r = await cooling.row(MODEL);
    cooling.nowMs = T0 + (WINDOW_S + 600) * 1000 - 1;
    expect(cooling.forkWindow(MODEL, [r])).toEqual([r]);
    cooling.nowMs = T0 + (WINDOW_S + 600) * 1000;
    expect(cooling.forkWindow(MODEL, [r])).toEqual([]);
    expect(SEAT_POOL_OWNED_EVALUATIONS).toBe(5);
  });

  it("#5158: past its window a free seat the pool left without the row gives nothing back early; the hold bounds the wait.", async () => {
    const w = world({ max: 2 });
    w.poolSeat("dev.impl-s1", "working");
    w.poolSeat("dev.impl-s2", "idle");
    const q = await w.row(MODEL);
    // free for a whole evaluation and more (since IDLE_SINCE, 2 h ago), past the row's window
    w.nowMs = T0 + (WINDOW_S + 10) * 1000;
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.nowMs = T0 + (WINDOW_S + 5 * INTERVAL_S) * 1000;
    expect(w.forkWindow(MODEL, [q])).toEqual([]);
    expect(await w.remind()).toEqual(NAMED(q));
  });

  it("#5187: a row the last reminder named stays there when a seat serves again: unclaimed past the bound, it is escalated on time, once; for a new occupant the pool owns it.", async () => {
    // a cooldown longer than the reminder's 15 min bound; the only seat is out of usage when the row arrives
    const w = world({ max: 1, cooldown_s: 3600 });
    const s1 = w.poolSeat("dev.impl-s1", "working");
    w.limited = new Set([s1.session]);
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;
    expect(await w.remind()).toEqual(NAMED(q));
    w.sent();

    w.limited = new Set();
    for (let minutes = 2; minutes <= 20; minutes += 2) {
      w.nowMs = T0 + minutes * 60_000;
      expect((await w.remind()).skipped, `${minutes} min`).toMatchObject([{ why: "unchanged-since-last-wake" }]);
      if (minutes === 14) expect(w.told).toEqual([]);
    }
    expect(w.told).toEqual([[q]]);
    w.generation = "gen-2";
    expect(await w.remind()).toEqual(LEFT_OUT());
  });

  it("#5187: a tagged row named beside another one is escalated with it; once the pool has moved it and it is back, it is the pool's.", async () => {
    const w = world({ max: 1, cooldown_s: 3600 });
    const s1 = w.poolSeat("dev.impl-s1", "working");
    w.limited = new Set([s1.session]);
    const untagged = await w.row(MODEL, []);
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;
    const first = await w.remind();
    expect(first.action).toBe("send");
    expect([...first.named!].sort()).toEqual([untagged, q].sort());
    w.sent();

    w.limited = new Set();
    for (let minutes = 2; minutes <= 20; minutes += 2) {
      w.nowMs = T0 + minutes * 60_000;
      expect((await w.remind()).action, `${minutes} min`).toBe("skip");
    }
    expect(w.told).toEqual([[untagged, q].sort()]);

    // its wait starts again when it comes back, after the reminder that named it
    w.queue.routeToFallback(q, s1.session, "test: moved", { expectState: "pending" });
    w.queue.routeToFallback(q, MODEL, "test: moved back", { expectState: "pending" });
    w.nowMs += 30_000;
    expect(w.forkWindow(MODEL, [untagged, q], () => ({ at: T0 + 10_000, obligations: [untagged, q] }))).toEqual([q]);
  });

  it("#5158: only a live seat within max that is running and in usage makes the pool the owner.", async () => {
    // the seat above max doesn't count, the one within it does: with the lower slot out of usage, the working one above
    // max makes the pool own nothing
    const two = world({ max: 1 });
    const low = two.poolSeat("dev.impl-s1", "working");
    two.poolSeat("dev.impl-s2", "working");
    const q = await two.row(MODEL);
    two.nowMs = T0 + 10_000;
    expect(two.forkWindow(MODEL, [q])).toEqual([q]);
    two.limited = new Set([low.session]);
    expect(two.forkWindow(MODEL, [q])).toEqual([]);
    await two.close();

    // max 0: every seat is above it
    const none = world({ max: 0 });
    none.poolSeat("dev.impl-s1", "working");
    const r = await none.row(MODEL);
    none.nowMs = T0 + 10_000;
    expect(none.forkWindow(MODEL, [r])).toEqual([]);
    await none.close();

    // the only seat out of provider usage
    const limited = world({ max: 1 });
    const s1 = limited.poolSeat("dev.impl-s1", "working");
    const t = await limited.row(MODEL);
    limited.nowMs = T0 + 10_000;
    limited.limited = new Set([s1.session]);
    expect(limited.forkWindow(MODEL, [t])).toEqual([]);
    expect(await limited.remind()).toEqual(NAMED(t));
  });

  it("A free seat out of provider usage takes no row, and a pool out of usage adds none: no window.", async () => {
    const w = world({ max: 1 });
    const s1 = w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.limited = new Set([s1.session]);
    expect(w.forkWindow(MODEL, [q])).toEqual([]);
    expect(await w.remind()).toEqual(NAMED(q));
  });

  it("Under busy_processes, a seat the busy read did not look at counts as busy and leaves no dispatch window, but the pool owns the row (#5158), read or unread, until its hold ends.", async () => {
    const w = world({ max: 1, dispatch_to_parked: { busy_processes: ["suite-flock"] } });
    const s1 = w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;

    // no busy read yet (a daemon just started): busy, no room, so no dispatch window, but the live seat owns the row
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    // a current read: not busy, the plan dispatches it
    w.busyRead = { atMs: w.nowMs - 5_000, busy: new Map([[s1.session, null]]) };
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    expect(await w.remind()).toEqual(LEFT_OUT());
    // a current read that found its suite, an old read and a read that did not look at the seat: owned
    w.busyRead = { atMs: w.nowMs - 5_000, busy: new Map([[s1.session, "suite-flock (pid 9)"]]) };
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.busyRead = { atMs: w.nowMs - (2 * INTERVAL_S + 1) * 1000, busy: new Map([[s1.session, null]]) };
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.busyRead = { atMs: w.nowMs - 5_000, busy: new Map() };
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);

    // past the window, read or unread, until the hold ends
    w.nowMs = T0 + (WINDOW_S + 10) * 1000;
    w.busyRead = undefined;
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.busyRead = { atMs: w.nowMs - 5_000, busy: new Map([[s1.session, null]]) };
    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    w.nowMs = T0 + (WINDOW_S + 5 * INTERVAL_S) * 1000;
    w.busyRead = { atMs: w.nowMs - 5_000, busy: new Map([[s1.session, null]]) };
    expect(w.forkWindow(MODEL, [q])).toEqual([]);
    expect(await w.remind()).toEqual(NAMED(q));
  });

  it("The model seat running in an adopted physical session counts as the model: its rows the pool will move are left out of that seat's reminder, sent to either of its names, and the pool moves them.", async () => {
    const w = world({}, { adopted: true });
    const s1 = w.poolSeat("dev.impl-s1", "idle");
    const logical = await w.row(MODEL);
    w.nowMs = T0 + 1_000;
    const physical = await w.row("adopted-pane");
    // the queue reads both rows as the adopted seat's, and as the model's
    const open = (name: string) => w.queue.listOpenObligations(name, 100).map((r) => r.qitemId).sort();
    expect(open("adopted-pane")).toEqual([logical, physical].sort());
    expect(open(MODEL)).toEqual([logical, physical].sort());

    w.nowMs = T0 + 10_000;
    expect(w.forkWindow("adopted-pane", [logical, physical])).toEqual([logical, physical].sort());
    expect(await w.remind("adopted-pane")).toEqual(LEFT_OUT("adopted-pane"));
    w.nowMs = T0 + (DISPATCH_AFTER_S + 20) * 1000;
    await w.tick();
    // the older row goes to the free seat
    expect(w.destinationOf(logical)).toBe(s1.session);
  });

  it("A name another node holds now is not the model seat, even for the model's rows.", async () => {
    const w = world();
    w.poolSeat("dev.impl-s1", "idle");
    const other = w.rigRepo.addNode(w.rigId, "dev.other", { runtime: "claude-code", cwd: "/tmp", podId: w.podId });
    w.adopt(other.id, "other-pane", "%2");
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;

    expect(w.forkWindow(MODEL, [q])).toEqual([q]);
    expect(w.forkWindow("other-pane", [q])).toEqual([]);
  });

  it("A fork reader that throws leaves the row in the reminder, and the union still asks the upstream's reader.", async () => {
    const w = world();
    w.poolSeat("dev.impl-s1", "idle");
    const q = await w.row(MODEL);
    w.nowMs = T0 + 10_000;
    w.readStateThrows = true;
    expect(await w.remind()).toEqual(NAMED(q));

    const union = forkExecutor.unionPoolDispatchWindows;
    const asked: string[] = [];
    const throwing = () => { throw new Error("unreadable"); };
    const answering = (seat: string, ids: string[]) => { asked.push(seat); return new Set(ids.slice(0, 1)); };
    expect([...union([throwing, answering])("a@r", ["x", "y"])]).toEqual(["x"]);
    expect([...union([answering, throwing])("b@r", ["x", "y"])]).toEqual(["x"]);
    expect([...union([undefined, () => new Set(["y"]), answering])("c@r", ["x", "y"])].sort()).toEqual(["x", "y"]);
    expect(asked).toEqual(["a@r", "b@r", "c@r"]);
  });
});

// The VM's pools have a demand command (ops/autoscale/config.json): dispatch_after_s 120 and a job every 60 s, so a
// demand answer counts for 120 s. The plan at the end of a row's window (180 s after it reached the model) reads the
// answer of that evaluation, as fresh as the one read now; carried over unchanged it would read as stale and add no seat,
// and a row only a new seat takes would remind in its first minutes (the skeptic's should on 72ea47257).
describe("fork seat pool window with a demand command (pure)", () => {
  const NOW_MS = Date.parse("2026-12-12T15:00:00.000Z");
  const ago = (seconds: number) => new Date(NOW_MS - seconds * 1000).toISOString();
  const MAX_AGE_MS = 2 * 60 * 1000;
  const demandSpec = (() => {
    const parsed = parseSeatPoolSpec({ min: 0, max: 3, cooldown_s: 0, idle_grace_s: 600, dispatch_after_s: 120, dispatch_tag: TAG,
      cwd_template: "/work/{rig}/{slot}", demand_cmd: { argv: ["/bin/demand"] } });
    if (!("spec" in parsed)) throw new Error(parsed.problem.message);
    return parsed.spec;
  })();
  const at = (demand: SeatPoolState["demand"]): SeatPoolState => ({
    model: { rigId: "rig-1", rigName: "r", podNamespace: "dev", memberId: "impl", logicalId: "dev.impl", nodeId: "model", sessionName: MODEL },
    modelCause: "working", restoring: false, slots: [], adoptable: [], lastScaleAt: null, demand,
    pending: [{ qitemId: "q-new", destination: MODEL, waitingSince: ago(10), tags: [TAG] }],
  });

  it("A fresh answer that asks for a seat puts a 10 s old row, which only that new seat takes, in the window.", () => {
    expect([...forkSeatPoolDispatchWindow(demandSpec, at({ desired: 1, sampledAt: ago(5) }), 60, NOW_MS, MAX_AGE_MS)]).toEqual(["q-new"]);
  });

  it("An answer already stale now, or one that asks for no seat, leaves the row in the reminder.", () => {
    expect([...forkSeatPoolDispatchWindow(demandSpec, at({ desired: 1, sampledAt: ago(600) }), 60, NOW_MS, MAX_AGE_MS)]).toEqual([]);
    expect([...forkSeatPoolDispatchWindow(demandSpec, at({ desired: 0, sampledAt: ago(5) }), 60, NOW_MS, MAX_AGE_MS)]).toEqual([]);
    expect([...forkSeatPoolDispatchWindow(demandSpec, at(null), 60, NOW_MS, MAX_AGE_MS)]).toEqual([]);
  });
});

// #5158 (T-035450): the rows the pool owns whatever its capacity, pure.
describe("forkSeatPoolOwnedRows (pure)", () => {
  const NOW_MS = Date.parse("2026-12-20T12:00:00.000Z");
  const ago = (seconds: number) => new Date(NOW_MS - seconds * 1000).toISOString();
  const ownedSpec = (overrides: Record<string, unknown> = {}) => {
    const parsed = parseSeatPoolSpec({ min: 0, max: 2, cooldown_s: 0, idle_grace_s: 600, dispatch_after_s: 60, dispatch_tag: TAG,
      cwd_template: "/work/{rig}/{slot}", ...overrides });
    if (!("spec" in parsed)) throw new Error(parsed.problem.message);
    return parsed.spec;
  };
  const seat = (slotId: number, overrides: Partial<SeatPoolSlotView> = {}): SeatPoolSlotView => ({
    slotId, logicalId: `dev.impl-s${slotId}`, sessionName: `dev-impl-s${slotId}@r`, nodeId: `node-${slotId}`, phase: "live", adopted: false,
    nodeExists: true, openRows: 1, heldMessages: 0, idleSince: null, cause: "working", ...overrides,
  });
  const st = (slots: SeatPoolSlotView[], pending: SeatPoolState["pending"], overrides: Partial<SeatPoolState> = {}): SeatPoolState => ({
    model: { rigId: "rig-1", rigName: "r", podNamespace: "dev", memberId: "impl", logicalId: "dev.impl", nodeId: "model", sessionName: MODEL },
    modelCause: "working", restoring: false, slots, adoptable: [], lastScaleAt: null, demand: null, pending, ...overrides,
  });
  const row = (qitemId: string, waitedSeconds = 10, tags = [TAG], destination = MODEL) => ({ qitemId, destination, waitingSince: ago(waitedSeconds), tags });
  const owned = (sp: SeatPoolSpec, state: SeatPoolState) => [...forkSeatPoolOwnedRows(sp, state, 60, NOW_MS)].sort();

  it("every tagged row to the model with a working live seat; none under drain, restoring or with no model", () => {
    const rows = [row("q-tagged"), row("q-late", 400), row("q-untagged", 10, ["outra"]), row("q-other", 10, [TAG], "dev-other@r")];
    expect(owned(ownedSpec(), st([seat(1)], rows))).toEqual(["q-late", "q-tagged"]);
    expect(owned(ownedSpec({ dispatch_tag: null }), st([seat(1)], rows))).toEqual(["q-late", "q-tagged", "q-untagged"]);
    expect(owned(ownedSpec({ drain: true }), st([seat(1)], rows))).toEqual([]);
    expect(owned(ownedSpec(), st([seat(1)], rows, { restoring: true }))).toEqual([]);
    expect(owned(ownedSpec(), st([seat(1)], rows, { model: null }))).toEqual([]);
  });

  it("none with no serving seat: a slot whose node is gone, a stopped or limited seat, a seat being added or draining, one above max", () => {
    const rows = [row("q-1")];
    for (const ghost of [
      seat(1, { nodeExists: false, cause: "idle" }),
      seat(1, { cause: "stopped" }),
      seat(1, { cause: "usage_limit" }),
      seat(1, { phase: "adding" }),
      seat(1, { phase: "draining" }),
    ]) {
      expect(owned(ownedSpec(), st([ghost], rows)), `${ghost.phase}/${ghost.cause}`).toEqual([]);
    }
    expect(owned(ownedSpec({ max: 0 }), st([seat(1)], rows))).toEqual([]);
    expect(owned(ownedSpec({ max: 1 }), st([seat(1), seat(2)], rows))).toEqual(["q-1"]);
    // a seat out of usage takes the place under max, so the other one is over it and leaves once free, whatever their
    // numbers; a stopped one is reaped (seatPoolReapable) and takes none
    expect(owned(ownedSpec({ max: 1 }), st([seat(2), seat(1, { cause: "usage_limit" })], rows))).toEqual([]);
    expect(owned(ownedSpec({ max: 1 }), st([seat(2, { cause: "usage_limit" }), seat(1)], rows))).toEqual([]);
    expect(owned(ownedSpec({ max: 1 }), st([seat(2), seat(1, { cause: "stopped" })], rows))).toEqual(["q-1"]);
    expect(owned(ownedSpec({ max: 1 }), st([seat(2, { cause: "stopped" }), seat(1)], rows))).toEqual(["q-1"]);
  });

  it("above max, the seats the pool retains (T-035776) don't serve and the others do, whatever their slot numbers", () => {
    const rows = [row("q-1")];
    const free = (slotId: number, idleSeconds: number, overrides: Partial<SeatPoolSlotView> = {}) =>
      seat(slotId, { openRows: 0, idleSince: ago(idleSeconds), cause: "idle", ...overrides });
    // slot 1 retained, then draining: slot 2, still working, is the seat that serves
    expect(owned(ownedSpec({ max: 1 }), st([free(1, 3600), seat(2)], rows))).toEqual(["q-1"]);
    expect(owned(ownedSpec({ max: 1 }), st([seat(1, { phase: "draining" }), seat(2)], rows))).toEqual(["q-1"]);
    // the only seat in usage is the one retained: nothing serves
    expect(owned(ownedSpec({ max: 1 }), st([free(1, 3600), seat(2, { cause: "usage_limit" })], rows))).toEqual([]);
    // an adopted seat is never retained, so it serves
    expect(owned(ownedSpec({ max: 1 }), st([seat(1, { adopted: true }), seat(2, { cause: "usage_limit" })], rows))).toEqual(["q-1"]);
  });

  it("the rows the last reminder named are the model's for that wait: a row it left out, and one whose wait started after it, are the pool's", () => {
    const rows = [row("q-named", 200), row("q-left-out", 200), row("q-back", 20)];
    const reminded = { at: NOW_MS - 100_000, obligations: ["q-named", "q-back"] };
    expect([...forkSeatPoolOwnedRows(ownedSpec(), st([seat(1)], rows), 60, NOW_MS, reminded)].sort()).toEqual(["q-back", "q-left-out"]);
    expect(owned(ownedSpec(), st([seat(1)], rows))).toEqual(["q-back", "q-left-out", "q-named"]);
  });

  it("a seat starting takes room under max, as in the plan: the live seat it puts over max doesn't serve", () => {
    const rows = [row("q-1")];
    for (const phase of ["adding", "added"] as const) {
      expect(owned(ownedSpec({ max: 1 }), st([seat(1), seat(2, { phase })], rows))).toEqual([]);
      expect(owned(ownedSpec({ max: 2 }), st([seat(1), seat(2, { phase })], rows))).toEqual(["q-1"]);
    }
  });

  it("past its window the pool holds every row for 5 evaluations, or one cooldown_s if longer, free seat or not; one whose wait can't be read is never owned", () => {
    const free = seat(2, { openRows: 0, idleSince: ago(3600), cause: "idle" });
    // window 60 + 60 s, hold max(5 * 60, 0) = 300 s: owned until 420 s
    const rows = [row("q-gone", 420), row("q-held", 419), row("q-young", 30), { ...row("q-bad"), waitingSince: "not a time" }];
    expect(owned(ownedSpec(), st([seat(1), free], rows))).toEqual(["q-held", "q-young"]);
    expect(owned(ownedSpec({ cooldown_s: 600 }), st([seat(1)], [row("q-1", 719), row("q-2", 720)]))).toEqual(["q-1"]);
  });
});
