// T-035776 (DECISAO-pool-acima-do-max-20261220, L1 to L5): a pool above its max (live + starting > spec.max) keeps its
// surplus free seats out of the dispatch, so they reach idle_grace_s and leave by the normal drain.
import { describe, it, expect, beforeEach, afterEach } from "vitest";
import type Database from "better-sqlite3";
import { createFullTestDb } from "./helpers/test-app.js";
import { ForkSeatPoolExecutor, ForkSeatPoolSlots, type ForkSeatPoolEffects } from "../src/domain/fork-seat-pool-executor.js";
import {
  parseSeatPoolSpec,
  planSeatPool,
  seatPoolMayTakeRetained,
  seatPoolRetained,
  SEAT_POOL_RETAINED_URGENT_WAIT_SECONDS,
  type SeatPoolIntent,
  type SeatPoolPendingRow,
  type SeatPoolSlotView,
  type SeatPoolSpec,
  type SeatPoolState,
} from "../src/domain/policies/fork-seat-pool.js";

const NOW = Date.parse("2026-12-20T20:00:00.000Z");
const ago = (seconds: number) => new Date(NOW - seconds * 1000).toISOString();
const SAMPLE_MAX_AGE = 120_000;
const MODEL_SESSION = "dev-impl@r";

function spec(overrides: Record<string, unknown> = {}): SeatPoolSpec {
  const parsed = parseSeatPoolSpec({ max: 2, cwd_template: "/work/{rig}/{slot}", cooldown_s: 60, idle_grace_s: 600, ...overrides });
  if (!("spec" in parsed)) throw new Error(parsed.problem.message);
  return parsed.spec;
}

let nextSlot = 1;
/** A live, free seat the pool added, idle for `idleSeconds` (inside the 600 s grace by default, so it is not drained). */
function slot(idleSeconds: number, overrides: Partial<SeatPoolSlotView> = {}): SeatPoolSlotView {
  const slotId = overrides.slotId ?? nextSlot++;
  return {
    slotId, logicalId: `dev.impl-s${slotId}`, sessionName: `dev-impl-s${slotId}@r`, nodeId: `node-${slotId}`, phase: "live", adopted: false,
    nodeExists: true, openRows: 0, heldMessages: 0, idleSince: ago(idleSeconds), cause: "idle", ...overrides,
  };
}
const working = (overrides: Partial<SeatPoolSlotView> = {}) => slot(0, { openRows: 1, idleSince: null, cause: "working", ...overrides });

let nextRow = 1;
/** A pending row to the model, with `priority`, waiting (and pending) for `ageSeconds`: past dispatch_after_s. */
function row(priority: string | null, ageSeconds = 120, overrides: Partial<SeatPoolPendingRow> = {}): SeatPoolPendingRow {
  return {
    qitemId: `q-${nextRow++}`, destination: MODEL_SESSION, waitingSince: ago(ageSeconds), pendingSince: ago(ageSeconds), tags: [], priority,
    ...overrides,
  };
}

function state(slots: SeatPoolSlotView[], pending: SeatPoolPendingRow[]): SeatPoolState {
  return {
    model: { rigId: "rig-1", rigName: "r", podNamespace: "dev", memberId: "impl", logicalId: "dev.impl", nodeId: "model", sessionName: MODEL_SESSION },
    modelCause: "working", restoring: false, slots, adoptable: [], pending, demand: null, lastScaleAt: null,
  };
}

const plan = (s: SeatPoolSpec, st: SeatPoolState) => planSeatPool(s, st, NOW, SAMPLE_MAX_AGE);
const dispatches = (intents: SeatPoolIntent[]) => intents.filter((i) => i.kind === "dispatch");

beforeEach(() => { nextSlot = 1; nextRow = 1; });

describe("planSeatPool above max: which seats are retained (L1)", () => {
  it("over = 1: the free seat idle longest is retained, and a routine row goes to a seat that is not", () => {
    const oldest = slot(500);
    const newer = slot(100);
    const busy = working();
    // live 3, max 2: over = 1. Without the rule the row went to `oldest`, the first free seat in live order.
    const result = plan(spec(), state([oldest, newer, busy], [row("routine")]));
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: "q-1", from: MODEL_SESSION, slotId: newer.slotId }]);
    expect(result.retained).toEqual([oldest.slotId]);
    expect(result.over).toBe(1);
  });

  it("the retained seat takes no movable row: neither the dispatch_tag row nor the B1 fallback of a row a free seat refused", () => {
    const only = slot(500);
    const s = spec({ dispatch_tag: "pool" });
    // live 3 (one free, two working), max 2: over = 1, and the pool can't grow (no room), so B1 would hand the refused
    // row to the seat that refused it.
    const tagged = row("routine", 120, { tags: ["pool"] });
    const refused = row("routine", 120, { tags: ["pool"], refusedBy: [only.sessionName] });
    const result = plan(s, state([only, working(), working()], [tagged, refused]));
    expect(dispatches(result.intents)).toEqual([]);
    expect(result.retained).toEqual([only.slotId]);
  });

  it("an adopted seat and one whose release was refused lately are never retained; at most `over` seats are", () => {
    const adopted = slot(3000, { adopted: true });
    const refusedRelease = slot(2000, { releaseRefusedUntilMs: NOW + 60_000 });
    const a = slot(900);
    const b = slot(800);
    const c = slot(100);
    // live 5, max 3: over = 2. The two candidates idle longest (a, b) are retained; c is not, nor the two skipped.
    const result = plan(spec({ max: 3 }), state([adopted, refusedRelease, a, b, c], []));
    expect(result.retained).toEqual([a.slotId, b.slotId]);
    expect(seatPoolRetained(spec({ max: 3 }), [adopted, refusedRelease, a, b, c], NOW, () => "free")).toEqual(new Set([a.slotId, b.slotId]));
  });

  it("a seat still starting counts in over", () => {
    const oldest = slot(500);
    const newer = slot(100);
    const starting = slot(0, { phase: "added", idleSince: null, nodeId: null, nodeExists: false });
    // live 2 + starting 1, max 2: over = 1.
    const result = plan(spec(), state([oldest, newer, starting], [row("routine")]));
    expect(result.retained).toEqual([oldest.slotId]);
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: "q-1", from: MODEL_SESSION, slotId: newer.slotId }]);
  });
});

describe("planSeatPool above max: what the rule leaves alone (L3)", () => {
  it("a seat with an open row, a held message or a busy process is never retained, and its own row stays its own", () => {
    const own = working();
    const held = slot(900, { heldMessages: 1 });
    const busyProcess = slot(900, { busyProcess: "suite-flock" });
    const free = slot(100);
    const s = spec({ max: 1, dispatch_to_parked: { max_wake_s: 3600, max_claim_age_s: 3600, busy_processes: ["suite-flock"] } });
    // live 4, max 1: over = 3, but only the free seat is a candidate.
    const continuity = row("routine", 120, { destination: own.sessionName });
    const result = plan(s, state([own, held, busyProcess, free], [continuity]));
    expect(result.retained).toEqual([free.slotId]);
    // The row addressed to the seat itself is never moved (continuity), as before the rule.
    expect(dispatches(result.intents)).toEqual([]);
  });

  it("a row still addressed to a seat the pool removed goes to a free seat as before, retained or not", () => {
    const only = slot(500);
    const stranded = row("routine", 120, { destination: "dev-impl-s99@r" });
    const result = plan(spec(), state([only, working(), working()], [stranded]));
    expect(result.retained).toEqual([only.slotId]);
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([
      { kind: "dispatch", qitemId: stranded.qitemId, from: "dev-impl-s99@r", slotId: only.slotId },
    ]);
  });
});

describe("planSeatPool above max: priority (L4)", () => {
  const urgentWait = SEAT_POOL_RETAINED_URGENT_WAIT_SECONDS;

  it("a critical row goes to a retained seat when no other seat takes it, marked overMax", () => {
    const only = slot(500);
    const critical = row("critical", 90);
    const result = plan(spec(), state([only, working(), working()], [critical]));
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([
      { kind: "dispatch", qitemId: critical.qitemId, from: MODEL_SESSION, slotId: only.slotId, overMax: true },
    ]);
  });

  it("a critical row still goes first to a seat that is not retained", () => {
    const oldest = slot(500);
    const newer = slot(100);
    const critical = row("critical", 90);
    const result = plan(spec(), state([oldest, newer, working()], [critical]));
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: critical.qitemId, from: MODEL_SESSION, slotId: newer.slotId }]);
  });

  it.each([
    ["urgent", urgentWait - 60, false],
    ["urgent", urgentWait, true],
    ["high", urgentWait + 60, true],
    ["HIGH", urgentWait - 1, false],
    ["routine", 7200, false],
    ["low", 7200, false],
    [null, 7200, false],
  ])("a %s row waiting %i s goes to the only (retained) seat: %s", (priority, ageSeconds, goes) => {
    const only = slot(500);
    const r = row(priority as string | null, ageSeconds as number);
    const result = plan(spec(), state([only, working(), working()], [r]));
    expect(dispatches(result.intents)).toEqual(goes
      ? [{ kind: "dispatch", qitemId: r.qitemId, from: MODEL_SESSION, slotId: only.slotId, overMax: true }]
      : []);
    expect(seatPoolMayTakeRetained(r, NOW)).toBe(goes);
  });

  it("an urgent row that waited 30 min goes to a seat that is not retained when one takes it", () => {
    const oldest = slot(500);
    const newer = slot(100);
    const urgent = row("urgent", urgentWait + 600);
    const result = plan(spec(), state([oldest, newer, working()], [urgent]));
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: urgent.qitemId, from: MODEL_SESSION, slotId: newer.slotId }]);
  });

  it("the wait is the row's pending age, not its latest reroute", () => {
    const only = slot(500);
    const rerouted = row("urgent", 90, { pendingSince: ago(urgentWait + 60) });
    expect(dispatches(plan(spec(), state([only, working(), working()], [rerouted])).intents)).toHaveLength(1);
  });
});

describe("planSeatPool above max: how it ends (L5)", () => {
  it("over = 0 turns the rule off in the same plan: the routine row goes to the first free seat, nothing retained", () => {
    const oldest = slot(500);
    const newer = slot(100);
    const result = plan(spec({ max: 3 }), state([oldest, newer, working()], [row("routine")]));
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: "q-1", from: MODEL_SESSION, slotId: oldest.slotId }]);
    expect(result.retained).toBeUndefined();
    expect(result.over).toBeUndefined();
  });

  it("a retained seat past idle_grace_s leaves by the normal drain, while the row goes to another seat", () => {
    const oldest = slot(700);
    const newer = slot(100);
    const result = plan(spec(), state([oldest, newer, working()], [row("routine")]));
    expect(result.retained).toEqual([oldest.slotId]);
    expect(result.intents).toContainEqual<SeatPoolIntent>({ kind: "drain", slotId: oldest.slotId, idleSince: oldest.idleSince });
    expect(dispatches(result.intents)).toEqual<SeatPoolIntent[]>([{ kind: "dispatch", qitemId: "q-1", from: MODEL_SESSION, slotId: newer.slotId }]);
  });

  it("under drain nothing is retained (the pool is going to 0 anyway)", () => {
    const result = plan(spec({ drain: true }), state([slot(500), slot(100), working()], [row("routine")]));
    expect(result.retained).toBeUndefined();
  });
});

describe("executor dispatch recheck above max", () => {
  let db: Database.Database;
  let moves: string[];
  let history: Array<{ failed: boolean; reason: string; notes: Record<string, unknown> }>;
  let current: { spec: SeatPoolSpec; state: SeatPoolState };
  let host: { cpuCount: number; load1: number | null; freeMemoryBytes: number };

  const effects = (): ForkSeatPoolEffects => new Proxy({} as ForkSeatPoolEffects, {
    get: (_target, key) => {
      if (key === "moveRow") return ({ qitemId, to }: { qitemId: string; to: string }) => { moves.push(`${qitemId} -> ${to}`); return { ok: true }; };
      if (key === "then") return undefined;
      return () => { throw new Error(`unexpected effect ${String(key)}`); };
    },
  });
  const makeExecutor = () => new ForkSeatPoolExecutor({
    slots: new ForkSeatPoolSlots(db),
    readJob: () => ({ active: true, targetSession: MODEL_SESSION, spec: current.spec }),
    readState: () => current.state,
    effects: effects(),
    record: (_jobId, entry) => { history.push(entry); },
    now: () => new Date(NOW),
    hostSample: () => host,
  });
  const dispatch = async (qitemId: string, slotId: number, extra: Partial<Extract<SeatPoolIntent, { kind: "dispatch" }>> = {}) => {
    const executor = makeExecutor();
    expect(executor.submit("pool-job", [{ kind: "dispatch", qitemId, from: MODEL_SESSION, slotId, ...extra }])).toBe(true);
    await executor.settled("pool-job");
  };

  beforeEach(() => { db = createFullTestDb(); moves = []; history = []; host = { cpuCount: 4, load1: 0.4, freeMemoryBytes: 1e10 }; });
  afterEach(() => db.close());

  it("refuses a routine row to a seat that is retained now (retained_over_max), even when the plan picked it", async () => {
    const oldest = slot(500);
    const newer = slot(100);
    const r = row("routine");
    current = { spec: spec(), state: state([oldest, newer, working()], [r]) };
    await dispatch(r.qitemId, oldest.slotId);
    expect(moves).toEqual([]);
    expect(history.at(-1)).toMatchObject({
      failed: false, reason: "seat_pool_dispatch_skipped", notes: { qitemId: r.qitemId, to: oldest.sessionName, code: "retained_over_max" },
    });
  });

  it("moves a critical row to a retained seat, and any row to a seat that is not retained", async () => {
    const oldest = slot(500);
    const newer = slot(100);
    const critical = row("critical");
    const routine = row("routine");
    current = { spec: spec(), state: state([oldest, newer, working()], [critical, routine]) };
    await dispatch(critical.qitemId, oldest.slotId, { overMax: true });
    await dispatch(routine.qitemId, newer.slotId);
    expect(moves).toEqual([`${critical.qitemId} -> ${oldest.sessionName}`, `${routine.qitemId} -> ${newer.sessionName}`]);
  });

  it("an urgent row that waited 30 min goes to a retained seat only while no seat that is not retained receives now", async () => {
    const oldest = slot(500);
    const newer = slot(100);
    const urgent = row("urgent", SEAT_POOL_RETAINED_URGENT_WAIT_SECONDS + 60);
    // A seat that is not retained (newer) became free since the plan: the urgent row waits for the next plan.
    current = { spec: spec(), state: state([oldest, newer, working()], [urgent]) };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([]);
    expect(history.at(-1)).toMatchObject({
      reason: "seat_pool_dispatch_skipped", notes: { code: "retained_over_max", priority: "urgent", receiver: newer.sessionName },
    });
    // With every other seat working, it goes to the retained seat, and the entry says so.
    current = { spec: spec(), state: state([oldest, working(), working()], [urgent]) };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([`${urgent.qitemId} -> ${oldest.sessionName}`]);
    expect(history.at(-1)).toMatchObject({ reason: "seat_pool_dispatched", notes: { overMax: true } });
  });

  it("a seat that refused the row is still the other receiver while B1 would give it the row (no seat starting)", async () => {
    const oldest = slot(500);
    const newer = slot(100);
    const urgent = row("urgent", SEAT_POOL_RETAINED_URGENT_WAIT_SECONDS + 60, { refusedBy: [newer.sessionName] });
    current = { spec: spec(), state: state([oldest, newer, working()], [urgent]) };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([]);
    expect(history.at(-1)).toMatchObject({ notes: { code: "retained_over_max", receiver: newer.sessionName } });
    // With a seat starting the plan never gives a refused row to the seat that refused it: the retained seat takes it.
    const starting = slot(0, { phase: "added", idleSince: null, nodeId: null, nodeExists: false });
    current = { spec: spec({ max: 3 }), state: state([oldest, newer, working(), starting], [urgent]) };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([`${urgent.qitemId} -> ${oldest.sessionName}`]);
  });

  it("a parked seat the host's load holds back is not the other receiver", async () => {
    const oldest = slot(500);
    const parkedSeat = slot(0, { openRows: 1, idleSince: null, cause: "idle", atPrompt: true });
    parkedSeat.parked = {
      qitemId: "p-1", blockedOn: "external:espera-p-1", timerIntervalS: 600, timerArmedLive: true, parkActor: parkedSeat.sessionName,
      parkedAt: ago(60), takenAt: ago(120),
    };
    const s = spec({ dispatch_to_parked: { max_wake_s: 3600, max_claim_age_s: 3600, parked_max_load_per_cpu_percent: 50 } });
    const urgent = row("urgent", SEAT_POOL_RETAINED_URGENT_WAIT_SECONDS + 60);
    // live 3, max 2: over = 1, and only `oldest` is free. At 10% load the parked seat receives: the row waits for it.
    current = { spec: s, state: state([oldest, parkedSeat, working()], [urgent]) };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([]);
    expect(history.at(-1)).toMatchObject({ notes: { code: "retained_over_max", receiver: parkedSeat.sessionName } });
    // At 100% the parked seat takes no row, so the retained one does.
    host = { cpuCount: 4, load1: 4, freeMemoryBytes: 1e10 };
    await dispatch(urgent.qitemId, oldest.slotId, { overMax: true });
    expect(moves).toEqual([`${urgent.qitemId} -> ${oldest.sessionName}`]);
  });

  it("with over = 0 the recheck refuses nothing", async () => {
    const oldest = slot(500);
    const r = row("routine");
    current = { spec: spec({ max: 3 }), state: state([oldest, slot(100), working()], [r]) };
    await dispatch(r.qitemId, oldest.slotId);
    expect(moves).toEqual([`${r.qitemId} -> ${oldest.sessionName}`]);
  });
});
