// T-035222 (port 0.8.0, F1): the upstream #4446 (aa639006d) lets a status-line sample carry only Claude's compaction
// figure (Claude Code 2.1.336+ counts `used_percentage` against the auto-compact window; without total_input_tokens the
// full-window figure is unknown). The fork's pool context gate (startup.ts contextUsage -> forkSeatPoolContextReading over
// readSidecarForNode, applied only on availability "known") reads the figure that predicts losing context, as the
// upstream's compaction readers do (compactionBasisPercentage, #4002/#4446): the compaction figure when the sample has
// one, else the full window. It is the number the Billverso's orchestration gate (portao._contexto) reads from the same
// sidecar, so context_limit_percent keeps its meaning across the port (Neon S1, ARQUITETURA §3 #4446).
//
// So a compaction-only sample is not dropped: at 85% it holds the slot (default limit 40). With the tokens, the
// compaction figure still decides: 12% of the window at 95% of compaction holds; 45% of the window at 30% frees.

import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type Database from "better-sqlite3";
import { createAllMigrationsTestDb } from "./helpers/test-db-template.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { PodRepository } from "../src/domain/pod-repository.js";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { WatchdogJobsRepository } from "../src/domain/watchdog-jobs-repository.js";
import { ContextUsageStore } from "../src/domain/context-usage-store.js";
import { readForkSeatPoolState, ForkSeatPoolSlots, forkSeatSessionName, forkSeatPoolContextReading } from "../src/domain/fork-seat-pool-executor.js";
import {
  parseSeatPoolSpec,
  planSeatPool,
  seatPoolCanReceive,
  seatPoolContextOver,
  type SeatPoolIntent,
  type SeatPoolSpec,
  type SeatPoolState,
} from "../src/domain/policies/fork-seat-pool.js";

const RIG = "fabrica";
const MODEL = "build-dev-1@fabrica";
const LEAD = "coordenacao-orquestrador-tech@fabrica";
const TAG = "tarefa-nova";
const T0 = Date.parse("2026-12-20T03:40:00.000Z");
const IDLE_SINCE = new Date(T0 - 7_200_000).toISOString();
const SAMPLED_AT = new Date(T0 - 30_000).toISOString();
const iso = (ms: number) => new Date(ms).toISOString();
const dispatches = (intents: SeatPoolIntent[]) => intents.filter((i): i is Extract<SeatPoolIntent, { kind: "dispatch" }> => i.kind === "dispatch");

/** A Claude status-line sample. `version` 2.1.336+ makes `used_percentage` the compaction figure (#4002/#4446). */
function claudeSample(session: string, opts: { version: string; usedPercentage: number; totalInputTokens?: number }) {
  return {
    claude_version: opts.version,
    context_window: {
      context_window_size: 1_000_000,
      used_percentage: opts.usedPercentage,
      remaining_percentage: 100 - opts.usedPercentage,
      ...(opts.totalInputTokens !== undefined ? { total_input_tokens: opts.totalInputTokens } : {}),
    },
    session_name: session,
    sampled_at: SAMPLED_AT,
  };
}

describe("T-035222 port 0.8.0: readSidecarForNode with a sample carrying only Claude's compaction figure (#4446)", () => {
  let home: string;
  let db: Database.Database;
  const SESSION = "build-dev-1-s24@fabrica";
  const write = (sample: Record<string, unknown>) => {
    mkdirSync(join(home, "state", "context-usage"), { recursive: true });
    writeFileSync(join(home, "state", "context-usage", `${SESSION}.json`), JSON.stringify(sample));
  };

  beforeEach(() => {
    home = mkdtempSync(join(tmpdir(), "port-0800-ctx-"));
    db = createAllMigrationsTestDb();
  });
  afterEach(() => {
    db.close();
    rmSync(home, { recursive: true, force: true });
  });

  it("compaction figure only: known, usedPercentage null, the figure in compactionUsedPercentage; with the tokens, usedPercentage is the full window; before 2.1.336 it is the sample's", () => {
    const store = new ContextUsageStore(db, { stateDir: home });

    write(claudeSample(SESSION, { version: "2.1.336", usedPercentage: 85 }));
    const compactionOnly = store.readSidecarForNode("node-s24", SESSION);
    expect(compactionOnly).toMatchObject({
      availability: "known", usedPercentage: null, remainingPercentage: null, compactionUsedPercentage: 85, sampledAt: SAMPLED_AT,
    });

    write(claudeSample(SESSION, { version: "2.1.340", usedPercentage: 85, totalInputTokens: 120_000 }));
    expect(store.readSidecarForNode("node-s24", SESSION)).toMatchObject({
      availability: "known", usedPercentage: 12, remainingPercentage: 88, compactionUsedPercentage: 85,
    });

    // control: an older Claude reports the full window in used_percentage, with no compaction figure
    write(claudeSample(SESSION, { version: "2.1.335", usedPercentage: 85 }));
    const older = store.readSidecarForNode("node-s24", SESSION);
    expect(older).toMatchObject({ availability: "known", usedPercentage: 85 });
    expect(older.compactionUsedPercentage ?? null).toBeNull();
  });
});

describe("T-035222 port 0.8.0: the pool's context gate reads the compaction basis (#4446, Neon S1)", () => {
  let home: string;
  let db: Database.Database;
  let rigRepo: RigRepository;
  let queue: QueueRepository;
  let outbox: OutboxHandler;
  let slots: ForkSeatPoolSlots;
  let store: ContextUsageStore;
  let rigId: string;
  let podId: string;
  let jobId: string;
  let spec: SeatPoolSpec;

  const addSeat = (logicalId: string) => {
    const node = rigRepo.addNode(rigId, logicalId, { runtime: "claude-code", cwd: "/tmp", podId });
    const session = forkSeatSessionName(logicalId, RIG);
    db.prepare("INSERT INTO sessions (id, node_id, session_name, status) VALUES (?, ?, ?, 'running')").run(`sess-${logicalId}`, node.id, session);
    return { session, nodeId: node.id };
  };

  /** A slot the pool added (with an Operation-Id), live and idle at its prompt. */
  const poolSeat = (logicalId: string) => {
    const seat = addSeat(logicalId);
    const slot = slots.insert({ poolJobId: jobId, logicalId, nodeId: seat.nodeId, phase: "live", intent: null, opId: `op-${logicalId}`, at: iso(T0 - 7_200_000) });
    return { ...seat, slotId: slot.slotId };
  };

  const writeSidecar = (session: string, sample: Record<string, unknown>) => {
    mkdirSync(join(home, "state", "context-usage"), { recursive: true });
    writeFileSync(join(home, "state", "context-usage", `${session}.json`), JSON.stringify(sample));
  };

  /** The reader as startup.ts builds it (contextUsage): the live occupant's sidecar through forkSeatPoolContextReading. */
  const readState = (): SeatPoolState => readForkSeatPoolState({
    db,
    slots,
    openRows: (sessionName) => queue.listOpenObligations(sessionName, 500),
    sessionAddresses: (sessionName) => [sessionName],
    heldMessages: (nodeId) => outbox.heldCount(nodeId),
    seatStopped: () => false,
    seatState: () => ({ activity: "idle-at-prompt", needsInput: { count: 0 }, backgroundWork: null, changedAt: IDLE_SINCE }) as never,
    restoring: () => false,
    demand: () => null,
    contextUsage: (nodeId, sessionName) => forkSeatPoolContextReading(store.readSidecarForNode(nodeId, sessionName)),
  }, { jobId, targetSession: MODEL, spec });

  beforeEach(async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(T0);
    home = mkdtempSync(join(tmpdir(), "port-0800-pool-"));
    db = createAllMigrationsTestDb();
    const bus = new EventBus(db);
    rigRepo = new RigRepository(db);
    rigId = rigRepo.createRig(RIG).id;
    podId = new PodRepository(db).createPod(rigId, "build", "Build").id;
    queue = new QueueRepository(db, bus);
    outbox = new OutboxHandler(db);
    queue.attachOutbox(outbox);
    slots = new ForkSeatPoolSlots(db);
    store = new ContextUsageStore(db, { stateDir: home });
    addSeat("build.dev-1");
    // context_limit_percent absent: the default 40.
    const context = { max: 1, min: 0, cooldown_s: 0, idle_grace_s: 86400, dispatch_after_s: 60, cwd_template: "/work/{rig}/{slot}", dispatch_tag: TAG };
    jobId = new WatchdogJobsRepository(db).register({
      policy: "fork-seat-pool", specYaml: JSON.stringify({ policy: "fork-seat-pool", target: { session: MODEL }, context }), targetSession: MODEL,
      intervalSeconds: 30, registeredBySession: LEAD,
    } as never).jobId;
    const parsed = parseSeatPoolSpec(context);
    if (!("spec" in parsed)) throw new Error(parsed.problem.message);
    spec = parsed.spec;
    // A row waiting at the model past dispatch_after_s.
    vi.setSystemTime(T0 - 120_000);
    await queue.create({ qitemId: "qitem-T-035222", sourceSession: LEAD, destinationSession: MODEL, body: "qitem-T-035222: work", tags: [TAG], nudge: false } as never);
    vi.setSystemTime(T0);
  });
  afterEach(() => {
    db.close();
    rmSync(home, { recursive: true, force: true });
    vi.useRealTimers();
  });

  it("a compaction-only sample at 85% holds the slot: the compaction figure is the reading, past the default limit 40", () => {
    const s24 = poolSeat("build.dev-1-s24");
    writeSidecar(s24.session, claudeSample(s24.session, { version: "2.1.336", usedPercentage: 85 }));
    const view = readState().slots.find((s) => s.sessionName === s24.session)!;
    expect(view.context).toEqual({ usedPercentage: 85, sampledAt: SAMPLED_AT });
    expect(seatPoolContextOver(spec, view, T0)).toBe(true);
    expect(seatPoolCanReceive(spec, view, T0)).toBeNull();
    expect(dispatches(planSeatPool(spec, readState(), T0, 120_000).intents)).toEqual([]);
  });

  it("with the tokens, the compaction figure still decides: 12% of the window at 95% of compaction holds, 45% at 30% takes the row", () => {
    const s24 = poolSeat("build.dev-1-s24");
    writeSidecar(s24.session, claudeSample(s24.session, { version: "2.1.336", usedPercentage: 95, totalInputTokens: 120_000 }));
    const over = readState().slots.find((s) => s.sessionName === s24.session)!;
    expect(over.context).toEqual({ usedPercentage: 95, sampledAt: SAMPLED_AT });
    expect(seatPoolContextOver(spec, over, T0)).toBe(true);
    expect(seatPoolCanReceive(spec, over, T0)).toBeNull();
    expect(dispatches(planSeatPool(spec, readState(), T0, 120_000).intents)).toEqual([]);
    // The full window past the limit, the compaction figure under it (synthetic, only to tell the two numbers apart):
    // the compaction figure frees the slot.
    writeSidecar(s24.session, claudeSample(s24.session, { version: "2.1.336", usedPercentage: 30, totalInputTokens: 450_000 }));
    const under = readState().slots.find((s) => s.sessionName === s24.session)!;
    expect(under.context).toEqual({ usedPercentage: 30, sampledAt: SAMPLED_AT });
    expect(seatPoolCanReceive(spec, under, T0)).toBe("free");
    expect(dispatches(planSeatPool(spec, readState(), T0, 120_000).intents)).toEqual([
      { kind: "dispatch", qitemId: "qitem-T-035222", from: MODEL, slotId: s24.slotId },
    ]);
  });

  it("before 2.1.336 the sample's own figure is the reading; an unknown sample gives none", () => {
    expect(forkSeatPoolContextReading({ availability: "known", usedPercentage: 45, compactionUsedPercentage: null, sampledAt: SAMPLED_AT }))
      .toEqual({ usedPercentage: 45, sampledAt: SAMPLED_AT });
    expect(forkSeatPoolContextReading({ availability: "unknown", usedPercentage: 45, compactionUsedPercentage: 85, sampledAt: SAMPLED_AT })).toBeNull();
    const s24 = poolSeat("build.dev-1-s24");
    writeSidecar(s24.session, claudeSample(s24.session, { version: "2.1.335", usedPercentage: 45 }));
    const view = readState().slots.find((s) => s.sessionName === s24.session)!;
    expect(view.context).toEqual({ usedPercentage: 45, sampledAt: SAMPLED_AT });
    expect(seatPoolCanReceive(spec, view, T0)).toBeNull();
  });
});
