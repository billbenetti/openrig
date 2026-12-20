// The event-snapshot drain never deletes the snapshot an in-flight restore or launch reads again by id (T-035090 FD3,
// "o restore em voo sem perder snapshot"). The four holds (holdForRestore, counted per attempt and seen by every
// repository on the same database):
//   (1) the original-only resume route holds its selected snapshot from the start of the exclusive body to the response;
//   (2) RestoreOrchestrator.restore() holds it from the call, through the pool settlement wait and the lease re-entry;
//   (3) launchNodeTargets holds an explicit snapshotId (and the one it selects) through the lease wait and re-entry;
//   (4) daemon start's unattended restore holds its attempt's snapshot while the attempt's entry lives.
// Each case runs the drain until quiet, awaited, inside the window where only the hold under test keeps S, always with a
// fake clock and an injected decode, so no step is cut by real time and the drain provably ran to the end: S (held, and
// condemned by the upstream policy) stays, S' (condemned, not held) goes, and once the attempt answers the next drain
// deletes S. Each control turns off only the hold under test and shows S lost there.
// Real SQLite, the real repository, orchestrator, route and drain; terminals, providers and leases are fixtures.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import Database from "better-sqlite3";
import { createFullTestDb, createTestApp } from "./helpers/test-app.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { SessionRegistry } from "../src/domain/session-registry.js";
import { EventBus } from "../src/domain/event-bus.js";
import { CheckpointStore } from "../src/domain/checkpoint-store.js";
import { SnapshotCapture } from "../src/domain/snapshot-capture.js";
import { NodeLauncher } from "../src/domain/node-launcher.js";
import { RestoreOrchestrator } from "../src/domain/restore-orchestrator.js";
import { restoreExistingRigUnattended } from "../src/domain/existing-rig-restore.js";
import { EVENT_SNAPSHOT_KEEP, SnapshotRepository, decodeStoredSnapshotData } from "../src/domain/snapshot-repository.js";
import { drainEventSnapshotsUntilQuiet } from "../src/domain/event-snapshot-retention.js";
import { ClaudeResumeAdapter } from "../src/adapters/claude-resume.js";
import type { CodexResumeAdapter } from "../src/adapters/codex-resume.js";
import type { TmuxAdapter } from "../src/adapters/tmux.js";
import { deriveSessionName } from "../src/domain/session-name.js";

// The route's current-native identity reader. Off (`enabled` false) it is the real one; on, it answers as the startup
// original-resume tests script it, and awaits `afterResolve` before answering: the window after the launch returned and
// before the route reads its snapshot again (beforeNative).
const live = vi.hoisted(() => ({
  enabled: false, original: false, afterResolve: undefined as (() => Promise<void>) | undefined,
}));
vi.mock("../src/domain/expected-conversation.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/domain/expected-conversation.js")>();
  return {
    ...actual,
    resolveExpectedConversation: vi.fn(async (...args: Parameters<typeof actual.resolveExpectedConversation>) => {
      if (!live.enabled) return actual.resolveExpectedConversation(...args);
      if (!live.original) throw new Error("The exact current native identity is unavailable");
      await live.afterResolve?.();
      return { assertCurrent() {}, generation: "fixture-generation", pane: "%1" };
    }),
  };
});

/** The kind S and S' are kept by: an event kind with no periodic-carry rule of its own. */
const KIND = "runtime-switch";
const stamp = (hoursAgo: number) => new Date(Date.now() - hoursAgo * 3_600_000).toISOString().replace("T", " ").slice(0, 19);
const exists = (db: Database.Database, id: string) => db.prepare("SELECT 1 FROM snapshots WHERE id = ?").get(id) !== undefined;
const idsOfKind = (db: Database.Database, rigId: string) =>
  (db.prepare("SELECT id FROM snapshots WHERE rig_id = ? AND kind = ? ORDER BY id").all(rigId, KIND) as Array<{ id: string }>)
    .map((row) => row.id);

/** Turns `snapshotId` into S: a KIND row 100 h old, behind EVENT_SNAPSHOT_KEEP newer copies of its own data (so it is
 *  neither among the newest ten nor the newest usable, and every node's comeback stop is the newest copy), with no
 *  attempt basis naming it. S' is one more copy, 200 h old. */
function condemnedPair(db: Database.Database, rigId: string, snapshotId: string) {
  const { data } = db.prepare("SELECT data FROM snapshots WHERE id = ?").get(snapshotId) as { data: string };
  db.prepare("UPDATE snapshots SET kind = ?, created_at = ? WHERE id = ?").run(KIND, stamp(100), snapshotId);
  const insert = db.prepare("INSERT INTO snapshots (id, rig_id, kind, data, created_at) VALUES (?, ?, ?, ?, ?)");
  const sPrime = `${rigId}-condemned-other`;
  insert.run(sPrime, rigId, KIND, data, stamp(200));
  const kept = Array.from({ length: EVENT_SNAPSHOT_KEEP }, (_, i) => {
    const id = `${rigId}-kept-${String(i).padStart(2, "0")}`;
    insert.run(id, rigId, KIND, data, stamp(50 - i));
    return id;
  });
  return { s: snapshotId, sPrime, kept, newest: kept[kept.length - 1]! };
}

/** What the upstream prune (the oracle, which reads no holds) deletes of KIND for the rig, on a copy of the database. */
function upstreamDeletes(db: Database.Database, rigId: string): string[] {
  const copy = new Database(db.serialize());
  try {
    const before = idsOfKind(copy, rigId);
    new SnapshotRepository(copy).pruneSnapshotsByKindKeepingUsable(rigId, KIND, EVENT_SNAPSHOT_KEEP);
    const after = new Set(idsOfKind(copy, rigId));
    return before.filter((id) => !after.has(id)).sort();
  } finally { copy.close(); }
}

type DrainRun = { deleted: string[]; quiet: boolean; errors: string[] };

/** The drain until quiet, with a fake clock (20 ms per decode, 1 ms per deleted id) and the decode and the DELETE
 *  injected; `deleted` is every id its DELETE got, in order. */
function drainer(db: Database.Database, repo: () => SnapshotRepository) {
  let clock = 0;
  return async (): Promise<DrainRun> => {
    const deleted: string[] = [];
    const run = await drainEventSnapshotsUntilQuiet(db, {
      snapshotRepo: repo(),
      log: () => {},
      now: () => clock,
      decode: (json) => { clock += 20; return decodeStoredSnapshotData(json); },
      deleteIds: (target, ids) => {
        clock += ids.length;
        deleted.push(...ids);
        return ids.reduce((n, id) => n + target.prepare("DELETE FROM snapshots WHERE id = ?").run(id).changes, 0);
      },
    });
    return { deleted, quiet: run.quiet, errors: run.steps.flatMap((step) => step.error === undefined ? [] : [step.error]) };
  };
}

/** A counted hold replaced by a Set (the shape the counter exists to avoid): a re-entry's release drops the outer hold. */
function holdsInASet(repo: SnapshotRepository): void {
  const held = new Set<string>();
  repo.holdForRestore = (id: string) => {
    held.add(id);
    let released = false;
    return () => { if (!released) { released = true; held.delete(id); } };
  };
  repo.isHeldForRestore = (id: string) => held.has(id);
}

describe("the event-snapshot drain and a restore in flight: the orchestrator and the boot restore", () => {
  let db: Database.Database;
  let rigRepo: RigRepository;
  let sessionRegistry: SessionRegistry;
  let eventBus: EventBus;
  let snapshotRepo: SnapshotRepository;
  let checkpointStore: CheckpointStore;
  let snapshotCapture: SnapshotCapture;
  let drain: () => Promise<DrainRun>;

  beforeEach(() => {
    db = createFullTestDb();
    rigRepo = new RigRepository(db);
    sessionRegistry = new SessionRegistry(db);
    eventBus = new EventBus(db);
    snapshotRepo = new SnapshotRepository(db);
    checkpointStore = new CheckpointStore(db);
    snapshotCapture = new SnapshotCapture({ db, rigRepo, sessionRegistry, eventBus, snapshotRepo, checkpointStore });
    drain = drainer(db, () => snapshotRepo);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    db.close();
  });

  /** A rig whose seats each have one running session (with a resume token when given, as restore-orchestrator.test.ts
   *  seeds its post-crash restores), captured once and turned into S, S' and the ten newer copies. */
  function seedRig(name: string, nodes: Array<{ logicalId: string; runtime: string; resume?: { type: string; token: string } }>) {
    const rig = rigRepo.createRig(name);
    const added = nodes.map((spec) => {
      const node = rigRepo.addNode(rig.id, spec.logicalId, { role: "worker", runtime: spec.runtime });
      const session = sessionRegistry.registerSession(node.id, `${spec.logicalId.replace(".", "-")}@${name}`);
      if (spec.resume) {
        db.prepare("UPDATE sessions SET resume_type = ?, resume_token = ?, restore_policy = 'resume_if_possible' WHERE id = ?")
          .run(spec.resume.type, spec.resume.token, session.id);
      }
      sessionRegistry.updateStatus(session.id, "running");
      return node;
    });
    const captured = snapshotCapture.captureSnapshot(rig.id, KIND);
    const pair = condemnedPair(db, rig.id, captured.id);
    // Both are condemned by the upstream policy in this state, and nothing else of the kind is.
    expect(upstreamDeletes(db, rig.id)).toEqual([pair.s, pair.sPrime].sort());
    return { rig, nodes: added, ...pair };
  }

  function orchestratorWith(tmux: TmuxAdapter, extra: { awaitSeatPoolSettlements?: (rigId: string) => Promise<void> } = {}) {
    const nodeLauncher = new NodeLauncher({ db, rigRepo, sessionRegistry, eventBus, tmuxAdapter: tmux });
    return new RestoreOrchestrator({
      db, rigRepo, sessionRegistry, eventBus, snapshotRepo, snapshotCapture, checkpointStore, nodeLauncher, tmuxAdapter: tmux,
      claudeResume: { canResume: vi.fn((type: string | null) => type === "claude_name" || type === "claude_id"),
        resume: vi.fn(async () => ({ ok: true as const })) } as unknown as ClaudeResumeAdapter,
      codexResume: { canResume: vi.fn((type: string | null) => type === "codex_id" || type === "codex_last"),
        resume: vi.fn(async () => ({ ok: true as const })) } as unknown as CodexResumeAdapter,
      ...extra,
    });
  }

  /** No terminal is alive: a restore of a rig whose sessions the database still calls running goes on (post-crash). */
  function deadTmux(): TmuxAdapter {
    return {
      createSession: vi.fn(async () => ({ ok: true as const })),
      killSession: vi.fn(async () => ({ ok: true as const })),
      sendText: vi.fn(async () => ({ ok: true as const })),
      sendKeys: vi.fn(async () => ({ ok: true as const })),
      getPaneCommand: vi.fn(async () => "claude"),
      getPanePid: vi.fn(async () => 1234),
      capturePaneContent: vi.fn(async () => ""),
      listSessions: async () => [],
      listWindows: async () => [],
      listPanes: async () => [{ id: "%1", index: 0, cwd: "/", width: 80, height: 24, active: true }],
      hasSession: async () => false,
    } as unknown as TmuxAdapter;
  }

  /** The seat's terminal is alive, behind a fake delivery guard whose lease wait runs `windows.beforeInner` before the
   *  leased re-entry and `windows.afterInner` after the re-entry (and its own finally) returned, before the lease hands
   *  the result back to the outer call. A restore that gets past its re-read stops at rig_not_stopped; a launch reports
   *  the seat as already running. */
  function guardedOrchestrator(windows: { beforeInner?: () => Promise<void>; afterInner?: () => Promise<void> }) {
    let inside = 0;
    const leases: string[][] = [];
    const tmux = {
      createSession: vi.fn(async () => ({ ok: true as const })),
      killSession: vi.fn(async () => ({ ok: true as const })),
      sendText: vi.fn(async () => ({ ok: true as const })),
      sendKeys: vi.fn(async () => ({ ok: true as const })),
      getPaneCommand: vi.fn(async () => "claude"),
      getPanePid: vi.fn(async () => 1234),
      capturePaneContent: vi.fn(async () => ""),
      listSessions: async () => [],
      listWindows: async () => [],
      listPanes: async () => [],
      hasSession: async () => true,
      probeSession: async () => ({ state: "present" as const }),
      deliveryGuard: {
        ownsLifecycle: () => inside > 0,
        ownsCustody: () => inside > 0,
        checkInput: () => {},
        rebindLifecycle: () => {},
        lifecycle: async <T>(ids: string[], fn: () => Promise<T>): Promise<T> => {
          leases.push(ids);
          await windows.beforeInner?.();
          inside++;
          try {
            const result = await fn();
            await windows.afterInner?.();
            return result;
          } finally { inside--; }
        },
      },
    } as unknown as TmuxAdapter;
    return { orchestrator: orchestratorWith(tmux), leases };
  }

  type Window = DrainRun & { sStays: boolean; sPrimeStays: boolean };
  const look = async (s: string, sPrime: string): Promise<Window> => {
    const run = await drain();
    return { ...run, sStays: exists(db, s), sPrimeStays: exists(db, sPrime) };
  };

  describe("holdForRestore is counted per attempt", () => {
    it("two holds of one id: releasing one (twice: it is idempotent) keeps it held, in every repository; the last release frees it", async () => {
      const { s, sPrime } = seedRig("count", [{ logicalId: "worker", runtime: "claude-code" }]);
      const first = snapshotRepo.holdForRestore(s);
      const second = new SnapshotRepository(db).holdForRestore(s);
      first();
      first();
      expect(snapshotRepo.isHeldForRestore(s)).toBe(true);
      expect(new SnapshotRepository(db).isHeldForRestore(s)).toBe(true);
      expect(await drain()).toEqual({ deleted: [sPrime], quiet: true, errors: [] });
      expect(exists(db, s)).toBe(true);
      second();
      expect(snapshotRepo.isHeldForRestore(s)).toBe(false);
      expect(new SnapshotRepository(db).isHeldForRestore(s)).toBe(false);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });
  });

  describe("(ii) restore(), with the drain in the pool settlement wait", () => {
    // The post-crash shape restore-orchestrator.test.ts restores ok: dead terminals, sessions the database calls running,
    // each with its own resumable conversation.
    const crashRig = () => seedRig("crash-rig", [
      { logicalId: "dev.impl", runtime: "claude-code", resume: { type: "claude_id", token: "conv-impl" } },
      { logicalId: "dev.qa", runtime: "claude-code", resume: { type: "claude_id", token: "conv-qa" } },
    ]);

    it("restores ok, S stays until it returns and S' goes in that wait; the next drain deletes S", async () => {
      const { rig, s, sPrime } = crashRig();
      const windows: Window[] = [];
      const settled: string[] = [];
      const orchestrator = orchestratorWith(deadTmux(), { awaitSeatPoolSettlements: async (rigId) => {
        settled.push(rigId);
        windows.push(await look(s, sPrime));
      } });
      const result = await orchestrator.restore(s);
      expect(settled).toEqual([rig.id]);
      expect(windows).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false }]);
      expect(result.ok ? result.result.nodes.map((node) => node.logicalId).sort() : result).toEqual(["dev.impl", "dev.qa"]);
      expect(exists(db, s)).toBe(true);
      expect(snapshotRepo.isHeldForRestore(s)).toBe(false);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });

    it("control: without the hold, the drain in that wait deletes S and the restore's re-read finds no snapshot", async () => {
      const { s, sPrime } = crashRig();
      snapshotRepo.holdForRestore = () => () => {};
      const windows: Window[] = [];
      const orchestrator = orchestratorWith(deadTmux(), { awaitSeatPoolSettlements: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.restore(s);
      expect(windows).toEqual([{ deleted: [sPrime, s], quiet: true, errors: [], sStays: false, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "snapshot_not_found" });
    });
  });

  describe("(iii) restore() re-entered through the delivery guard's lease", () => {
    const liveRig = (name: string) => seedRig(name, [{ logicalId: "worker", runtime: "claude-code" }]);

    it("(a) in the lease wait, before the inner restore: S stays, S' goes, the inner re-read finds S; the next drain deletes S", async () => {
      const { s, sPrime } = liveRig("reentry-a");
      const windows: Window[] = [];
      const { orchestrator, leases } = guardedOrchestrator({ beforeInner: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.restore(s);
      expect(leases).toHaveLength(1);
      expect(windows).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "rig_not_stopped" });
      expect(exists(db, s)).toBe(true);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });

    it("(b) after the inner restore and its finally returned, before the lease returns: the outer hold still keeps S", async () => {
      const { s, sPrime } = liveRig("reentry-b");
      const windows: Window[] = [];
      const { orchestrator, leases } = guardedOrchestrator({ afterInner: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.restore(s);
      expect(leases).toHaveLength(1);
      expect(windows).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "rig_not_stopped" });
      expect(exists(db, s)).toBe(true);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });

    it("control (a): a hold without the await in its try is released at the first await, and S is deleted in the lease wait", async () => {
      const { s, sPrime } = liveRig("reentry-no-await");
      const windows: Window[] = [];
      const { orchestrator } = guardedOrchestrator({ beforeInner: async () => { windows.push(await look(s, sPrime)); } });
      const restoreHeld = (orchestrator as unknown as { restoreHeld: RestoreOrchestrator["restore"] }).restoreHeld.bind(orchestrator);
      // The same hold, but the body's promise is returned unawaited: the finally runs before the body's first await ends.
      orchestrator.restore = ((snapshotId: string, opts?: Parameters<RestoreOrchestrator["restore"]>[1]) => {
        const release = snapshotRepo.holdForRestore(snapshotId);
        try { return restoreHeld(snapshotId, opts); } finally { release(); }
      }) as RestoreOrchestrator["restore"];
      const result = await orchestrator.restore(s);
      expect(windows).toEqual([{ deleted: [sPrime, s], quiet: true, errors: [], sStays: false, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "snapshot_not_found" });
    });

    it("control (b): holds in a Set, the inner release drops the outer hold, and S is deleted before the lease returns", async () => {
      const { s, sPrime } = liveRig("reentry-set");
      holdsInASet(snapshotRepo);
      const windows: Window[] = [];
      const { orchestrator } = guardedOrchestrator({ afterInner: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.restore(s);
      expect(windows).toEqual([{ deleted: [sPrime, s], quiet: true, errors: [], sStays: false, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "rig_not_stopped" });
    });

    it("with holds in a Set, the lease wait (a) is still covered: the Set only fails after a re-entry released", async () => {
      const { s, sPrime } = liveRig("reentry-set-a");
      holdsInASet(snapshotRepo);
      const windows: Window[] = [];
      const { orchestrator } = guardedOrchestrator({ beforeInner: async () => { windows.push(await look(s, sPrime)); } });
      expect(await orchestrator.restore(s)).toMatchObject({ ok: false, code: "rig_not_stopped" });
      expect(windows).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false }]);
    });
  });

  describe("(iv) launchNodeTargets with an explicit snapshotId (launchNodeSubset, as rig launch --snapshot-id)", () => {
    it("the drain in the lease wait keeps S and deletes S'; the leased re-read finds S; the next drain deletes S", async () => {
      const { rig, nodes, s, sPrime } = seedRig("launch-subset", [{ logicalId: "worker", runtime: "claude-code" }]);
      const windows: Window[] = [];
      const { orchestrator, leases } = guardedOrchestrator({ beforeInner: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.launchNodeSubset(rig.id, ["worker"], { snapshotId: s });
      expect(leases).toEqual([[nodes[0]!.id]]);
      expect(windows).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: true, launched: [], alreadyRunning: [{ nodeId: nodes[0]!.id, logicalId: "worker" }] });
      expect(exists(db, s)).toBe(true);
      expect(snapshotRepo.isHeldForRestore(s)).toBe(false);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });

    it("control: without the hold, the drain in the lease wait deletes S and the leased re-read says snapshot_not_found", async () => {
      const { rig, s, sPrime } = seedRig("launch-subset-off", [{ logicalId: "worker", runtime: "claude-code" }]);
      snapshotRepo.holdForRestore = () => () => {};
      const windows: Window[] = [];
      const { orchestrator } = guardedOrchestrator({ beforeInner: async () => { windows.push(await look(s, sPrime)); } });
      const result = await orchestrator.launchNodeSubset(rig.id, ["worker"], { snapshotId: s });
      expect(windows).toEqual([{ deleted: [sPrime, s], quiet: true, errors: [], sStays: false, sPrimeStays: false }]);
      expect(result).toMatchObject({ ok: false, code: "snapshot_not_found" });
    });
  });

  describe("(4) daemon start's unattended restore holds its attempt's snapshot while the attempt's entry lives", () => {
    /** The interrupted-attempt door names the attempt's snapshot exactly. */
    const naming = (snapshotId: string) => ({ attemptId: 1, snapshotId, seats: [] });

    it("held after the attempt returns (the overrides read it again by id); released when a newer attempt of the rig replaces it", async () => {
      const { rig, s, sPrime, newest } = seedRig("boot-hold", [{ logicalId: "worker", runtime: "claude-code" }]);
      // Without an orchestrator the attempt returns right after choosing its snapshot; its entry stays.
      const deps = { rigRepo, snapshotRepo, snapshotCapture };
      expect(await restoreExistingRigUnattended(deps, rig.id, () => true, naming(s))).toEqual({ errors: ["Restore orchestrator not available"] });
      expect(snapshotRepo.isHeldForRestore(s)).toBe(true);
      expect(await drain()).toEqual({ deleted: [sPrime], quiet: true, errors: [] });
      expect(exists(db, s)).toBe(true);

      expect(await restoreExistingRigUnattended(deps, rig.id, () => true, naming(newest))).toEqual({ errors: ["Restore orchestrator not available"] });
      expect(snapshotRepo.isHeldForRestore(s)).toBe(false);
      expect(snapshotRepo.isHeldForRestore(newest)).toBe(true);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
      expect(exists(db, newest)).toBe(true);
    });

    it("held while the attempt runs; released when the attempt rejects", async () => {
      const { rig, s, sPrime } = seedRig("boot-reject", [{ logicalId: "worker", runtime: "claude-code" }]);
      const during: Array<Window & { held: boolean }> = [];
      const restoreOrchestrator = { restore: vi.fn(async () => {
        const held = snapshotRepo.isHeldForRestore(s);
        during.push({ ...await look(s, sPrime), held });
        throw new Error("fixture restore rejected");
      }) } as unknown as RestoreOrchestrator;
      await expect(restoreExistingRigUnattended({ rigRepo, snapshotRepo, snapshotCapture, restoreOrchestrator }, rig.id, () => true, naming(s)))
        .rejects.toThrow("fixture restore rejected");
      expect(during).toEqual([{ deleted: [sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false, held: true }]);
      expect(snapshotRepo.isHeldForRestore(s)).toBe(false);
      expect(await drain()).toEqual({ deleted: [s], quiet: true, errors: [] });
    });
  });
});

// Real SQLite, snapshot and history selection, the route's ownership checks; the runtime launch and the current-native
// observation are scripted, as in startup-original-resume.test.ts.
describe("(i) the original-only resume route and the event-snapshot drain", () => {
  let db: ReturnType<typeof createFullTestDb>;
  let setup: ReturnType<typeof createTestApp>;
  const token = "banked-private-native-original";

  beforeEach(() => {
    live.enabled = true; live.original = false; live.afterResolve = undefined;
    db = createFullTestDb();
    setup = createTestApp(db, { listProcesses: async () => [
      { pid: 1234, ppid: 1, command: "zsh" },
      { pid: 1235, ppid: 1234, command: `claude --resume ${token}` },
    ], appDeps: { terminalBearerToken: "terminal-test-token" } });
    setup.tmuxAdapter.probeSession = vi.fn(async () => ({ state: "absent" as const }));
    setup.tmuxAdapter.listPanes = vi.fn(async () => [{ id: "%1", index: 0, cwd: "/", width: 80, height: 24, active: true }]);
    setup.tmuxAdapter.getPanePid = vi.fn(async () => 1234);
    setup.tmuxAdapter.getPaneCommand = vi.fn(async () => "claude");
  });

  afterEach(() => {
    live.enabled = false; live.original = false; live.afterResolve = undefined;
    vi.restoreAllMocks();
    db.close();
  });

  const request = (path: string, body?: unknown) => setup.app.request(path, {
    method: body === undefined ? "GET" : "POST", headers: { authorization: "Bearer terminal-test-token", "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });

  /** The startup original-resume fixture, with its retained snapshot turned into S behind ten newer copies, and S'. */
  function fixture() {
    const rig = setup.rigRepo.createRig("original-resume");
    const oldCwd = mkdtempSync(join(tmpdir(), "original-snapshot-cwd-"));
    const node = setup.rigRepo.addNode(rig.id, "lead", { runtime: "claude-code", model: "old-model", cwd: oldCwd });
    const sibling = setup.rigRepo.addNode(rig.id, "unselected", { runtime: "claude-code" });
    const source = setup.sessionRegistry.registerSession(node.id, deriveSessionName(rig.name, node.logicalId));
    setup.sessionRegistry.updateStatus(source.id, "running");
    setup.sessionRegistry.updateBinding(node.id, { tmuxSession: source.sessionName, tmuxPane: "%1" });
    db.prepare("UPDATE sessions SET resume_type='claude_name',resume_token=? WHERE id=?").run(token, source.id);
    const other = setup.sessionRegistry.registerSession(sibling.id, "unselected@original-resume");
    setup.sessionRegistry.updateStatus(other.id, "exited");
    db.prepare("UPDATE nodes SET effort='low' WHERE id=?").run(node.id);
    const snapshot = setup.snapshotCapture.captureSnapshot(rig.id, "auto-pre-down");
    setup.sessionRegistry.updateStatus(source.id, "exited");
    setup.sessionRegistry.clearBinding(node.id);
    const currentCwd = mkdtempSync(join(tmpdir(), "original-cwd-"));
    db.prepare("UPDATE nodes SET model='current-model',effort='high',cwd=?,account_home='/fixture-current-account' WHERE id=?").run(currentCwd, node.id);
    const pair = condemnedPair(db, rig.id, snapshot.id);
    expect(upstreamDeletes(db, rig.id)).toEqual([pair.s, pair.sPrime].sort());
    const path = `/api/startup/${rig.id}/nodes/${node.id}/original`;
    const refs = { snapshotId: snapshot.id, historySessionId: source.id };
    const expectedOriginal = { nodeId: node.id, sessionName: source.sessionName, runtime: "claude-code", nativeId: token };
    return { rig, node, source, path, refs, expectedOriginal, ...pair };
  }

  async function review(f: ReturnType<typeof fixture>) {
    const r = await request(f.path + `?snapshotId=${f.refs.snapshotId}&historySessionId=${f.refs.historySessionId}`);
    expect(r.status).toBe(200);
    return await r.json() as { revision: string };
  }

  /** Scripts the native resume and runs the drain, once, in the identity read that follows the launch's return (the
   *  launch's own hold has ended there; only the route's holds S). Returns the window and the launch and hold records. */
  function drainAfterLaunch(f: ReturnType<typeof fixture>) {
    const drain = drainer(db, () => setup.snapshotRepo);
    const state = { launchStarted: false, launchReturned: false, window: null as Window | null };
    const launch = setup.restoreOrchestrator.launchSingleNode.bind(setup.restoreOrchestrator);
    vi.spyOn(setup.restoreOrchestrator, "launchSingleNode").mockImplementation(async (...args) => {
      state.launchStarted = true;
      try { return await launch(...args); } finally { state.launchReturned = true; }
    });
    vi.spyOn(ClaudeResumeAdapter.prototype, "resume").mockImplementation(async () => { live.original = true; return { ok: true }; });
    live.afterResolve = async () => {
      if (!state.launchReturned || state.window) return;
      const run = await drain();
      state.window = { ...run, sStays: exists(db, f.s), sPrimeStays: exists(db, f.sPrime) };
    };
    return { drain, state };
  }

  type Window = DrainRun & { sStays: boolean; sPrimeStays: boolean };

  it("resumes ok: the drain between the launch's return and the route's re-read keeps S and deletes S'; the next drain deletes S", async () => {
    const f = fixture();
    const b = await review(f);
    const { drain, state } = drainAfterLaunch(f);
    const args = { action: "resume", ...f.refs, revision: b.revision, operationId: randomUUID(), expectedOriginal: f.expectedOriginal };
    const r = await request(f.path, args);
    const out = await r.json() as Record<string, unknown>;
    expect(state.window).toEqual({ deleted: [f.sPrime], quiet: true, errors: [], sStays: true, sPrimeStays: false });
    expect(out).toMatchObject({ ok: true, code: "resumed", operationId: args.operationId });
    expect(r.status).toBe(200);
    // Answered: S was in the table until the response, and nothing holds it any more.
    expect(exists(db, f.s)).toBe(true);
    expect(setup.snapshotRepo.isHeldForRestore(f.s)).toBe(false);
    expect(await drain()).toEqual({ deleted: [f.s], quiet: true, errors: [] });
  });

  it("control: with only the route's hold off (the launch's and the restore's intact), that drain deletes S and the resume is unconfirmed", async () => {
    const f = fixture();
    const b = await review(f);
    const { state } = drainAfterLaunch(f);
    const real = SnapshotRepository.prototype.holdForRestore;
    const skipped: string[] = [];
    const taken: string[] = [];
    // The route's hold is the only one taken before the launch starts.
    setup.snapshotRepo.holdForRestore = function (this: SnapshotRepository, id: string) {
      if (!state.launchStarted) { skipped.push(id); return () => {}; }
      taken.push(id);
      return real.call(setup.snapshotRepo, id);
    };
    const r = await request(f.path, { action: "resume", ...f.refs, revision: b.revision, operationId: randomUUID(), expectedOriginal: f.expectedOriginal });
    expect(skipped).toEqual([f.s]);
    expect(taken).toContain(f.s);
    expect(state.window).toEqual({ deleted: [f.sPrime, f.s], quiet: true, errors: [], sStays: false, sPrimeStays: false });
    expect(r.status).toBe(409);
    expect(await r.json()).toMatchObject({ ok: false, partial: true, code: "resume_unconfirmed" });
  });
});
