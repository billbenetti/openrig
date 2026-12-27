// #5187 (T-035450): startup.ts hands the parked-owner reminder's `lastReminder` to the fork pool's reader. The rule is
// proved in fork-seat-pool-dispatch-window.test.ts on a window wired by hand; the reader's `lastReminder` has a default
// (no reminder), so a startup.ts that stopped passing it would still compile and bring the late escalation back. This runs
// the real createDaemon over a file database and asks the window it gave the reminder policy.
import { describe, it, expect, beforeAll, afterAll, vi } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createDaemon } from "../src/startup.js";
import type { ParkedOwnerConsumerDeps } from "../src/domain/policies/parked-owner-consumer.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { PodRepository } from "../src/domain/pod-repository.js";
import { SessionRegistry } from "../src/domain/session-registry.js";
import { EventBus } from "../src/domain/event-bus.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { WatchdogJobsRepository } from "../src/domain/watchdog-jobs-repository.js";
import { ForkSeatPoolSlots } from "../src/domain/fork-seat-pool-executor.js";

const given = vi.hoisted(() => ({ deps: null as unknown }));
vi.mock("../src/domain/policies/parked-owner-consumer.js", async (importOriginal) => {
  const real = await importOriginal<typeof import("../src/domain/policies/parked-owner-consumer.js")>();
  return {
    ...real,
    makeParkedOwnerConsumerPolicy: (deps: ParkedOwnerConsumerDeps) => {
      given.deps = deps;
      return real.makeParkedOwnerConsumerPolicy(deps);
    },
  };
});

const MODEL = "dev-impl@r";
const LEAD = "lead@r";
const TAG = "tarefa-nova";

let scratch: string;
const savedEnv: Record<string, string | undefined> = {};

beforeAll(() => {
  scratch = fs.mkdtempSync(path.join(os.tmpdir(), "reminder-wiring-"));
  for (const k of ["OPENRIG_HOME", "OPENRIG_DB", "OPENRIG_URL", "OPENRIG_PORT", "OPENRIG_NO_KERNEL", "TMUX_TMPDIR"]) {
    savedEnv[k] = process.env[k];
  }
  process.env.OPENRIG_HOME = path.join(scratch, "home");
  process.env.OPENRIG_DB = path.join(scratch, "stale.sqlite");
  process.env.TMUX_TMPDIR = path.join(scratch, "tmux");
  delete process.env.OPENRIG_URL;
  delete process.env.OPENRIG_PORT;
  process.env.OPENRIG_NO_KERNEL = "1";
});

afterAll(() => {
  for (const [k, v] of Object.entries(savedEnv)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  fs.rmSync(scratch, { recursive: true, force: true });
});

describe("fork seat pool: the daemon's own reminder window", () => {
  it("#5187: the window startup.ts composes gives the pool its tagged row, but not one the last reminder named.", async () => {
    const { db, eventLoopMonitor } = await createDaemon({
      cmuxFactory: async () => { throw Object.assign(new Error("no socket"), { code: "ENOENT" }); },
      tmuxExec: async () => "",
      dbPath: path.join(scratch, "daemon.sqlite"),
    });
    try {
      const rigs = new RigRepository(db);
      const rig = rigs.createRig("r");
      const podId = new PodRepository(db).createPod(rig.id, "dev", "Dev").id;
      const sessions = new SessionRegistry(db);
      const seat = (logicalId: string, session: string): string => {
        const node = rigs.addNode(rig.id, logicalId, { runtime: "claude-code", cwd: "/tmp", podId });
        sessions.updateStatus(sessions.registerSession(node.id, session).id, "running");
        return node.id;
      };
      seat("dev.impl", MODEL);
      // a full pool: its one seat serves, so the tagged row is the pool's until one cooldown_s past its window
      const { jobId } = new WatchdogJobsRepository(db).register({
        policy: "fork-seat-pool", targetSession: MODEL, intervalSeconds: 30, registeredBySession: LEAD,
        specYaml: JSON.stringify({
          policy: "fork-seat-pool", target: { session: MODEL },
          context: { min: 0, max: 1, cooldown_s: 3600, idle_grace_s: 86400, dispatch_after_s: 60, dispatch_tag: TAG, cwd_template: "/work/{rig}/{slot}" },
        }),
      } as never);
      new ForkSeatPoolSlots(db).insert({
        poolJobId: jobId, logicalId: "dev.impl-s1", nodeId: seat("dev.impl-s1", "dev-impl-s1@r"), phase: "live", intent: null, opId: "op-1",
        at: new Date(Date.now() - 7_200_000).toISOString(),
      });
      const queue = new QueueRepository(db, new EventBus(db), { resolveSessionAddresses: (name) => sessions.sessionAddresses(name) });
      const { qitemId } = await queue.create({ sourceSession: LEAD, destinationSession: MODEL, body: "work", tags: [TAG], nudge: false } as never);
      // 10 min old: past its dispatch window (90 s), inside the pool's hold
      db.prepare("UPDATE queue_items SET ts_created = ? WHERE qitem_id = ?").run(new Date(Date.now() - 600_000).toISOString(), qitemId);

      const window = (given.deps as ParkedOwnerConsumerDeps).rows.inPoolDispatchWindow!;
      expect([...window(MODEL, [qitemId], () => null)]).toEqual([qitemId]);
      expect([...window(MODEL, [qitemId], () => ({ at: Date.now() - 300_000, obligations: [qitemId] }))]).toEqual([]);
    } finally {
      eventLoopMonitor.stop();
      db.close();
    }
  });
});
