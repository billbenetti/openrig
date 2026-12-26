import { describe, it, expect, afterEach, vi } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { readClaudeSelfReportEvidence } from "../src/adapters/claude-code-adapter.js";
import { createDb } from "../src/db/connection.js";
import { migrate } from "../src/db/migrate.js";
import { AgentActivityStore } from "../src/domain/agent-activity-store.js";
import { EventBus } from "../src/domain/event-bus.js";
import { runReadJob } from "../src/domain/read-off-loop-jobs.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import { seatAccountHome } from "../src/domain/seat-runtime-home.js";
import { SessionRegistry } from "../src/domain/session-registry.js";
import { migrationsForFullTestDb } from "./helpers/test-app.js";

describe("daemon read caches", () => {
  const dirs: string[] = [];
  const tmp = () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "read-caches-"));
    dirs.push(dir);
    return dir;
  };
  afterEach(() => {
    vi.restoreAllMocks();
    for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
  });

  it("shares one scan of the sessions folder between seats, and reads it again after its short life", () => {
    const sessionsDir = tmp();
    const write = (status: string) => fs.writeFileSync(path.join(sessionsDir, "1.json"),
      JSON.stringify({ name: "a@r", status, statusUpdatedAt: 1 }));
    const read = () => readClaudeSelfReportEvidence({ sessionsDir, sessionName: "a@r", seatNodeId: "n" })?.activity;
    let now = 1_000_000;
    vi.spyOn(Date, "now").mockImplementation(() => now);
    write("busy");
    expect(read()).toBe("working");
    write("idle");
    now += 499;
    expect(read()).toBe("working");
    now += 1;
    expect(read()).toBe("idle-at-prompt");
  });

  it("does not remember that the account-home column is missing", () => {
    const db = createDb();
    db.exec("CREATE TABLE nodes (id TEXT, runtime TEXT)");
    db.exec("INSERT INTO nodes VALUES ('n', 'claude-code')");
    expect(seatAccountHome(db, "n", "claude-code")).toBeUndefined();
    db.exec("ALTER TABLE nodes ADD COLUMN account_home TEXT");
    db.exec("UPDATE nodes SET account_home = '/homes/a'");
    expect(seatAccountHome(db, "n", "claude-code")).toBe("/homes/a");
    db.close();
  });

  it("keeps the worker's hook windows between ps jobs until the daemon reports an event rewrite", () => {
    const file = path.join(tmp(), "d.sqlite");
    const db = createDb(file);
    migrate(db, migrationsForFullTestDb);
    const sessions = new SessionRegistry(db);
    const rigs = new RigRepository(db);
    const node = rigs.addNode(rigs.createRig("r").id, "dev.qa", { runtime: "claude-code" });
    const sessionName = "dev-qa@r";
    sessions.updateStatus(sessions.registerSession(node.id, sessionName).id, "running");
    sessions.updateBinding(node.id, { tmuxSession: sessionName, attachmentType: "tmux" });
    const generation = sessions.currentOccupantTenure(node.id)!.generationUuid;
    new AgentActivityStore({ db, eventBus: new EventBus(db) }).recordHookEvent({
      runtime: "claude-code", sessionName, hookEvent: "UserPromptSubmit", generation, occurredAt: new Date().toISOString(),
    });
    const ps = (eventRewrites: number) => JSON.stringify(runReadJob(file, "psBase", {
      filter: undefined, now: null, periodicSnapshotActive: false, hookFreshnessMs: 600_000, eventRewrites,
    }));
    expect(ps(0)).toContain("UserPromptSubmit");
    db.prepare("UPDATE events SET payload = json_set(payload, '$.activity.rawEvent', 'Erased') WHERE type = 'agent.activity'").run();
    expect(ps(0)).not.toContain("Erased");
    expect(ps(1)).toContain("Erased");
    db.close();
  });
});
