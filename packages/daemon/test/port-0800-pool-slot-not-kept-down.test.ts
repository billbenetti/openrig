// T-035222 (port 0.8.0, F1): o slot do fork-seat-pool preparado com launch:false e ainda não lançado não pode ficar
// "kept down" pelo #4334 (migrations 206/207, seat_stops_before_start / seats_started), ARQUITETURA §3 (D3) e FATIAS §F1.
//
// The pool adds a slot without launching it (startup.ts addSlot: addMemberToPod with launch: false), runs prepare_cmd,
// and only then launches it. While it waits (a usage-limit hold, a drain turned on), the drain's forced pass can stop it
// (forceOut -> effects.stopSlot with expected { nodeId, sessionId: null }). A person's stop of a seat that never started
// is recorded and keeps the seat down through restore, rig up and keep_alive; the pool's own stop must record nothing,
// as the upstream seat pool's does (recordBeforeFirstStart: false, see checked-seat-stop.test.ts).

import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import type Database from "better-sqlite3";
import { createFullTestDb, createTestApp } from "./helpers/test-app.js";
import { outboxEntriesSchema } from "../src/db/migrations/027_outbox_entries.js";
import { seatDeliveryGuardSchema } from "../src/db/migrations/087_seat_delivery_guard.js";
import { SeatDeliveryGuard, resolveGuardTarget } from "../src/domain/seat-delivery-guard.js";
import { SeatLifecycleService } from "../src/domain/seat-lifecycle-service.js";
import { getNodeInventory } from "../src/domain/node-inventory.js";
import { neverStarted, seatsStoppedBeforeStart, stopBeforeStart } from "../src/domain/seat-stop-before-start.js";
import { forkSeatSessionName } from "../src/domain/fork-seat-pool-executor.js";

describe("T-035222: a fork-seat-pool slot added without launch is never kept down", () => {
  let db: Database.Database;
  let setup: ReturnType<typeof createTestApp>;
  let stops: SeatLifecycleService;

  beforeEach(() => {
    db = createFullTestDb();
    db.exec(outboxEntriesSchema.sql);
    db.exec(seatDeliveryGuardSchema.sql);
    setup = createTestApp(db);
    // The daemon's checked stop needs the delivery guard, as startup.ts gives the tmux adapter one.
    setup.tmuxAdapter.deliveryGuard = new SeatDeliveryGuard(db, (name) => resolveGuardTarget(db, name));
    // As startup.ts builds forkSeatPoolStops.
    stops = new SeatLifecycleService({ db, rigRepo: setup.rigRepo, sessionRegistry: setup.sessionRegistry,
      eventBus: setup.eventBus, tmuxAdapter: setup.tmuxAdapter, nodeLauncher: setup.nodeLauncher });
  });
  afterEach(() => db.close());

  /** A rig with the model seat (infra.server) and a slot the pool added with launch: false, as startup.ts's addSlot. */
  async function slotAddedWithoutLaunch() {
    const rig = setup.rigRepo.createRig("test-rig");
    const expanded = await setup.rigExpansionService.expand({ rigId: rig.id, pod: {
      id: "infra", label: "Infrastructure",
      members: [{ id: "server", runtime: "terminal", agentRef: "builtin:terminal", profile: "none", cwd: "/tmp" }],
      edges: [],
    } });
    expect(expanded.ok).toBe(true);
    const added = await setup.podInstantiator.addMemberToPod(rig.id, "infra",
      { id: "server-s1", runtime: "terminal", agent_ref: "builtin:terminal", profile: "none", cwd: "/tmp" }, ".", { launch: false });
    expect(added).toMatchObject({ ok: true, result: { node: { logicalId: "infra.server-s1", status: "materialized" } } });
    if (!added.ok) throw new Error("add failed");
    const nodeId = added.result.node.nodeId;
    return { rigId: rig.id, nodeId, sessionName: forkSeatSessionName("infra.server-s1", "test-rig") };
  }
  const keptDownRows = () => (db.prepare("SELECT COUNT(*) AS n FROM seat_stops_before_start").get() as { n: number }).n;
  const entryOf = (rigId: string, nodeId: string) => getNodeInventory(db, rigId).find((node) => node.nodeId === nodeId)!;
  const precondition = (sessionName: string) => {
    const read = stops.stopPrecondition(sessionName);
    if (!("contract" in read)) throw new Error(read.message);
    return read.expected;
  };
  /** The fork pool's stopSlot effect as it must be wired: the pool's own stop records no stop before a first start. */
  const poolStopSlot = (sessionName: string, expected?: unknown) => stops.stopSeat({ seatRef: sessionName, reason: "seat-pool drain",
    operator: null, ...(expected !== undefined ? { expected } : {}), recordBeforeFirstStart: false });

  it("the add without launch leaves the slot never started and not kept down", async () => {
    const { rigId, nodeId } = await slotAddedWithoutLaunch();
    expect(setup.sessionRegistry.getSessionsForRig(rigId).filter((s) => s.nodeId === nodeId)).toEqual([]);
    expect(neverStarted(db, nodeId)).toBe(true);
    expect(keptDownRows()).toBe(0);
    expect(stopBeforeStart(db, nodeId)).toBeNull();
    expect([...seatsStoppedBeforeStart(db, [nodeId])]).toEqual([]);
    const entry = entryOf(rigId, nodeId);
    expect(entry.intentionallyStopped).toBe(false);
    expect(entry.stoppedBeforeFirstStart).toBeUndefined();
  });

  it("the pool's stop of the unlaunched slot (forceOut's checked stop, and unchecked) records nothing; a person's stop would", async () => {
    const { rigId, nodeId, sessionName } = await slotAddedWithoutLaunch();
    const expected = precondition(sessionName);
    // forceOut reads effects.stopPrecondition(nodeId): no session yet.
    expect(expected).toEqual({ nodeId, sessionId: null });

    // Refused as no_session, which the executor counts as stopped (STOPPED_CODES) and goes on to the removal.
    expect(await poolStopSlot(sessionName, expected)).toMatchObject({ ok: false, code: "no_session" });
    expect(await poolStopSlot(sessionName)).toMatchObject({ ok: false, code: "no_session" });
    expect(keptDownRows()).toBe(0);
    expect(stopBeforeStart(db, nodeId)).toBeNull();
    const entry = entryOf(rigId, nodeId);
    expect(entry.intentionallyStopped).toBe(false);
    expect(entry.stoppedBeforeFirstStart).toBeUndefined();
    expect(setup.tmuxAdapter.killSession).not.toHaveBeenCalled();

    // Control: the same slot stopped by a person is recorded and shown kept down, so the reads above can see a record.
    expect(await stops.stopSeat({ seatRef: sessionName, reason: "later", operator: "person@external", expected: precondition(sessionName) }))
      .toMatchObject({ ok: true, beforeFirstStart: true });
    expect(keptDownRows()).toBe(1);
    expect(entryOf(rigId, nodeId)).toMatchObject({ intentionallyStopped: true, stoppedBeforeFirstStart: { reason: "later", operator: "person@external" } });
  });

  it("the daemon wires the fork pool's stopSlot with recordBeforeFirstStart: false (startup.ts)", () => {
    const src = readFileSync(fileURLToPath(new URL("../src/startup.ts", import.meta.url)), "utf-8");
    const start = src.indexOf("stopSlot: async ({ sessionName, expected }) => {");
    expect(start, "startup.ts has the fork pool's stopSlot effect").toBeGreaterThanOrEqual(0);
    expect(src.indexOf("stopSlot: async ({ sessionName, expected }) => {", start + 1), "once").toBe(-1);
    const end = src.indexOf("removeSlot:", start);
    expect(end).toBeGreaterThan(start);
    const block = src.slice(start, end);
    expect(block).toContain("forkSeatPoolStops.stopSeat(");
    expect(block).toMatch(/recordBeforeFirstStart:\s*false/);
  });
});
