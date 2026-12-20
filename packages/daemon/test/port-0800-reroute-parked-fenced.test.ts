// T-035222 (port 0.8.0, F1): a parked row fenced by a queue transfer is refused by rerouteParked (qitem_fenced) and
// left as it is, and the fork seat pool's forced drain treats that refusal as a row that moved on, never move_failed;
// ARQUITETURA §1 D11 (and §3, the fenced-row risk).
//
// Built as the neighbours are: the fence as queue-transfer-fence-wake.test.ts writes it (a relinquished ledger record
// and its queue_transfer_relinquished row), and the forced pass at a drain's deadline as the "F3 v3" block of
// fork-seat-pool-executor.test.ts drives it (the real executor, the real queue through forkSeatPoolQueueEffects, the
// terminal side faked). No tmux, no network, no HOME.
import { describe, it, expect, beforeEach, afterEach } from "vitest";
import type Database from "better-sqlite3";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository, QueueRepositoryError } from "../src/domain/queue-repository.js";
import {
  ForkSeatPoolExecutor,
  forkSeatPoolQueueEffects,
  ForkSeatPoolSlots,
  forkSeatSessionName,
  type ForkSeatPoolEffectResult,
  type ForkSeatPoolEffects,
  type ForkSeatPoolSlot,
} from "../src/domain/fork-seat-pool-executor.js";
import {
  parseSeatPoolSpec,
  type SeatPoolModel,
  type SeatPoolSpec,
  type SeatPoolState,
} from "../src/domain/policies/fork-seat-pool.js";
import { cloneAllMigrationsTestDb } from "./helpers/test-db-template.js";

const JOB = "pool-job";
const MODEL: SeatPoolModel = {
  rigId: "rig-1", rigName: "r", podNamespace: "dev", memberId: "impl", logicalId: "dev.impl", nodeId: "model-node", sessionName: "dev-impl@r",
};
const SLOT_LOGICAL = "dev.impl-s1";
const SEAT = forkSeatSessionName(SLOT_LOGICAL, "r");
const T0 = Date.parse("2026-12-20T04:00:00.000Z");
const DEADLINE_S = 60;

let db: Database.Database;
let repo: QueueRepository;

beforeEach(() => {
  db = cloneAllMigrationsTestDb();
  // No person registry from the real HOME: the reroute asks whether a gate is a person (isPersonAddress).
  repo = new QueueRepository(db, new EventBus(db), { validateRig: () => true, loadHumanRegistry: () => ({ ok: true, entities: [] }) });
  repo.attachOutbox(new OutboxHandler(db));
});
afterEach(() => { db.close(); });

/** Relinquishes a row to another host, as a queue transfer does: the row keeps its state here, behind the fence. */
function fence(qitemId: string): void {
  db.prepare(`INSERT INTO queue_transfer_ledger (record_id, side, kind, transfer_id, archive_digest, origin_host_id,
    origin_minted_at, destination_host_id, authorization_digest, mapping_digest, actor, recorded_at)
    VALUES (?, 'origin', 'relinquished', 'xfer-1', 'digest', 'origin', 'minted', 'target', 'auth', 'map', 'operator', '1')`)
    .run(`rel-${qitemId}`);
  db.prepare(`INSERT INTO queue_transfer_relinquished (qitem_id, record_id, archive_digest, destination_host_id, source_state)
    VALUES (?, ?, 'digest', 'target', 'blocked')`).run(qitemId, `rel-${qitemId}`);
}

/** A row the seat parked on an outside gate (nothing on this host would wake it). */
async function parkedAtSeat(): Promise<string> {
  const row = await repo.create({ sourceSession: "lead@r", destinationSession: SEAT, body: "work", nudge: false });
  repo.update({ qitemId: row.qitemId, actorSession: SEAT, state: "blocked", blockedOn: "external:ci" });
  return row.qitemId;
}

function refusal(fn: () => unknown): unknown {
  try { fn(); } catch (error) { return error; }
  throw new Error("expected a refusal, got none");
}

describe("T-035222 D11: rerouteParked refuses a row fenced by a queue transfer", () => {
  it("throws qitem_fenced and leaves the fenced row's destination, state, gate and history as they were; an unfenced twin still moves", async () => {
    const fenced = await parkedAtSeat();
    const twin = await parkedAtSeat();
    fence(fenced);
    expect(repo.transferFence(fenced)).toBeTruthy();
    const before = repo.getById(fenced)!;
    const transitionsBefore = repo.listTransitions(fenced).length;

    const error = refusal(() => repo.rerouteParked(fenced, MODEL.sessionName, `drain:${SEAT}`, { expectDestination: SEAT }));

    expect(error).toBeInstanceOf(QueueRepositoryError);
    expect((error as QueueRepositoryError).code).toBe("qitem_fenced");
    const after = repo.getById(fenced)!;
    expect(after).toMatchObject({ destinationSession: SEAT, state: "blocked", blockedOn: "external:ci" });
    expect(after.chainOfRecord ?? []).toEqual(before.chainOfRecord ?? []);
    expect(after.resolution ?? null).toBe(before.resolution ?? null);
    expect(repo.listTransitions(fenced)).toHaveLength(transitionsBefore);

    // The control: the same park without a fence goes to the model (only the fence refuses it).
    const moved = repo.rerouteParked(twin, MODEL.sessionName, `drain:${SEAT}`, { expectDestination: SEAT });
    expect(moved.item.destinationSession).toBe(MODEL.sessionName);
  });
});

describe("T-035222 D11: the forced drain of a seat holding a fenced, parked row", () => {
  // The fake removal succeeds so the pass can be read to its end. In the daemon, the node still holds the fenced row,
  // so its removal refuses with active_qitems and the seat is left as remove_failed until the transfer reconciles: that
  // is the accepted effect of D11 (fork-seat-pool-executor.ts, the comment on ROW_MOVED_ON), not asserted here.
  it("moves nothing, records no move_failed, and goes on to the seat's removal with the row left behind its fence", async () => {
    const fenced = await parkedAtSeat();
    fence(fenced);

    const slots = new ForkSeatPoolSlots(db);
    const slot = slots.insert({ poolJobId: JOB, logicalId: SLOT_LOGICAL, nodeId: "node-1", phase: "live", intent: null, opId: "op-1", at: new Date(T0).toISOString() });
    const parsed = parseSeatPoolSpec({ max: 3, cwd_template: "/work/{rig}/{slot}", idle_grace_s: 0, cooldown_s: 0, drain: true, drain_deadline_s: DEADLINE_S });
    if (!("spec" in parsed)) throw new Error(parsed.problem.message);
    const jobSpec: SeatPoolSpec = parsed.spec;

    let clock = T0;
    let session: "running" | "stopped" = "running";
    let nodeExists = true;
    const calls: string[] = [];
    const moves: Array<{ qitemId: string; state: string | undefined; result: ForkSeatPoolEffectResult }> = [];
    const history: Array<{ failed: boolean; reason: string; notes: Record<string, unknown> }> = [];
    const unexpected = (what: string): ForkSeatPoolEffectResult => ({ ok: false, code: "unexpected", error: `${what} is not part of this case` });

    const queueEffects = forkSeatPoolQueueEffects({ queueRepo: repo, escalationOwner: () => ({ owner: "lead@r", reason: "routed" }) });
    const effects: ForkSeatPoolEffects = {
      ...queueEffects,
      moveRow: (input) => {
        const result = queueEffects.moveRow(input);
        moves.push({ qitemId: input.qitemId, state: input.state, result });
        return result;
      },
      addSlot: async () => unexpected("add"),
      operationNodeId: () => null,
      launchSlot: async () => unexpected("launch"),
      sessionRunning: () => session === "running",
      lifecycle: async (_nodeId, fn) => fn(),
      stopPrecondition: (nodeId) => ({ nodeId, sessionId: "sess-1" }),
      stopSlot: async ({ sessionName }) => { calls.push(`stop ${sessionName}`); session = "stopped"; return { ok: true }; },
      removeSlot: async () => { calls.push("remove"); nodeExists = false; return { ok: true }; },
      runCommand: async () => ({ exitCode: 0, stdout: "" }),
      cleanSlot: async () => ({ ok: true }),
      relaunchSeat: async () => unexpected("relaunch"),
    };
    const readState = (): SeatPoolState => ({
      model: MODEL,
      restoring: false,
      modelCause: "working",
      slots: slots.listOpen(JOB).map((s: ForkSeatPoolSlot) => ({
        slotId: s.slotId, logicalId: s.logicalId, sessionName: forkSeatSessionName(s.logicalId, "r"), nodeId: s.nodeId,
        phase: s.phase as "live", adopted: s.opId === null, nodeExists, openRows: 1, heldMessages: 0, idleSince: null,
        cause: session === "running" ? "working" : "stopped",
      })),
      adoptable: [],
      pending: [],
      demand: null,
      lastScaleAt: slots.lastScaleAt(JOB),
    });
    const executor = new ForkSeatPoolExecutor({
      slots,
      readJob: () => ({ active: true, targetSession: MODEL.sessionName, spec: jobSpec }),
      readState,
      effects,
      record: (_jobId, entry) => { history.push(entry); },
      now: () => new Date(clock),
    });
    const run = async () => {
      expect(executor.submit(JOB, [])).toBe(true);
      await executor.settled(JOB);
    };

    // The drain starts (one run), and the next run is past its deadline: the forced pass.
    await run();
    expect(history.at(-1)).toMatchObject({ reason: "seat_pool_drain_started" });
    clock = T0 + (DEADLINE_S + 1) * 1000;
    await run();

    // The pass did try the fenced row, as a parked one, and the queue refused it as fenced.
    expect(moves).toEqual([{ qitemId: fenced, state: "blocked", result: expect.objectContaining({ ok: false, code: "qitem_fenced" }) }]);
    // Refused as a row that moved on: no move_failed, nothing failed, nothing counted as moved, and the pass reached the removal.
    expect(JSON.stringify(history)).not.toContain("move_failed");
    expect(history.filter((h) => h.failed)).toEqual([]);
    const expired = history.filter((h) => h.reason === "seat_pool_drain_expired");
    expect(expired).toHaveLength(1);
    expect(expired[0]!.notes).toMatchObject({ left: [], moved: [] });
    expect(calls).toEqual([`stop ${SEAT}`, "remove"]);
    expect(slots.get(slot.slotId)?.retiredAt).not.toBeNull();
    // The row is the other host's work: still here, still blocked at the seat, on the same gate, behind its fence.
    expect(repo.getById(fenced)).toMatchObject({ destinationSession: SEAT, state: "blocked", blockedOn: "external:ci" });
    expect(repo.transferFence(fenced)).toBeTruthy();
  });
});
