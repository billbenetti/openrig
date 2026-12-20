// T-035222 (port 0.8.0, F1): an arm a deliberate clear retired (#4353, migration 208, `rig queue clear-timer`) must not
// count as the current park's arm in any of the fork's park readers (currentParkArm, getCurrentParkStatus, the stuck
// sweep's binding/armedJobOf, the queue-wait-backoff ownPark, liveWatchdogAttachments), ARQUITETURA §3 (clear-timer-retired).
// The clear writes a same-state `blocked` transition and no new arm, so only the retirement row can end the arm.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type Database from "better-sqlite3";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { QueueWakeRepository } from "../src/domain/queue-wake-repository.js";
import {
  currentParkArm,
  currentParkArmSql,
  liveWatchdogAttachments,
  localQueueWakeSource,
} from "../src/domain/current-park-arm.js";
import { cloneAllMigrationsTestDb } from "./helpers/test-db-template.js";

const OWNER = "worker@rig";

describe("T-035222: an arm retired by clear-timer is not the current park's arm in any fork reader", () => {
  let db: Database.Database;
  let repo: QueueRepository;
  let wakeRepo: QueueWakeRepository;

  beforeEach(() => {
    db = cloneAllMigrationsTestDb();
    const bus = new EventBus(db);
    repo = new QueueRepository(db, bus);
    repo.attachOutbox(new OutboxHandler(db));
    repo.attachTransport({ async send() { return { ok: true, verified: true }; } });
    wakeRepo = new QueueWakeRepository(db, () => false);
  });
  afterEach(() => { db.close(); });

  async function item(): Promise<string> {
    const { qitemId } = await repo.create({ sourceSession: "orch@rig", destinationSession: OWNER, body: "work", summary: "waiting", nudge: false } as never);
    return qitemId;
  }
  const wakes = (qitemId: string) => db.prepare("SELECT * FROM queue_transition_wakes WHERE qitem_id = ? ORDER BY transition_id")
    .all(qitemId) as Array<{ transition_id: number; phase: string; wake_kind: string; wake_ref: string }>;
  const lastArm = (qitemId: string) => wakes(qitemId).filter((w) => w.phase === "armed").at(-1)!;
  async function parkedWithTimer(blockedOn: string): Promise<{ qitemId: string; jobId: string }> {
    const qitemId = await item();
    repo.update({ qitemId, actorSession: OWNER, state: "blocked", blockedOn, wakeAfterSeconds: 600, transitionNote: "continuation: resume on the event" });
    return { qitemId, jobId: lastArm(qitemId).wake_ref };
  }

  // The same SELECTs the stuck sweep (queue-stuck-sweep.ts binding and armedJobOf) and the queue-wait backoff
  // (queue-wait-backoff.ts ownPark) run, over the same local wake source and the same shared predicate.
  const src = () => localQueueWakeSource(db);
  const sweepBinding = (jobId: string) => (db.prepare(
    `SELECT w.qitem_id FROM ${src()} w WHERE w.wake_ref = ? AND ${currentParkArmSql(db, "w", src())}
      ORDER BY w.transition_id DESC LIMIT 1`,
  ).get(jobId) as { qitem_id: string } | undefined)?.qitem_id;
  const sweepArmedJobOf = (qitemId: string) => (db.prepare(
    `SELECT w.wake_ref FROM ${src()} w WHERE w.qitem_id = ? AND ${currentParkArmSql(db, "w", src())}`,
  ).get(qitemId) as { wake_ref: string } | undefined)?.wake_ref;
  const backoffOwnPark = (qitemId: string, jobId: string) => db.prepare(
    `SELECT 1 FROM ${src()} w WHERE w.qitem_id = ? AND w.wake_ref = ? AND ${currentParkArmSql(db, "w", src())}`,
  ).get(qitemId, jobId) !== undefined;

  const readers = (qitemId: string, jobId: string) => ({
    currentParkArm: currentParkArm(db, qitemId)?.wake_ref ?? null,
    currentParkStatus: wakeRepo.getCurrentParkStatus(qitemId)?.ref ?? null,
    sweepBinding: sweepBinding(jobId) ?? null,
    sweepArmedJobOf: sweepArmedJobOf(qitemId) ?? null,
    backoffOwnPark: backoffOwnPark(qitemId, jobId),
  });
  const counted = (qitemId: string, jobId: string) => ({
    currentParkArm: jobId, currentParkStatus: jobId, sweepBinding: qitemId, sweepArmedJobOf: jobId, backoffOwnPark: true,
  });
  const notCounted = { currentParkArm: null, currentParkStatus: null, sweepBinding: null, sweepArmedJobOf: null, backoffOwnPark: false };

  it("after clear-timer the cleared arm counts in no reader, while an uncleared row of the same shape still counts", async () => {
    const cleared = await parkedWithTimer("external:release-window");
    const control = await parkedWithTimer("external:other-window");
    const armBefore = lastArm(cleared.qitemId);
    expect(readers(cleared.qitemId, cleared.jobId)).toEqual(counted(cleared.qitemId, cleared.jobId));
    expect(readers(control.qitemId, control.jobId)).toEqual(counted(control.qitemId, control.jobId));

    expect(repo.clearParkTimer({ qitemId: cleared.qitemId, actorSession: OWNER }))
      .toMatchObject({ cleared: true, wake: { kind: "timer", ref: cleared.jobId }, jobEffect: "stopped" });

    // The clear only appended a same-state transition and a retirement: the row is still blocked, never left
    // `blocked`, and its latest arm is the same record. The retirement is the only thing that ends the arm.
    expect(repo.getById(cleared.qitemId)).toMatchObject({ state: "blocked", blockedOn: "external:release-window" });
    expect(lastArm(cleared.qitemId)).toEqual(armBefore);
    expect(db.prepare("SELECT state FROM queue_transitions WHERE qitem_id = ? AND transition_id > ?")
      .all(cleared.qitemId, armBefore.transition_id)).toEqual([{ state: "blocked" }]);
    expect(db.prepare("SELECT qitem_id, armed_transition_id, wake_ref FROM queue_park_wake_retirements").all())
      .toEqual([{ qitem_id: cleared.qitemId, armed_transition_id: armBefore.transition_id, wake_ref: cleared.jobId }]);

    expect(readers(cleared.qitemId, cleared.jobId)).toEqual(notCounted);
    // Control: a row with no retirement keeps its arm in every reader (the retirement is keyed on its own row).
    expect(readers(control.qitemId, control.jobId)).toEqual(counted(control.qitemId, control.jobId));

    // Control: the very same arm without its retirement row counts again in every reader.
    db.prepare("DELETE FROM queue_park_wake_retirements WHERE qitem_id = ?").run(cleared.qitemId);
    expect(readers(cleared.qitemId, cleared.jobId)).toEqual(counted(cleared.qitemId, cleared.jobId));
  });

  it("liveWatchdogAttachments: a clear of the timer's own row keeps another row's attachment; a retirement of that attachment's arm drops it", async () => {
    const { qitemId, jobId } = await parkedWithTimer("external:release-window");
    const keeper = await item();
    repo.update({ qitemId: keeper, actorSession: OWNER, state: "blocked", blockedOn: "external:keeper", wakeWatchdogId: jobId, transitionNote: "shared timer" });
    const keeperArm = lastArm(keeper);
    expect(keeperArm).toMatchObject({ wake_kind: "watchdog", wake_ref: jobId });
    expect(liveWatchdogAttachments(db, jobId, false)).toEqual([{ qitemId: keeper, state: "blocked" }]);

    // Clearing the timer's own row detaches only that row: its arm is retired, the keeper's attachment is untouched.
    expect(repo.clearParkTimer({ qitemId, actorSession: OWNER })).toMatchObject({ cleared: true, jobEffect: "detached" });
    expect(currentParkArm(db, qitemId)).toBeUndefined();
    expect(currentParkArm(db, keeper)?.wake_ref).toBe(jobId);
    expect(liveWatchdogAttachments(db, jobId, false)).toEqual([{ qitemId: keeper, state: "blocked" }]);

    // A retirement of the keeper's own arm, written the way clearParkTimer writes one (a same-state `blocked`
    // transition plus recordRetirement on it), ends that arm for the attachment reader too.
    const t = repo.transitionLog.append({ qitemId: keeper, state: "blocked", actorSession: OWNER, transitionNote: "attachment retired" });
    wakeRepo.recordRetirement({ transitionId: t.transitionId, qitemId: keeper, armedTransitionId: keeperArm.transition_id,
      wakeRef: jobId, jobEffect: "detached" });
    expect(liveWatchdogAttachments(db, jobId, false)).toEqual([]);
    expect(currentParkArm(db, keeper)).toBeUndefined();
    expect(wakeRepo.getCurrentParkStatus(keeper)).toBeNull();
  });
});
