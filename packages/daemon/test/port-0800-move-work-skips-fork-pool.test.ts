// T-035222 (port 0.8.0, F1): the upstream's seat move (#4932, 7a7a647f2) moves watchdog jobs with a seat's work; it must
// neither move nor stop the fork's `fork-seat-pool` job whose target is the pool's model seat, ARQUITETURA §3 (move-work).
// Real queue, watchdog and session repositories on the full schema, as in seat-move-work.test.ts.
import { describe, it, expect, beforeEach, afterEach } from "vitest";
import Database from "better-sqlite3";
import { RigRepository } from "../src/domain/rig-repository.js";
import { SessionRegistry } from "../src/domain/session-registry.js";
import { EventBus } from "../src/domain/event-bus.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { WatchdogJobsRepository } from "../src/domain/watchdog-jobs-repository.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { SeatMoveWorkService, type SeatMovePlan, type SeatResolution } from "../src/domain/seat-move-work.js";
import { FORK_SEAT_POOL_POLICY_NAME } from "../src/domain/policies/fork-seat-pool.js";
import { cloneAllMigrationsTestDb } from "./helpers/test-db-template.js";

const MODEL = "dev-impl@rig-a";
const DEST = "ops-lead@rig-b";
const LEAD = "orch-lead@rig-a";

const POOL_CONTEXT = { min: 0, max: 3, cooldown_s: 0, idle_grace_s: 86400, dispatch_after_s: 60, dispatch_tag: "tarefa-nova",
  cwd_template: "/work/{rig}/{slot}" };

describe("T-035222 seat move-work leaves the fork's fork-seat-pool job on the model seat", () => {
  let db: Database.Database;
  let queue: QueueRepository;
  let jobs: WatchdogJobsRepository;
  let sessions: SessionRegistry;
  let service: SeatMoveWorkService;
  const nodeOf = new Map<string, string>();
  const gen = (session: string) => sessions.currentOccupantGenerationForSession(session);

  beforeEach(() => {
    db = cloneAllMigrationsTestDb();
    const rigs = new RigRepository(db);
    sessions = new SessionRegistry(db);
    nodeOf.clear();
    for (const [rigName, logicalId, session] of [["rig-a", "dev.impl", MODEL], ["rig-b", "ops.lead", DEST], ["rig-a", "orch.lead", LEAD]] as const) {
      const rig = rigs.findRigsByName(rigName)[0] ?? rigs.createRig(rigName);
      const node = rigs.addNode(rig.id, logicalId, { runtime: "codex" });
      sessions.updateStatus(sessions.registerSession(node.id, session).id, "running");
      sessions.updateBinding(node.id, { attachmentType: "tmux", tmuxSession: session, tmuxPane: "%1" });
      nodeOf.set(session, node.id);
    }
    queue = new QueueRepository(db, new EventBus(db), { validateRig: () => true, resolveOccupantGeneration: gen,
      resolveSessionAddresses: (name) => sessions.sessionAddresses(name) });
    jobs = new WatchdogJobsRepository(db, undefined, gen);
    queue.attachWatchdogJobsRepository(jobs);
    queue.attachOutbox(new OutboxHandler(db));
    const resolveSeat = (ref: string): SeatResolution => {
      const nodeId = nodeOf.get(ref);
      if (!nodeId) return { ok: false, code: "seat_not_found", message: `Seat "${ref}" not found` };
      const [member, rig] = ref.split("@");
      return { ok: true, seat: { nodeId, rigName: rig!, logicalId: member!, canonicalSessionName: ref } };
    };
    service = new SeatMoveWorkService({ db, queueRepo: queue, resolveSeat });
  });
  afterEach(() => db.close());

  const registerPool = (registeredBySession: string) => jobs.register({
    policy: FORK_SEAT_POOL_POLICY_NAME,
    specYaml: JSON.stringify({ policy: FORK_SEAT_POOL_POLICY_NAME, target: { session: MODEL }, context: POOL_CONTEXT }),
    targetSession: MODEL, intervalSeconds: 30, registeredBySession,
  } as never);
  const createRow = async () =>
    (await queue.create({ sourceSession: LEAD, destinationSession: MODEL, body: "work", nudge: false } as never)).qitemId;
  const destinationOf = (qitemId: string) =>
    (db.prepare("SELECT destination_session FROM queue_items WHERE qitem_id = ?").get(qitemId) as { destination_session: string }).destination_session;
  const count = (table: string) => (db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
  const dryRun = () => {
    const preview = service.run({ source: MODEL, destination: DEST, reason: "preview", actor: "operator@rig-a", dryRun: true });
    if (!preview.ok || !preview.dryRun) throw new Error("not a dry run");
    return preview;
  };
  const expectPoolUntouched = (jobId: string, specYaml: string) => {
    expect(jobs.getById(jobId)).toMatchObject({ policy: FORK_SEAT_POOL_POLICY_NAME, state: "active", targetSession: MODEL, specYaml });
  };

  // An operator's lead, the model itself, and the daemon: whoever registered the pool, it stays on the model.
  it.each([LEAD, MODEL, "daemon@kernel"])("a dry run lists the pool job as skipped and writes nothing (registered by %s)", async (registeredBy) => {
    const pool = registerPool(registeredBy);
    const pending = await createRow();
    const before = ["watchdog_jobs", "seat_move_attempts", "seat_move_outcomes", "queue_transitions"].map(count);

    const preview = dryRun();

    const listed = preview.jobs.find((job) => job.jobId === pool.jobId);
    // Either out of the candidates or listed as a job that stays: never a job that moves.
    if (listed) expect(listed.action).toMatchObject({ kind: "skip", reason: expect.any(String) });
    expect(preview.jobs.filter((job) => job.action.kind === "move").map((job) => job.jobId)).not.toContain(pool.jobId);
    expect(preview.members.find((m) => m.qitemId === pending)?.action.kind).toBe("move");
    expect(["watchdog_jobs", "seat_move_attempts", "seat_move_outcomes", "queue_transitions"].map(count)).toEqual(before);
    expectPoolUntouched(pool.jobId, pool.specYaml);
  });

  it.each([LEAD, MODEL, "daemon@kernel"])("an apply moves the model's rows and leaves the pool job active on the model (registered by %s)", async (registeredBy) => {
    const pool = registerPool(registeredBy);
    const pending = await createRow();
    const jobsBefore = count("watchdog_jobs");

    const result = service.run({ source: MODEL, destination: DEST, reason: "role moved", actor: "operator@rig-a", moveId: `move-pool-${registeredBy.replace("@", ".")}` });

    if (!result.ok || result.dryRun) throw new Error("move refused");
    expect(result.outcomes.find((o) => o.qitemId === pending)).toMatchObject({ outcome: "moved" });
    expect(destinationOf(pending)).toBe(DEST);
    expect(result.jobOutcomes.filter((o) => o.outcome === "moved").map((o) => o.jobId)).not.toContain(pool.jobId);
    const outcome = result.jobOutcomes.find((o) => o.jobId === pool.jobId);
    if (outcome) expect(outcome).toMatchObject({ outcome: "skipped", reason: expect.any(String) });
    expectPoolUntouched(pool.jobId, pool.specYaml);
    expect(count("watchdog_jobs")).toBe(jobsBefore);
  });

  it("a strict apply of the dry run's plan is not refused by the pool job, and the job stays active on the model", async () => {
    const pool = registerPool(LEAD);
    const pending = await createRow();
    const preview = dryRun();
    const plan: SeatMovePlan = { sourceNodeId: preview.source.nodeId, destinationNodeId: preview.destination.nodeId,
      members: preview.members, jobs: preview.jobs };

    const result = service.run({ source: MODEL, destination: DEST, reason: "role moved", actor: "operator@rig-a",
      moveId: "move-pool-strict", plan, strict: true });

    if (!result.ok || result.dryRun) throw new Error(`move refused: ${JSON.stringify(result)}`);
    expect(destinationOf(pending)).toBe(DEST);
    expect(result.jobOutcomes.filter((o) => o.outcome === "moved").map((o) => o.jobId)).not.toContain(pool.jobId);
    expectPoolUntouched(pool.jobId, pool.specYaml);
  });
});
