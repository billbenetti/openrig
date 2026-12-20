// The event-snapshot drain (event-snapshot-retention.ts): the retention of the event kinds, off the capture path.
// - The differential: on a copy of the same database, what the drain deletes until quiet (no hold) is exactly what the
//   upstream pruneSnapshotsByKindKeepingUsable deletes for each (rig, kind), case by case.
// - The cost: a fixed fixture (one rig, 12 nodes, 30 rows of ~1.9 MB in each of the six kinds) with an injected decoder
//   and a fake clock: each row decodes once while the drain lives, a read step stays within 50 ms plus one decode, a
//   decision step decodes nothing and deletes at most 25, and its logged ms are the clock's advance in it. With the real
//   clock the step times are printed (FD3-REAL) as a record, never as a gate.
// - The switch, the log line, stop() and the shutdown phase, and the rigs the tick passes over.
// Real SQLite and the real repository throughout.
import { afterEach, describe, expect, it, vi } from "vitest";
import Database from "better-sqlite3";
import { createFullTestDb } from "./helpers/test-app.js";
import { RigRepository } from "../src/domain/rig-repository.js";
import {
  decodeStoredSnapshotData, EVENT_SNAPSHOT_KEEP, EVENT_SNAPSHOT_KINDS, SnapshotRepository,
} from "../src/domain/snapshot-repository.js";
import {
  drainEventSnapshotsUntilQuiet, EVENT_SNAPSHOT_RETENTION_INTERVAL_MS, eventSnapshotRetentionEnabled,
  EventSnapshotRetentionScheduler, formatEventRetentionStep, runEventRetentionTick, type EventRetentionStep,
} from "../src/domain/event-snapshot-retention.js";
import type { Session, SnapshotData } from "../src/domain/types.js";

/** The six event kinds in the order the tick passes over them. */
const KINDS = [...EVENT_SNAPSHOT_KINDS];

const opened: Database.Database[] = [];
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  while (opened.length) opened.pop()!.close();
});
function openDb(): Database.Database {
  const db = createFullTestDb();
  opened.push(db);
  return db;
}

/** The DELETE the drain runs by default, for the injected deleters that also move the fake clock. */
function deleteByIds(db: Database.Database, ids: readonly string[]): number {
  return db.prepare("DELETE FROM snapshots WHERE id IN (SELECT value FROM json_each(?))").run(JSON.stringify(ids)).changes;
}
const allIds = (db: Database.Database): string[] =>
  (db.prepare("SELECT id FROM snapshots ORDER BY id").all() as Array<{ id: string }>).map((row) => row.id);
const idsOfKind = (db: Database.Database, rigId: string, kind: string): string[] =>
  (db.prepare("SELECT id FROM snapshots WHERE rig_id = ? AND kind = ? ORDER BY created_at, rowid").all(rigId, kind) as Array<{ id: string }>)
    .map((row) => row.id);
const countRows = (db: Database.Database, rigId: string, kind?: string): number => (kind === undefined
  ? db.prepare("SELECT COUNT(*) AS n FROM snapshots WHERE rig_id = ?").get(rigId) as { n: number }
  : db.prepare("SELECT COUNT(*) AS n FROM snapshots WHERE rig_id = ? AND kind = ?").get(rigId, kind) as { n: number }).n;

/** One second per insert, from a fixed past instant, so insertion order is created_at order. */
function stamper(): () => string {
  let n = 0;
  return () => new Date(Date.UTC(2026, 10, 1, 0, 0, 0) + 1000 * n++).toISOString().replace("T", " ").slice(0, 19);
}

interface NodeRef { id: string; logicalId: string }
/** A node's occupant at capture: one running session (with or without a resume token), no live occupant (one stopped
 *  session), or a recorded ambiguity between two sessions of which `running` were running. */
type Occupant = "running" | "running-no-token" | "absent" | { ambiguous: true; running: 1 | 2 };

function session(id: string, nodeId: string, status: string, token: string | null): Session {
  return {
    id, nodeId, sessionName: `${id}@fixture`, status, resumeType: token ? "claude_id" : null, resumeToken: token,
    restorePolicy: "resume_if_possible", lastSeenAt: null, createdAt: "2026-11-01T00:00:00Z", origin: "launched",
    startupStatus: "ready", startupCompletedAt: null,
  } as unknown as Session;
}

/** A restore-usable capture of the rig: its nodes, each with the occupant given, and an intended roster when given. */
function captureData(rigId: string, nodes: NodeRef[], occupants: Record<string, Occupant>, roster?: string[]): SnapshotData {
  const data: SnapshotData = {
    rig: { id: rigId, name: "fixture", createdAt: "2026-11-01", updatedAt: "2026-11-01" } as SnapshotData["rig"],
    nodes: nodes.map((node) => ({ id: node.id, rigId, logicalId: node.logicalId }) as unknown as SnapshotData["nodes"][number]),
    edges: [], sessions: [], checkpoints: {}, activeOccupantsByNode: {},
  };
  for (const node of nodes) {
    const occupant = occupants[node.id] ?? "absent";
    const s1 = `${node.id}-s1`;
    if (occupant === "running") {
      data.sessions.push(session(s1, node.id, "running", `token-${s1}`));
      data.activeOccupantsByNode![node.id] = { kind: "resolved", sessionId: s1 };
    } else if (occupant === "running-no-token") {
      data.sessions.push(session(s1, node.id, "running", null));
      data.activeOccupantsByNode![node.id] = { kind: "resolved", sessionId: s1 };
    } else if (occupant === "absent") {
      data.sessions.push(session(s1, node.id, "stopped", `token-${s1}`));
      data.activeOccupantsByNode![node.id] = { kind: "absent" };
    } else {
      const s2 = `${node.id}-s2`;
      data.sessions.push(session(s1, node.id, "running", `token-${s1}`));
      data.sessions.push(session(s2, node.id, occupant.running === 2 ? "running" : "detached", `token-${s2}`));
      data.activeOccupantsByNode![node.id] = { kind: "ambiguous", candidateIds: [s1, s2] };
    }
  }
  if (roster) data.topologyRoster = { version: 1, source: "materialized_topology", intendedNodeIds: roster };
  return data;
}

// ---------------------------------------------------------------------------------------------------------------------
// The differential
// ---------------------------------------------------------------------------------------------------------------------

/** A rig of its own in a shared database, and the helpers a case builds its rows with. */
class CaseRig {
  readonly rigId: string;
  private readonly rigRepo: RigRepository;
  private seq = 0;
  private slots = 0;
  constructor(readonly db: Database.Database, readonly label: string, private readonly stamp: () => string) {
    this.rigRepo = new RigRepository(db);
    this.rigId = this.rigRepo.createRig(label).id;
  }
  /** A node in the `nodes` table. */
  node(logicalId: string): NodeRef {
    const node = this.rigRepo.addNode(this.rigId, logicalId, { role: "worker", runtime: "codex" });
    return { id: node.id, logicalId: node.logicalId };
  }
  /** A node that existed and was removed (`rig remove` of the seat): its snapshots stay, its row in `nodes` is gone. */
  removedNode(logicalId: string): NodeRef {
    const node = this.node(logicalId);
    this.rigRepo.deleteNode(node.id);
    return node;
  }
  capture(nodes: NodeRef[], occupants: Record<string, Occupant>, roster?: string[]): SnapshotData {
    return captureData(this.rigId, nodes, occupants, roster);
  }
  insert(kind: string, data: SnapshotData | string): string {
    const id = `${this.label}-${kind}-${String(this.seq++).padStart(3, "0")}`;
    this.db.prepare("INSERT INTO snapshots (id, rig_id, kind, data, created_at) VALUES (?, ?, ?, ?, ?)")
      .run(id, this.rigId, kind, typeof data === "string" ? data : JSON.stringify(data), this.stamp());
    return id;
  }
  /** n rows of `kind`, oldest first. */
  series(kind: string, n: number, data: (i: number) => SnapshotData | string): string[] {
    return Array.from({ length: n }, (_, i) => this.insert(kind, data(i)));
  }
  /** A seat-pool slot of `model` whose attempt is in `state` with this stored basis. */
  slot(model: NodeRef, state: "reserved" | "issued" | "settled", basis: string): string {
    const n = ++this.slots;
    const slotId = `${this.label}-slot-${n}`;
    this.db.prepare(
      `INSERT INTO seat_pool_slots (slot_id, model_node_id, slot_number, phase, phase_changed_at, attempt_id, attempt_kind,
         attempt_state, attempt_basis, created_at) VALUES (?, ?, ?, 'adding', '2026-11-01 00:00:00', ?, 'comeback', ?, ?, '2026-11-01 00:00:00')`,
    ).run(slotId, model.id, n, `${slotId}-attempt`, state, basis);
    return slotId;
  }
}

/** What a case expects: the ids the upstream deletes, and the ids beyond the newest ten of the kind that it keeps
 *  (each case has both, so it shows the policy deciding, not only counting). */
interface CaseExpectation { deleted: string[]; kept: string[] }
type CaseBuilder = (rig: CaseRig, kind: string) => CaseExpectation;

const CASES: Array<[string, CaseBuilder]> = [
  ["a recorded conflict stops the comeback search: the conflict is kept, the older running capture goes", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 12, (i) => rig.capture([n], {
      [n.id]: i === 0 ? "running" : i === 1 ? { ambiguous: true, running: 2 } : "absent",
    }));
    return { deleted: [ids[0]!], kept: [ids[1]!] };
  }],
  ["a recorded ambiguity with fewer than two running candidates doesn't stop the search", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 12, (i) => rig.capture([n], {
      [n.id]: i === 0 ? "running" : i === 1 ? { ambiguous: true, running: 1 } : "absent",
    }));
    return { deleted: [ids[1]!], kept: [ids[0]!] };
  }],
  ["a capture that keeps the node out of its intended roster is never the node's comeback", (rig, kind) => {
    const n = rig.node("seat.a");
    const m = rig.node("seat.b");
    // Only the oldest holds n in its roster; every later one records n running but out of the roster.
    const ids = rig.series(kind, 12, (i) => rig.capture([n, m], { [n.id]: "running", [m.id]: "absent" },
      i === 0 ? [n.id, m.id] : [m.id]));
    return { deleted: [ids[1]!], kept: [ids[0]!] };
  }],
  ["while the node's comeback is a periodic capture, the event capture it falls back to stays (skipKinds)", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 12, (i) => rig.capture([n], { [n.id]: i === 0 ? "running" : "absent" }));
    rig.insert("auto-periodic", rig.capture([n], { [n.id]: "running" })); // the newest: comeback picks it
    return { deleted: [ids[1]!], kept: [ids[0]!] };
  }],
  ["a removed node keeps no comeback source, a present one does", (rig, kind) => {
    const n = rig.node("seat.a");
    const gone = rig.removedNode("seat.gone");
    const ids = rig.series(kind, 12, (i) => rig.capture([n, gone], {
      [gone.id]: i === 0 ? "running" : "absent",
      [n.id]: i === 1 ? "running" : "absent",
    }));
    return { deleted: [ids[0]!], kept: [ids[1]!] };
  }],
  ["an occupant without a resume token is still the node's comeback", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 12, (i) => rig.capture([n], { [n.id]: i === 0 ? "running-no-token" : "absent" }));
    return { deleted: [ids[1]!], kept: [ids[0]!] };
  }],
  ["a live pool attempt (reserved or issued) keeps the snapshot its basis names; a settled one doesn't", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 13, () => rig.capture([n], { [n.id]: "absent" }));
    rig.slot(n, "issued", JSON.stringify({ snapshotId: ids[0] }));
    rig.slot(n, "reserved", JSON.stringify({ snapshotId: ids[1] }));
    rig.slot(n, "settled", JSON.stringify({ snapshotId: ids[2] }));
    return { deleted: [ids[2]!], kept: [ids[0]!, ids[1]!] };
  }],
  ["when the newest ten are unusable, the newest usable one below them stays", (rig, kind) => {
    const usable = rig.capture([], {});
    const ids = rig.series(kind, 14, (i) => (i < 4 ? usable : i % 2 === 0 ? "{}" : "{broken"));
    return { deleted: [ids[0]!, ids[1]!, ids[2]!], kept: [ids[3]!] };
  }],
  ["a row that doesn't decode is deleted, and the comeback search passes over it", (rig, kind) => {
    const n = rig.node("seat.a");
    const ids = rig.series(kind, 12, (i) => (i === 0 || i === 11 ? "{broken" : rig.capture([n], { [n.id]: i === 1 ? "running" : "absent" })));
    return { deleted: [ids[0]!], kept: [ids[1]!] };
  }],
];

/** What the upstream prune deletes on a copy of the database (db.serialize()), per (rig, kind), in the tick's order. */
function upstreamDeleted(db: Database.Database): string[] {
  const copy = new Database(db.serialize());
  try {
    copy.pragma("foreign_keys = ON");
    const repo = new SnapshotRepository(copy);
    const before = allIds(copy);
    for (const { id } of copy.prepare("SELECT id FROM rigs ORDER BY id").all() as Array<{ id: string }>) {
      for (const kind of KINDS) repo.pruneSnapshotsByKindKeepingUsable(id, kind, EVENT_SNAPSHOT_KEEP);
    }
    const after = new Set(allIds(copy));
    return before.filter((id) => !after.has(id)).sort();
  } finally {
    copy.close();
  }
}

/** What the drain deletes on the database itself, until quiet; it must end quiet and without a failed step. */
async function drainDeleted(db: Database.Database): Promise<string[]> {
  const before = allIds(db);
  const drained = await drainEventSnapshotsUntilQuiet(db, { log: () => {} });
  expect(drained.quiet).toBe(true);
  expect(drained.steps.filter((step) => step.error !== undefined)).toEqual([]);
  const after = new Set(allIds(db));
  return before.filter((id) => !after.has(id)).sort();
}

describe("the differential: the drain deletes exactly what the upstream prune deletes", () => {
  describe.each(KINDS)("with the case's rows of kind %s", (kind) => {
    it.each(CASES)("%s", async (_label, build) => {
      const db = openDb();
      const expected = build(new CaseRig(db, "case", stamper()), kind);
      const upstream = upstreamDeleted(db);
      expect(upstream).toEqual([...expected.deleted].sort());
      expect(await drainDeleted(db)).toEqual(upstream);
      const left = new Set(allIds(db));
      for (const id of expected.kept) expect(left.has(id)).toBe(true);
    });

    it("an unreadable attempt basis: the upstream deletes nothing, nor does the drain; once it settles both delete the same", async () => {
      const db = openDb();
      const rig = new CaseRig(db, "case", stamper());
      const n = rig.node("seat.a");
      const ids = rig.series(kind, 12, () => rig.capture([n], { [n.id]: "absent" }));
      const slotId = rig.slot(n, "issued", "{");
      expect(upstreamDeleted(db)).toEqual([]);
      expect(await drainDeleted(db)).toEqual([]);
      expect(idsOfKind(db, rig.rigId, kind)).toEqual(ids);
      db.prepare("UPDATE seat_pool_slots SET attempt_state = 'settled' WHERE slot_id = ?").run(slotId);
      const upstream = upstreamDeleted(db);
      expect(upstream).toEqual([ids[0]!, ids[1]!].sort());
      expect(await drainDeleted(db)).toEqual(upstream);
    });
  });

  it("every case at once, each in its own rig with a different kind, in one database", async () => {
    const db = openDb();
    const stamp = stamper();
    const expected = CASES.map(([, build], index) => build(new CaseRig(db, `case${index}`, stamp), KINDS[index % KINDS.length]!));
    const upstream = upstreamDeleted(db);
    expect(upstream).toEqual(expected.flatMap((one) => one.deleted).sort());
    expect(await drainDeleted(db)).toEqual(upstream);
    const left = new Set(allIds(db));
    for (const id of expected.flatMap((one) => one.kept)) expect(left.has(id)).toBe(true);
  });
});

// ---------------------------------------------------------------------------------------------------------------------
// The cost: the fixed fixture
// ---------------------------------------------------------------------------------------------------------------------

const COST_NODES = 12;
const COST_ROWS_PER_KIND = 30;
/** The size of one event snapshot measured on a real database (576c84e56). */
const COST_ROW_BYTES = 1_900_000;
const DECODE_MS = 20;
const DELETE_MS_PER_ID = 1;
const READ_BUDGET_MS = 50;
const FIXTURE_TIMEOUT_MS = 180_000;

/** The fixed fixture: one rig with 12 nodes and 30 rows of ~1.9 MB in each of the six kinds, inserted interleaved by
 *  kind. The oldest row of kind k records node k running (the comeback of node k, so the upstream keeps it); every other
 *  row records every node with no live occupant. Each row's stored JSON starts with its id (`fixtureRowId`), so the
 *  injected decoder can count decodes per row; the JSON of each shape is built once and reused. */
class CostFixture {
  readonly rigId: string;
  readonly nodes: NodeRef[];
  /** The decoded shape of each row (without the padding), which the injected decoder returns. */
  private readonly shapeOfRow = new Map<string, SnapshotData>();
  private readonly shapes: Array<{ data: SnapshotData; json: string }>;
  private readonly absent: { data: SnapshotData; json: string };
  readonly rowsByKind = new Map<string, string[]>();
  private readonly stamp = stamper();

  constructor(readonly db: Database.Database) {
    const rigRepo = new RigRepository(db);
    this.rigId = rigRepo.createRig("cost-rig").id;
    this.nodes = Array.from({ length: COST_NODES }, (_, j) => {
      const node = rigRepo.addNode(this.rigId, `seat.n${String(j).padStart(2, "0")}`, { role: "worker", runtime: "codex" });
      return { id: node.id, logicalId: node.logicalId };
    });
    const unit = JSON.stringify({ seq: 10_000, line: "x".repeat(88) }).length + 1;
    const padding = Array.from({ length: Math.round(COST_ROW_BYTES / unit) }, (_, seq) => ({ seq, line: "x".repeat(88) }));
    const shape = (running: number | null) => {
      const occupants: Record<string, Occupant> = Object.fromEntries(this.nodes.map((node, j) => [node.id, j === running ? "running" : "absent"]));
      const data = captureData(this.rigId, this.nodes, occupants);
      return { data, json: JSON.stringify({ ...data, padding }) };
    };
    this.absent = shape(null);
    this.shapes = KINDS.map((_, k) => shape(k));
    for (const { json } of [this.absent, ...this.shapes]) {
      expect(json.length).toBeGreaterThan(COST_ROW_BYTES * 0.97);
      expect(json.length).toBeLessThan(COST_ROW_BYTES * 1.03);
    }
    for (let i = 0; i < COST_ROWS_PER_KIND; i++) {
      KINDS.forEach((kind, k) => this.insert(kind, `cost-${k}-${String(i).padStart(2, "0")}`, i === 0 ? this.shapes[k]! : this.absent));
    }
  }

  /** One more row of `kind` with no live occupant, newer than every row so far. */
  insertAbsent(kind: string, id: string): string {
    this.insert(kind, id, this.absent);
    return id;
  }

  private insert(kind: string, id: string, shape: { data: SnapshotData; json: string }): void {
    this.db.prepare("INSERT INTO snapshots (id, rig_id, kind, data, created_at) VALUES (?, ?, ?, ?, ?)")
      .run(id, this.rigId, kind, `{"fixtureRowId":${JSON.stringify(id)},${shape.json.slice(1)}`, this.stamp());
    this.shapeOfRow.set(id, shape.data);
    this.rowsByKind.set(kind, [...(this.rowsByKind.get(kind) ?? []), id]);
  }

  /** The row a stored JSON belongs to, read from its first bytes only. */
  static rowIdOf(json: string): string {
    const match = /^\{"fixtureRowId":"([^"]+)"/.exec(json.slice(0, 120));
    if (!match) throw new Error("not a fixture row");
    return match[1]!;
  }

  shapeOf(id: string): SnapshotData {
    const data = this.shapeOfRow.get(id);
    if (!data) throw new Error(`no shape for ${id}`);
    return data;
  }

  /** The oldest row of `kind` (the comeback of node k, which the upstream keeps). */
  oldest(kind: string): string {
    return this.rowsByKind.get(kind)![0]!;
  }
}

/** A step as logged, with what the fake clock saw since the previous logged step: its advance and the decodes. Every
 *  step that decodes or deletes is logged, so that is exactly what happened inside the step. */
interface ObservedStep { step: EventRetentionStep; advance: number; decodes: number }

/** The fake clock (20 ms per decode, 1 ms per deleted id), the counting decoder and deleter, and the log. */
function fakeClock(decodeRow: (id: string) => SnapshotData, rowIdOf: (json: string) => string) {
  let clock = 0;
  let clockAtLastLog = 0;
  let decodesSinceLog = 0;
  const decodes = new Map<string, number>();
  const observed: ObservedStep[] = [];
  const probe = {
    decodes,
    observed,
    /** When set and true for a batch, the DELETE of that batch throws (after the clock moved for it). */
    failDelete: null as null | ((ids: readonly string[]) => boolean),
    now: () => clock,
    decode: (json: string): SnapshotData => {
      const id = rowIdOf(json);
      decodes.set(id, (decodes.get(id) ?? 0) + 1);
      decodesSinceLog++;
      clock += DECODE_MS;
      return decodeRow(id);
    },
    deleteIds: (db: Database.Database, ids: readonly string[]): number => {
      clock += DELETE_MS_PER_ID * ids.length;
      if (probe.failDelete?.(ids)) throw new Error("delete failed (test)");
      return deleteByIds(db, ids);
    },
    log: (step: EventRetentionStep): void => {
      observed.push({ step, advance: clock - clockAtLastLog, decodes: decodesSinceLog });
      clockAtLastLog = clock;
      decodesSinceLog = 0;
    },
  };
  return probe;
}

/** The bounds every observed step keeps, as a list of violations (empty when all hold). */
function boundViolations(observed: readonly ObservedStep[]): string[] {
  const violations: string[] = [];
  for (const { step, advance, decodes } of observed) {
    const name = `${step.step} ${step.kind} (ms=${step.ms} read=${step.read} deleted=${step.deleted})`;
    if (step.ms !== advance) violations.push(`${name}: logged ms != clock advance ${advance}`);
    if (step.step === "read") {
      if (step.ms > READ_BUDGET_MS + DECODE_MS) violations.push(`${name}: read step over 50 ms + one decode`);
      if (decodes !== step.read) violations.push(`${name}: ${decodes} decodes for ${step.read} rows read`);
    } else {
      if (decodes !== 0) violations.push(`${name}: a decision step decoded ${decodes}`);
      if (step.deleted > 25) violations.push(`${name}: a decision step deleted more than 25`);
      if (step.error === undefined && advance !== DELETE_MS_PER_ID * step.deleted) violations.push(`${name}: advance ${advance} != its DELETE`);
    }
  }
  return violations;
}

const readStep = (rigId: string, kind: string, read: number) =>
  ({ rigId, kind, step: "read", ms: DECODE_MS * read, read, deleted: 0 });
const decideStep = (rigId: string, kind: string, deleted: number) =>
  ({ rigId, kind, step: "decide", ms: DELETE_MS_PER_ID * deleted, read: 0, deleted });

describe("the cost of the drain, on the fixed fixture (one rig, 12 nodes, 30 rows of ~1.9 MB in each of the six kinds)", () => {
  it("with a fake clock: each row decodes once while the drain lives, over many ticks with rows arriving between them; read steps stay within 50 ms plus one decode; decision steps decode nothing, delete at most 25 and log the clock's advance; a (rig, kind) with an incomplete memory deletes nothing", async () => {
    const db = openDb();
    const fixture = new CostFixture(db);
    const probe = fakeClock((id) => fixture.shapeOf(id), CostFixture.rowIdOf);
    const rigId = fixture.rigId;

    // Round 1. A row of the first kind arrives once every row is in the memory: after the last read step, before the
    // first decision. That decision sees a row it hasn't read and deletes nothing; the next kind reads the new row.
    const lateRow = "cost-0-late";
    let arrived = false;
    const decisions: Array<{ kind: string; complete: boolean; deleted: number; rowsOfKind: number }> = [];
    const repo = new SnapshotRepository(db);
    const decide = repo.decideEventRetention.bind(repo);
    repo.decideEventRetention = (rig, kind, opts) => {
      const decision = decide(rig, kind, opts);
      decisions.push({ kind, complete: decision.complete, deleted: decision.deleted, rowsOfKind: countRows(db, rig, kind) });
      return decision;
    };
    const round1 = await drainEventSnapshotsUntilQuiet(db, {
      snapshotRepo: repo, now: probe.now, decode: probe.decode, deleteIds: probe.deleteIds, log: probe.log,
      yieldLoop: async () => {
        if (!arrived && probe.decodes.size === COST_ROWS_PER_KIND * KINDS.length) {
          arrived = true;
          fixture.insertAbsent(KINDS[0]!, lateRow);
        }
      },
    });
    expect(arrived).toBe(true);
    expect(decisions[0]).toEqual({ kind: KINDS[0], complete: false, deleted: 0, rowsOfKind: COST_ROWS_PER_KIND + 1 });
    expect(round1).toMatchObject({ ticks: 3, quiet: true, read: COST_ROWS_PER_KIND * KINDS.length + 1, deleted: 20 + 19 * 5 });
    expect(round1.steps).toEqual([
      ...Array.from({ length: (COST_ROWS_PER_KIND * KINDS.length) / 3 }, () => readStep(rigId, KINDS[0]!, 3)),
      readStep(rigId, KINDS[1]!, 1),
      ...KINDS.slice(1).map((kind) => decideStep(rigId, kind, 19)),
      // the next tick: the first kind, with the late row read, deletes its 20
      decideStep(rigId, KINDS[0]!, 20),
    ]);
    const allSteps = [...round1.steps];

    // Rounds 2 to 4: a new row of each kind between drains, through a new repository each time (the memory is the
    // database's). Only the new rows decode; each kind deletes the one row that left its newest ten.
    for (let round = 2; round <= 4; round++) {
      for (const [k, kind] of KINDS.entries()) fixture.insertAbsent(kind, `cost-${k}-round${round}`);
      const drained = await drainEventSnapshotsUntilQuiet(db, {
        snapshotRepo: new SnapshotRepository(db), now: probe.now, decode: probe.decode, deleteIds: probe.deleteIds, log: probe.log,
        yieldLoop: async () => {},
      });
      expect(drained).toMatchObject({ ticks: 2, quiet: true, read: 6, deleted: 6 });
      expect(drained.steps).toEqual([
        readStep(rigId, KINDS[0]!, 3), readStep(rigId, KINDS[0]!, 3),
        ...KINDS.map((kind) => decideStep(rigId, kind, 1)),
      ]);
      allSteps.push(...drained.steps);
    }

    // Each row decoded exactly once while the drain lived: 180 + the late one + 18 over three rounds.
    expect(probe.decodes.size).toBe(COST_ROWS_PER_KIND * KINDS.length + 1 + 18);
    expect([...probe.decodes.entries()].filter(([, count]) => count !== 1)).toEqual([]);
    // Every step kept its bounds, and the steps of the four rounds are all the logged ones.
    expect(boundViolations(probe.observed)).toEqual([]);
    expect(probe.observed.map((one) => one.step)).toEqual(allSteps);
    // What stays: each kind's newest ten and its oldest row (node k's comeback).
    for (const kind of KINDS) {
      expect(countRows(db, rigId, kind)).toBe(11);
      expect(idsOfKind(db, rigId, kind)[0]).toBe(fixture.oldest(kind));
    }
  }, FIXTURE_TIMEOUT_MS);

  it("with a fake clock: a DELETE that fails leaves its log line with the error, and the tick goes on with the next (rig, kind)", async () => {
    const db = openDb();
    const fixture = new CostFixture(db);
    const probe = fakeClock((id) => fixture.shapeOf(id), CostFixture.rowIdOf);
    const rigId = fixture.rigId;
    const failing = KINDS[1]!; // the second kind the tick passes over
    let failed = false;
    probe.failDelete = (ids) => {
      if (failed || !fixture.rowsByKind.get(failing)!.includes(ids[0]!)) return false;
      failed = true;
      return true;
    };
    const deps = { db, snapshotRepo: new SnapshotRepository(db), now: probe.now, decode: probe.decode, deleteIds: probe.deleteIds,
      log: probe.log, yieldLoop: async () => {} };
    const tick = await runEventRetentionTick(deps);
    expect(tick.steps.filter((step) => step.step === "decide")).toEqual([
      decideStep(rigId, KINDS[0]!, 19),
      { rigId, kind: failing, step: "decide", ms: 19, read: 0, deleted: 0, error: "delete failed (test)" },
      ...KINDS.slice(2).map((kind) => decideStep(rigId, kind, 19)),
    ]);
    expect(countRows(db, rigId, failing)).toBe(COST_ROWS_PER_KIND);
    for (const kind of KINDS.filter((one) => one !== failing)) expect(countRows(db, rigId, kind)).toBe(11);
    // The next tick deletes what the failed step left, without decoding anything again.
    const next = await runEventRetentionTick(deps);
    expect(next.steps).toEqual([decideStep(rigId, failing, 19)]);
    expect(countRows(db, rigId, failing)).toBe(11);
    expect([...probe.decodes.entries()].filter(([, count]) => count !== 1)).toEqual([]);
    expect(boundViolations(probe.observed)).toEqual([]);
  }, FIXTURE_TIMEOUT_MS);

  it("with the real clock and decoder: prints each step's ms, the ticks and the total until quiet (a record, not a gate)", async () => {
    const db = openDb();
    const fixture = new CostFixture(db);
    const steps: EventRetentionStep[] = [];
    const startedAt = performance.now();
    const drained = await drainEventSnapshotsUntilQuiet(db, { log: (step) => steps.push(step) });
    const wallMs = performance.now() - startedAt;
    for (const step of steps) console.log(`FD3-REAL ${formatEventRetentionStep(step)}`);
    const reads = steps.filter((step) => step.step === "read");
    const decides = steps.filter((step) => step.step === "decide");
    const max = (list: EventRetentionStep[]) => Math.max(0, ...list.map((step) => step.ms));
    console.log(`FD3-REAL summary rows=${COST_ROWS_PER_KIND * KINDS.length} rowBytes~${COST_ROW_BYTES} nodes=${COST_NODES}`
      + ` ticks=${drained.ticks} stepMs=${drained.ms.toFixed(3)} wallMs=${wallMs.toFixed(3)}`
      + ` readSteps=${reads.length} maxReadMs=${max(reads).toFixed(3)} decideSteps=${decides.length} maxDecideMs=${max(decides).toFixed(3)}`);
    // Correctness only: the time depends on the machine, and the gate is the F4 rehearsal on the real copy.
    expect(drained.quiet).toBe(true);
    expect(drained.deleted).toBe(19 * KINDS.length);
    expect(steps.filter((step) => step.error !== undefined)).toEqual([]);
    for (const kind of KINDS) expect(countRows(db, fixture.rigId, kind)).toBe(11);
  }, FIXTURE_TIMEOUT_MS);
});

// ---------------------------------------------------------------------------------------------------------------------
// The batch, the log line, the rigs, the switch, stop() and the shutdown phase
// ---------------------------------------------------------------------------------------------------------------------

/** A rig in the `rigs` table with `n` small usable rows of `kind`, oldest first. */
function smallRig(db: Database.Database, name: string, kind: string, n: number, stamp = stamper()): { rigId: string; ids: string[] } {
  const rig = new CaseRig(db, name, stamp);
  return { rigId: rig.rigId, ids: rig.series(kind, n, () => rig.capture([], {})) };
}

describe("the drain's steps", () => {
  it("deletes at most 25 ids in one decision step, oldest first, and goes on in the same tick", async () => {
    const db = openDb();
    const { rigId, ids } = smallRig(db, "batch", "handover", 40);
    const batches: string[][] = [];
    const drained = await drainEventSnapshotsUntilQuiet(db, {
      log: () => {}, deleteIds: (database, batch) => { batches.push([...batch]); return deleteByIds(database, batch); },
    });
    expect(batches).toEqual([ids.slice(0, 25), ids.slice(25, 30)]);
    expect(drained.steps.filter((step) => step.step === "decide").map((step) => step.deleted)).toEqual([25, 5]);
    expect(drained.ticks).toBe(2);
    expect(idsOfKind(db, rigId, "handover")).toEqual(ids.slice(30));
  });

  it("each step that read or deleted logs one line with its rig, kind, step, ms, rows read and rows deleted; formatEventRetentionStep prints them", async () => {
    const db = openDb();
    const { rigId } = smallRig(db, "logged", KINDS[0]!, 12);
    let clock = 0;
    const steps: EventRetentionStep[] = [];
    await drainEventSnapshotsUntilQuiet(db, {
      now: () => clock,
      decode: (json) => { clock += DECODE_MS; return decodeStoredSnapshotData(json); },
      deleteIds: (database, ids) => { clock += DELETE_MS_PER_ID * ids.length; return deleteByIds(database, ids); },
      log: (step) => steps.push(step),
      yieldLoop: async () => {},
    });
    expect(steps).toEqual([
      readStep(rigId, KINDS[0]!, 3), readStep(rigId, KINDS[0]!, 3), readStep(rigId, KINDS[0]!, 3), readStep(rigId, KINDS[0]!, 3),
      decideStep(rigId, KINDS[0]!, 2),
    ]);
    for (const step of steps) expect(Object.keys(step).sort()).toEqual(["deleted", "kind", "ms", "read", "rigId", "step"]);
    expect(steps.map(formatEventRetentionStep)).toEqual([
      ...Array.from({ length: 4 }, () => `Snapshot retention: event drain rig=${rigId} kind=${KINDS[0]} step=read ms=60 read=3 deleted=0`),
      `Snapshot retention: event drain rig=${rigId} kind=${KINDS[0]} step=decide ms=2 read=0 deleted=2`,
    ]);
    expect(formatEventRetentionStep({ rigId, kind: "handover", step: "decide", ms: 1.23456, read: 0, deleted: 0, error: "boom" }))
      .toBe(`Snapshot retention: event drain rig=${rigId} kind=handover step=decide ms=1.235 read=0 deleted=0 error=boom`);
  });

  it("without a log given, each line goes to the console (an error to console.warn)", async () => {
    const db = openDb();
    const { rigId } = smallRig(db, "console", "handover", 12);
    const log = vi.spyOn(console, "log").mockImplementation(() => {});
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const drained = await drainEventSnapshotsUntilQuiet(db, { now: () => 0, yieldLoop: async () => {} });
    expect(log.mock.calls.map(([line]) => line)).toEqual(drained.steps.map(formatEventRetentionStep));
    expect(log.mock.calls.map(([line]) => line)).toEqual([
      `Snapshot retention: event drain rig=${rigId} kind=${KINDS[0]} step=read ms=0 read=12 deleted=0`,
      `Snapshot retention: event drain rig=${rigId} kind=handover step=decide ms=0 read=0 deleted=2`,
    ]);
    expect(warn).not.toHaveBeenCalled();
    const { ids } = smallRig(db, "console-2", "handover", 12);
    await drainEventSnapshotsUntilQuiet(db, {
      now: () => 0, yieldLoop: async () => {}, maxTicks: 1, deleteIds: () => { throw new Error("boom"); },
    });
    expect(warn.mock.calls.map(([line]) => line)).toEqual([
      expect.stringMatching(/^Snapshot retention: event drain rig=\S+ kind=handover step=decide ms=0 read=0 deleted=0 error=boom$/),
    ]);
    expect(ids.every((id) => allIds(db).includes(id))).toBe(true);
  });

  it("the tick passes over the rigs of the rigs table: a removed rig's snapshots stay and are never read", async () => {
    const db = openDb();
    const stamp = stamper();
    const live = smallRig(db, "live", "fresh-launch", 12, stamp);
    const removed = smallRig(db, "removed", "fresh-launch", 12, stamp);
    db.prepare("DELETE FROM rigs WHERE id = ?").run(removed.rigId);
    const decoded: string[] = [];
    const repo = new SnapshotRepository(db);
    expect(repo.listRigIdsForEventRetention()).toEqual([live.rigId]);
    const drained = await drainEventSnapshotsUntilQuiet(db, {
      snapshotRepo: repo, log: () => {},
      decode: (json) => { decoded.push(json); return decodeStoredSnapshotData(json); },
    });
    expect(drained.deleted).toBe(2);
    expect(decoded).toHaveLength(12);
    expect(drained.steps.every((step) => step.rigId === live.rigId)).toBe(true);
    expect(idsOfKind(db, live.rigId, "fresh-launch")).toEqual(live.ids.slice(2));
    expect(idsOfKind(db, removed.rigId, "fresh-launch")).toEqual(removed.ids);
  });
});

describe("the switch, the timer, stop() and the shutdown phase", () => {
  /** A scheduler over a rig with 12 fresh-launch rows, counting the ticks that start (each lists the rigs first). */
  function countedScheduler(db: Database.Database) {
    const repo = new SnapshotRepository(db);
    const list = repo.listRigIdsForEventRetention.bind(repo);
    const counter = { ticks: 0 };
    repo.listRigIdsForEventRetention = () => { counter.ticks++; return list(); };
    const scheduler = new EventSnapshotRetentionScheduler({ db, snapshotRepo: repo, log: () => {}, yieldLoop: async () => {} });
    const ticks: Array<Promise<unknown>> = [];
    const tick = scheduler.tick.bind(scheduler);
    scheduler.tick = () => { const run = tick(); ticks.push(run); return run; };
    return { scheduler, counter, ticks };
  }

  it.each(["off", "0", "false"])("OPENRIG_EVENT_SNAPSHOT_RETENTION=%s: the drain doesn't start and no tick runs", async (value) => {
    const { startEventSnapshotRetentionScheduler } = await import("../src/index.js");
    const db = openDb();
    const { rigId } = smallRig(db, "switch", "fresh-launch", 12);
    const { scheduler, counter, ticks } = countedScheduler(db);
    const start = vi.spyOn(scheduler, "start");
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const env = { OPENRIG_EVENT_SNAPSHOT_RETENTION: value };
    expect(eventSnapshotRetentionEnabled(env)).toBe(false);
    expect(startEventSnapshotRetentionScheduler({ eventSnapshotRetentionScheduler: scheduler }, env)).toBe(false);
    expect(start).not.toHaveBeenCalled();
    expect(scheduler.isActive).toBe(false);
    await vi.advanceTimersByTimeAsync(EVENT_SNAPSHOT_RETENTION_INTERVAL_MS * 5);
    expect(counter.ticks).toBe(0);
    expect(ticks).toHaveLength(0);
    expect(countRows(db, rigId, "fresh-launch")).toBe(12);
  });

  it.each<[string, NodeJS.ProcessEnv]>([["unset", {}], ["on", { OPENRIG_EVENT_SNAPSHOT_RETENTION: "on" }]])(
    "with the switch %s the drain starts, and its first tick runs one interval after the start, never synchronously",
    async (_label, env) => {
      const { startEventSnapshotRetentionScheduler } = await import("../src/index.js");
      const db = openDb();
      const { rigId } = smallRig(db, "timer", "fresh-launch", 12);
      const { scheduler, counter, ticks } = countedScheduler(db);
      const start = vi.spyOn(scheduler, "start");
      vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
      expect(startEventSnapshotRetentionScheduler({ eventSnapshotRetentionScheduler: scheduler }, env)).toBe(true);
      expect(start).toHaveBeenCalledWith(EVENT_SNAPSHOT_RETENTION_INTERVAL_MS);
      expect(scheduler.isActive).toBe(true);
      expect(counter.ticks).toBe(0);
      await vi.advanceTimersByTimeAsync(EVENT_SNAPSHOT_RETENTION_INTERVAL_MS - 1);
      expect(counter.ticks).toBe(0);
      expect(countRows(db, rigId, "fresh-launch")).toBe(12);
      await vi.advanceTimersByTimeAsync(1);
      expect(counter.ticks).toBe(1);
      await Promise.all(ticks);
      expect(countRows(db, rigId, "fresh-launch")).toBe(10);
      await scheduler.stop();
      expect(scheduler.isActive).toBe(false);
    },
  );

  /** A scheduler whose first yield is held until `release()`: the tick in flight waits there. */
  function heldScheduler(db: Database.Database) {
    let release!: () => void;
    const held = new Promise<void>((resolve) => { release = resolve; });
    const state = { pauses: 0 };
    const steps: EventRetentionStep[] = [];
    const scheduler = new EventSnapshotRetentionScheduler({
      db, now: () => 0, log: (step) => steps.push(step),
      yieldLoop: () => (state.pauses++ === 0 ? held : Promise.resolve()),
    });
    return { scheduler, release, state, steps };
  }
  const turns = async (n: number) => { for (let i = 0; i < n; i++) await new Promise<void>((resolve) => setImmediate(resolve)); };

  it("stop() waits for the tick in flight, which ends at its next step and deletes nothing after the stop", async () => {
    const db = openDb();
    const stamp = stamper();
    const { rigId } = smallRig(db, "stop", "fresh-launch", 12, stamp);
    const rig = new CaseRig(db, "stop-2", stamp);
    rig.series("handover", 12, () => rig.capture([], {}));
    const { scheduler, release, state, steps } = heldScheduler(db);
    const run = scheduler.tick();
    expect(state.pauses).toBe(1); // the first read step ran and the tick waits at its yield
    let stopped = false;
    const stopping = scheduler.stop().then(() => { stopped = true; });
    await turns(5);
    expect(stopped).toBe(false);
    release();
    await stopping;
    expect(stopped).toBe(true);
    expect(await run).toMatchObject({ deleted: 0 });
    expect(steps.map((step) => step.step)).toEqual(["read"]);
    expect(countRows(db, rigId, "fresh-launch")).toBe(12);
    expect(countRows(db, rig.rigId, "handover")).toBe(12);
    expect(await scheduler.tick()).toBeNull(); // no tick after the stop
  });

  it("the shutdown phase waits for stop(), and so for the tick in flight", async () => {
    const { eventSnapshotRetentionShutdownPhase } = await import("../src/index.js");
    const db = openDb();
    const { rigId } = smallRig(db, "shutdown", "fresh-launch", 12);
    const { scheduler, release, state } = heldScheduler(db);
    const stop = vi.spyOn(scheduler, "stop");
    const run = scheduler.tick();
    expect(state.pauses).toBe(1);
    const [name, phase] = eventSnapshotRetentionShutdownPhase({ eventSnapshotRetentionScheduler: scheduler });
    expect(name).toBe("event-snapshot-retention");
    let done = false;
    const shutdown = Promise.resolve(phase()).then(() => { done = true; });
    expect(stop).toHaveBeenCalledTimes(1);
    await turns(5);
    expect(done).toBe(false);
    release();
    await shutdown;
    expect(done).toBe(true);
    expect(await run).toMatchObject({ deleted: 0 });
    expect(countRows(db, rigId, "fresh-launch")).toBe(12);
    // The phase hands the shutdown the very promise stop() returns, and is a no-op without a drain.
    const pending = new Promise<void>(() => {});
    const fake = { stop: vi.fn(() => pending) };
    expect(eventSnapshotRetentionShutdownPhase({ eventSnapshotRetentionScheduler: fake })[1]()).toBe(pending);
    expect(eventSnapshotRetentionShutdownPhase({})[1]()).toBeUndefined();
  });
});
