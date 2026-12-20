// T-035222 (port 0.8.0, F1): the erase of a queue row must clear the fork's blocked_on (migration 174) in BOTH
// queue_transitions and queue_transitions_archive, and leave the gates of rows it didn't erase, ARQUITETURA §3.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import Database from "better-sqlite3";
import { EventBus } from "../src/domain/event-bus.js";
import { OutboxHandler } from "../src/domain/outbox-handler.js";
import { QueueRepository } from "../src/domain/queue-repository.js";
import { QueueTransitionLog } from "../src/domain/queue-transition-log.js";
import { eraseQueue } from "../src/domain/queue-erasure.js";
import { runQueueRetentionSweep } from "../src/domain/queue-retention.js";
import { createAllMigrationsTestDb } from "./helpers/test-db-template.js";

const NOW = "2026-11-09T12:00:00.000Z";
const ago = (days: number) => new Date(Date.parse(NOW) - days * 86_400_000).toISOString();
const A = "a-one@n-acct";
const B = "b-two@n-acct";

let db: Database.Database;
let repo: QueueRepository;
let log: QueueTransitionLog;
beforeEach(() => {
  db = createAllMigrationsTestDb();
  repo = new QueueRepository(db, new EventBus(db));
  repo.attachOutbox(new OutboxHandler(db));
  log = new QueueTransitionLog(db);
});
afterEach(() => db.close());

/** A row parked on `gate`, closed and aged so retention moves its whole history to the archive. */
async function archivedParkedRow(id: string, gate: string): Promise<void> {
  await repo.create({ qitemId: id, sourceSession: A, destinationSession: B, body: `${id} body` });
  log.append({ qitemId: id, state: "blocked", actorSession: B, blockedOn: gate });
  log.append({ qitemId: id, state: "done", actorSession: B });
  db.prepare("UPDATE queue_transitions SET ts = ? WHERE qitem_id = ?").run(ago(40), id);
  db.prepare("UPDATE queue_items SET state = 'done', ts_updated = ? WHERE qitem_id = ?").run(ago(40), id);
}

/** A row parked on `gate` whose transitions stay in the active table. */
async function activeParkedRow(id: string, gate: string): Promise<void> {
  await repo.create({ qitemId: id, sourceSession: A, destinationSession: B, body: `${id} body` });
  log.append({ qitemId: id, state: "blocked", actorSession: B, blockedOn: gate });
}

function gates(table: "queue_transitions" | "queue_transitions_archive", id: string): Array<string | null> {
  return (db.prepare(`SELECT blocked_on AS g FROM ${table} WHERE qitem_id = ? AND state = 'blocked' ORDER BY transition_id`)
    .all(id) as Array<{ g: string | null }>).map((row) => row.g);
}

/** Builds: e-both (an archived park plus a later active park), e-active (active park only), k-both (same shape as
 *  e-both, never erased). Returns after checking every gate was written where the test expects it. */
async function fixture(): Promise<void> {
  await archivedParkedRow("e-both", "external:e-both-archived");
  await archivedParkedRow("k-both", "external:k-both-archived");
  const swept = await runQueueRetentionSweep(db, { nowIso: NOW, transitionsRetentionDays: 1 });
  expect(swept.archivedQitems).toBe(2);
  // A note-like re-park after the archive lands in the active table again.
  log.append({ qitemId: "e-both", state: "blocked", actorSession: B, blockedOn: "external:e-both-active" });
  log.append({ qitemId: "k-both", state: "blocked", actorSession: B, blockedOn: "external:k-both-active" });
  await activeParkedRow("e-active", "external:e-active");

  expect(gates("queue_transitions_archive", "e-both")).toEqual(["external:e-both-archived"]);
  expect(gates("queue_transitions", "e-both")).toEqual(["external:e-both-active"]);
  expect(gates("queue_transitions", "e-active")).toEqual(["external:e-active"]);
  expect(gates("queue_transitions_archive", "k-both")).toEqual(["external:k-both-archived"]);
  expect(gates("queue_transitions", "k-both")).toEqual(["external:k-both-active"]);
}

describe("erase clears blocked_on in both transition tables (T-035222)", () => {
  it("a scrub by id sets blocked_on NULL in queue_transitions and queue_transitions_archive for the erased rows only", async () => {
    await fixture();
    const report = await eraseQueue(db, {
      scope: { kind: "ids", entries: [{ qitemId: "e-both", action: "scrub" }, { qitemId: "e-active", action: "scrub" }] },
      apply: true,
      nowIso: NOW,
    });
    expect(report.qitems.map((q) => q.qitemId).sort()).toEqual(["e-active", "e-both"]);

    // The erased rows keep their transitions (a scrub), but no gate in either table.
    expect(gates("queue_transitions_archive", "e-both")).toEqual([null]);
    expect(gates("queue_transitions", "e-both")).toEqual([null]);
    expect(gates("queue_transitions", "e-active")).toEqual([null]);
    expect((db.prepare(`SELECT COUNT(*) AS n FROM queue_transitions WHERE qitem_id IN ('e-both', 'e-active') AND blocked_on IS NOT NULL`)
      .get() as { n: number }).n).toBe(0);
    expect((db.prepare(`SELECT COUNT(*) AS n FROM queue_transitions_archive WHERE qitem_id IN ('e-both', 'e-active') AND blocked_on IS NOT NULL`)
      .get() as { n: number }).n).toBe(0);

    // The row not erased keeps its gates in both tables.
    expect(gates("queue_transitions_archive", "k-both")).toEqual(["external:k-both-archived"]);
    expect(gates("queue_transitions", "k-both")).toEqual(["external:k-both-active"]);
  });

  it("a dry run leaves every gate in both tables", async () => {
    await fixture();
    const report = await eraseQueue(db, {
      scope: { kind: "ids", entries: [{ qitemId: "e-both", action: "scrub" }, { qitemId: "e-active", action: "scrub" }] },
      apply: false,
      nowIso: NOW,
    });
    expect(report.applied).toBe(false);
    expect(gates("queue_transitions_archive", "e-both")).toEqual(["external:e-both-archived"]);
    expect(gates("queue_transitions", "e-both")).toEqual(["external:e-both-active"]);
    expect(gates("queue_transitions", "e-active")).toEqual(["external:e-active"]);
  });
});
