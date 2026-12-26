// The read worker's side of read-off-loop.ts: it runs here, on the worker thread, and never on the event loop. Each
// job is the same read function the synchronous path calls on the main handle, given a read-only connection instead;
// what it returns is plain data, so it crosses the thread by structured clone.
import Database from "better-sqlite3";
import type { RigArchiveFilter } from "./rig-repository.js";
import { readPsBaseAt, type PsBaseRig } from "./ps-projection.js";
import { readRigSummaryEntries, type RigSummaryEntry } from "./rig-summary-projection.js";
import { queryUsageSeries, type UsageSeriesQuery } from "./usage-series.js";
import { readPromptRefusalCandidates } from "./queue-wake-ladder.js";
import { AgentActivityStore } from "./agent-activity-store.js";
import { SessionRegistry } from "./session-registry.js";
import type { EventBus } from "./event-bus.js";

interface Jobs {
  psBase: {
    args: { filter: RigArchiveFilter | undefined; now: number | null; periodicSnapshotActive: boolean; hookFreshnessMs: number | null; eventRewrites: number };
    result: { now: number; rigs: PsBaseRig[] };
  };
  rigSummaries: { args: { filter: RigArchiveFilter }; result: RigSummaryEntry[] };
  /** The rows already serialized: up to 10,000 of them would cost the loop more to clone and serialize than to read. */
  usageSeriesJson: { args: UsageSeriesQuery; result: string };
  promptRefusalCandidates: { args: Record<string, never>; result: Array<{ qitem_id: string; destination_session: string }> };
}

export type ReadJobName = keyof Jobs;
export type ReadJobArgs<J extends ReadJobName> = Jobs[J]["args"];
export type ReadJobResult<J extends ReadJobName> = Jobs[J]["result"];

// The hook reads publish nothing; a store needs a bus only to write.
const NO_EVENTS = { emit: () => undefined } as unknown as EventBus;

/** The daemon's hook store, wired as startup wires it (the occupant-generation gate and, since the v0.7.18, the
 *  adoption rule from the session registry, #3365), on the worker's connection. */
// The store lives as long as the connection: its window memo is what spares re-reading up to 200 hook payloads per seat
// on every ps. A store built per job always started empty.
const hookStores = new WeakMap<Database.Database, { store: AgentActivityStore; freshnessMs: number; eventRewrites: number }>();
function hookStore(db: Database.Database, freshnessMs: number, eventRewrites: number): AgentActivityStore {
  const kept = hookStores.get(db);
  if (kept && kept.freshnessMs === freshnessMs && kept.eventRewrites === eventRewrites) return kept.store;
  const sessions = new SessionRegistry(db);
  const store = new AgentActivityStore({
    db,
    eventBus: NO_EVENTS,
    freshnessMs,
    resolveOccupantGeneration: (nodeId) => sessions.currentOccupantTenure(nodeId)?.generationUuid ?? null,
    isRegisteredOccupantGeneration: (nodeId, generation) => sessions.isOccupantGenerationRegistered(nodeId, generation),
    isOccupantContinuedByAdoption: (nodeId, generation) => sessions.isOccupantContinuedByAdoption(nodeId, generation),
  });
  hookStores.set(db, { store, freshnessMs, eventRewrites });
  return store;
}

const JOBS: { [J in ReadJobName]: (db: Database.Database, args: ReadJobArgs<J>) => ReadJobResult<J> } = {
  psBase: (db, { filter, now, periodicSnapshotActive, hookFreshnessMs, eventRewrites }) => readPsBaseAt(db, filter, {
    now, periodicSnapshotActive, hooks: hookFreshnessMs === null ? null : hookStore(db, hookFreshnessMs, eventRewrites),
  }),
  rigSummaries: (db, { filter }) => readRigSummaryEntries(db, filter),
  usageSeriesJson: (db, query) => JSON.stringify(queryUsageSeries(db, query)),
  promptRefusalCandidates: (db) => readPromptRefusalCandidates(db),
};

// One read-only connection per database file, kept for the worker's life: opening one costs a schema read, and between
// jobs it holds no snapshot (each job ends its read transaction), so it never keeps the WAL from checkpointing.
const connections = new Map<string, Database.Database>();

function connection(file: string): Database.Database {
  let db = connections.get(file);
  if (!db) {
    db = new Database(file, { readonly: true, fileMustExist: true });
    connections.set(file, db);
  }
  return db;
}

/** Runs one job inside one read transaction, so every query of a projection reads the same snapshot. */
export function runReadJob<J extends ReadJobName>(file: string, job: J, args: ReadJobArgs<J>): ReadJobResult<J> {
  const run = JOBS[job];
  if (!run) throw new Error(`unknown read job ${JSON.stringify(job)}`);
  const db = connection(file);
  db.exec("BEGIN");
  try {
    return run(db, args);
  } finally {
    if (db.inTransaction) db.exec("ROLLBACK");
  }
}
