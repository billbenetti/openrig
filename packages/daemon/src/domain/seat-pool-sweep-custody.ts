import type Database from "better-sqlite3";
import { parse as parseYaml } from "yaml";
import { parseSeatPoolSpec, SEAT_POOL_NO_SEAT_GRACE_DEFAULT_SECONDS } from "./policies/fork-seat-pool.js";

/** What the stuck sweep reads of one active seat pool to tell whether a row waiting for its model is the pool's to move. */
interface PoolQueueFacts {
  dispatchTag: string;
  /** A seat of the pool is live, with its node present. A seat still being added doesn't count: an add that keeps
   *  failing would hold the queue forever. */
  hasSeat: boolean;
  /** When the pool last had a seat: the latest retirement of a seat it launched (seat_pool_launched in the job's
   *  history) or adopted, or else its registration. A seat retired before it was launched never counts. */
  lastSeatMs: number;
  graceMs: number;
}

/**
 * The rows waiting in an active seat pool's queue (T-007029, mvschwarz/openrig#2988): a row addressed to the pool's
 * model seat and carrying its dispatch_tag is the pool's to move to a seat, so the stuck sweep files no
 * unclaimed-obligation finding for it while the pool is active, not draining, and has a live seat or had one
 * within `no_seat_grace_s`; its rows are matched on every address of the model, as the pool's dispatch reads them. A pool without a dispatch_tag moves every row to its model and can't tell its
 * queue from the model's own work, so it holds none. Read once per sweep pass; anything unreadable holds nothing, so
 * the sweep's finding stays.
 */
export function seatPoolQueueCustody(
  db: Database.Database, nowMs: number, addressesOf: (sessionName: string) => string[] = (name) => [name],
): (row: { destinationSession: string | null; tags?: string[] | null }) => boolean {
  const pools = new Map<string, PoolQueueFacts[]>();
  try {
    const tables = new Set((db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('watchdog_jobs', 'seat_pool_slots', 'nodes')")
      .all() as Array<{ name: string }>).map((t) => t.name));
    if (tables.size === 3) {
      const jobs = db.prepare("SELECT job_id, spec_yaml, target_session, registered_at FROM watchdog_jobs WHERE policy = 'seat-pool' AND state = 'active'")
        .all() as Array<{ job_id: string; spec_yaml: string; target_session: string; registered_at: string }>;
      const seat = db.prepare(
        `SELECT 1 FROM seat_pool_slots s JOIN nodes n ON n.id = s.node_id
          WHERE s.pool_job_id = ? AND s.retired_at IS NULL AND s.phase = 'live' LIMIT 1`,
      );
      const hasHistory = !!db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'watchdog_history'").get();
      // A retired seat counts as one the pool had only if it was adopted (op_id null) or the pool launched it. A history
      // entry the retention already removed reads as never launched: the finding comes sooner, never later.
      const lastRetired = db.prepare(
        `SELECT MAX(s.retired_at) AS at FROM seat_pool_slots s
          WHERE s.pool_job_id = ? AND s.retired_at IS NOT NULL
            AND (s.op_id IS NULL${hasHistory ? ` OR EXISTS (SELECT 1 FROM watchdog_history h
                   WHERE h.job_id = s.pool_job_id AND h.skip_reason = 'seat_pool_launched'
                     AND json_extract(h.evaluation_notes, '$.slot') = s.logical_id)` : ""})`,
      );
      for (const job of jobs) {
        const parsed = parseYaml(job.spec_yaml) as { context?: unknown } | null;
        const context = parsed && typeof parsed.context === "object" && parsed.context !== null ? parsed.context as Record<string, unknown> : {};
        const pool = parseSeatPoolSpec(context);
        if (!("spec" in pool) || pool.spec.drain || !pool.spec.dispatchTag) continue;
        const retired = Date.parse((lastRetired.get(job.job_id) as { at: string | null }).at ?? "");
        const registered = Date.parse(job.registered_at);
        const facts: PoolQueueFacts = {
          dispatchTag: pool.spec.dispatchTag,
          hasSeat: !!seat.get(job.job_id),
          lastSeatMs: Math.max(Number.isFinite(retired) ? retired : -Infinity, Number.isFinite(registered) ? registered : -Infinity),
          graceMs: (pool.spec.noSeatGraceSeconds ?? SEAT_POOL_NO_SEAT_GRACE_DEFAULT_SECONDS) * 1000,
        };
        // Every address of the model, as the pool's dispatch reads them (readPendingRows).
        for (const address of new Set([job.target_session, ...addressesOf(job.target_session)])) {
          pools.set(address, [...(pools.get(address) ?? []), facts]);
        }
      }
    }
  } catch {
    pools.clear();
  }
  return (row) => {
    if (!row.destinationSession) return false;
    const tags = row.tags ?? [];
    return (pools.get(row.destinationSession) ?? []).some((pool) =>
      tags.includes(pool.dispatchTag) && (pool.hasSeat || nowMs - pool.lastSeatMs <= pool.graceMs));
  };
}
