import type Database from "better-sqlite3";

/** #1933 follow-up: a person's deliberate clear of a held row's own timer (one `queue_park_wake_retirements` row per
 *  clear) ends that arm's currency exactly as leaving `blocked` does, so every reader of "the row's current wake"
 *  agrees. A later park that arms a new wake writes a newer arm, which is current again. A schema without the table
 *  (before its migration) has no retirements. */
// Cached per database handle on the first call, so a call made before migration 208 ran on that handle caches `false`.
const retirementTables = new WeakMap<Database.Database, boolean>();
export function hasParkWakeRetirements(db: Database.Database | undefined): boolean {
  if (!db) return false;
  let has = retirementTables.get(db);
  if (has === undefined) {
    has = db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'queue_park_wake_retirements'").get() !== undefined;
    retirementTables.set(db, has);
  }
  return has;
}

/** SQL: the arm aliased `alias` has no later retirement. Empty on a schema without the table. */
export function parkWakeNotRetiredSql(db: Database.Database | undefined, alias = "w"): string {
  return hasParkWakeRetirements(db) ? `AND NOT EXISTS (
      SELECT 1 FROM queue_park_wake_retirements r
       WHERE r.qitem_id = ${alias}.qitem_id AND r.transition_id > ${alias}.transition_id
    )` : "";
}

// T-007715 (the redesign of the openrig#9): THE rule for "the arm of a row's current park", in one place.
//
// A park's wake is the `armed` record written on the transition that parked the row (queue_transition_wakes). It
// belongs to the row's CURRENT park only while it is the row's latest arm AND the row has not left `blocked` since:
// a row that went back to in-progress (or anywhere else) and was parked again with no wake of its own (a gate, a
// person) wrote no arm, so the earlier arm is a past park's. Note-only transitions (a wake receipt, a ladder marker,
// a blocker custody move) stay `blocked` and keep the arm current; so does a re-park blocked → blocked with no wake.
//
// This rule says only which arm is current. What consumes it (a fire, a retained or failed attempt) stays each
// reader's own rule: a repeating job and an attachment are consumed differently on purpose.
//
// Two forms of the same rule: an SQL predicate for the readers that select by set (by job, by seat), and a per-row
// lookup. The mechanisms that run AFTER a row's exit transition is appended (the retire of a park timer, the
// supersede on a re-park, the retire inside routeInTransaction) read the raw latest arm instead
// (QueueWakeRepository.getStatus): with this rule they would find nothing, and a one-shot timer would never be
// retired. Anything that asks while the row is still parked (rerouteParked, the reuse of a wait on a re-park) reads
// this rule.
//
// An arm whose transition is no longer in queue_transitions (retention archived the closed row's history, and a
// reopen parked it again with no wake) is a past park's too.
//
// T-027576 (the rebase on v0.7.28): every form reads the LOCAL wakes, as the upstream's QueueWakeRepository does since
// #3917: a wake record a queue transfer imported (queue_transfer_transition_origins) is the source host's history, never
// an arm of a park here. The SQL forms take that source from their caller (localQueueWakeSource, once per reader), and
// the latest-arm subquery reads the same source as the outer row, so an imported arm is neither current nor "latest".
// "Raw" above means without the current-park rule, not without this filter.

const SQL_ALIAS = /^[A-Za-z_][A-Za-z0-9_]*$/;

function alias(w: string): string {
  if (!SQL_ALIAS.test(w)) throw new Error(`current park arm: invalid SQL alias ${JSON.stringify(w)}`);
  return w;
}

const WAKES_TABLE = "queue_transition_wakes";
/** The local wake records: every record but those a queue transfer imported (#3917). */
export const LOCAL_WAKES_SQL =
  "(SELECT * FROM queue_transition_wakes WHERE transition_id NOT IN (SELECT transition_id FROM queue_transfer_transition_origins))";

/** A wake source is one of the two forms localQueueWakeSource returns, never other SQL. */
function wakeSource(source: string): string {
  if (source !== WAKES_TABLE && source !== LOCAL_WAKES_SQL) throw new Error("current park arm: invalid wake source");
  return source;
}

/** SQL predicate: the wake record aliased `w` (read from `source`) is its row's latest arm in that same source. */
export function latestParkArmSql(w: string, source: string = WAKES_TABLE): string {
  const a = alias(w);
  return `${a}.transition_id = (
    SELECT MAX(${a}_cpa_latest.transition_id) FROM ${wakeSource(source)} ${a}_cpa_latest
     WHERE ${a}_cpa_latest.qitem_id = ${a}.qitem_id AND ${a}_cpa_latest.phase = 'armed'
  )`;
}

/** SQL predicate: the row of the queue_transition_wakes row aliased `w` has not left `blocked` since that record. */
export function parkUnbrokenSinceSql(w: string): string {
  const a = alias(w);
  return `NOT EXISTS (
    SELECT 1 FROM queue_transitions ${a}_cpa_left
     WHERE ${a}_cpa_left.qitem_id = ${a}.qitem_id AND ${a}_cpa_left.transition_id > ${a}.transition_id
       AND ${a}_cpa_left.state <> 'blocked'
  )`;
}

/** SQL predicate: the wake record aliased `w` is the arm of its row's current park. `source` is the one the reader
 *  selects `w` from (localQueueWakeSource): the latest-arm subquery reads it too. `db` says whether the schema has the
 *  park-wake retirements (#4353, migration 208): an arm a deliberate clear retired (`rig queue clear-timer`) is no
 *  longer the current park's, for every reader of this rule, as the upstream's readers read it (parkWakeNotRetiredSql).
 *  v0.8.0 port (T-035222): the retirement is part of the one rule, not added by each reader. */
export function currentParkArmSql(db: Database.Database | undefined, w: string, source: string = WAKES_TABLE): string {
  const a = alias(w);
  return `${a}.phase = 'armed' AND ${latestParkArmSql(a, source)} AND ${parkUnbrokenSinceSql(a)}
    AND EXISTS (SELECT 1 FROM queue_transitions ${a}_cpa_own WHERE ${a}_cpa_own.transition_id = ${a}.transition_id)
    ${parkWakeNotRetiredSql(db, a)}`;
}

export interface CurrentParkArmRow {
  transition_id: number;
  qitem_id: string;
  phase: string;
  wake_kind: string;
  wake_ref: string;
  delivery_status: string | null;
}

/** The arm of the row's current park among the local wakes, or undefined (never parked with a wake, or parked again
 *  since with none). `source` defaults to localQueueWakeSource(db); a reader that holds it passes it. */
export function currentParkArm(db: Database.Database, qitemId: string, source: string = localQueueWakeSource(db)): CurrentParkArmRow | undefined {
  const s = wakeSource(source);
  return db.prepare(`SELECT * FROM ${s} w WHERE w.qitem_id = ? AND ${currentParkArmSql(db, "w", s)}`)
    .get(qitemId) as CurrentParkArmRow | undefined;
}

/** The blocked rows whose current park is attached to `jobId` (`--wake-watchdog`) and has not consumed it yet. A
 *  retained attempt never consumes an attachment; a failed one consumes it only when `repeating` is false (a one-shot
 *  timer; a repeating wait retries). This is the attachment's consumption rule, not the current-arm rule above. */
export function liveWatchdogAttachments(
  db: Database.Database, jobId: string, repeating: boolean, source: string = localQueueWakeSource(db),
): Array<{ qitemId: string; state: string }> {
  const s = wakeSource(source);
  return db.prepare(
    `SELECT DISTINCT w.qitem_id, q.state
       FROM ${s} w
       JOIN queue_items q ON q.qitem_id = w.qitem_id
      WHERE w.wake_ref = ? AND w.wake_kind = 'watchdog' AND q.state = 'blocked'
        AND ${currentParkArmSql(db, "w", s)}
        AND NOT EXISTS (
          SELECT 1 FROM ${s} f
           WHERE f.qitem_id = w.qitem_id AND f.phase = 'fired'
             AND f.wake_ref = w.wake_ref AND f.transition_id > w.transition_id
             AND (f.delivery_status IS NULL OR f.delivery_status != 'retained')
             AND (? = 0 OR f.delivery_status IS NULL OR (
               f.delivery_status != 'failed' AND f.delivery_status NOT LIKE 'failed:%'
             ))
        )`,
  ).all(jobId, repeating ? 1 : 0).map((row) => {
    const r = row as { qitem_id: string; state: string };
    return { qitemId: r.qitem_id, state: r.state };
  });
}

// #3441 (upstream): the same boundary as parkUnbrokenSinceSql (no later transition that left `blocked`), as an SQL
// suffix on a reader aliased `w` that already selects the latest arm. The readers upstream bounds this way (the
// latest watchdog receipt, live attachments, currentParkTimerIds, the waiting view, the execution view) keep their
// earlier selection when that added read fails. It does not apply the fork's own-transition check (an archived arm),
// which only the fork's readers above apply.
/** Missing new history evidence keeps the prior wake selection. If that
 * selection also fails, its original failure still reaches the caller. */
export function readWithCurrentParkBoundary<T>(read: (boundary: string) => T, db?: Database.Database): T {
  const retirement = parkWakeNotRetiredSql(db);
  try {
    return read(`AND NOT EXISTS (
      SELECT 1 FROM queue_transitions t
       WHERE t.qitem_id = w.qitem_id AND t.transition_id > w.transition_id AND t.state <> 'blocked'
    ) ${retirement}`);
  } catch {
    return read(retirement);
  }
}

export function localQueueWakeSource(db: Database.Database): string {
  return db.prepare("SELECT 1 FROM sqlite_master WHERE name = 'queue_transfer_transition_origins'").get()
    ? LOCAL_WAKES_SQL
    : WAKES_TABLE;
}
