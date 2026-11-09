// The seat-pool policy: elastic seats cloned from one model member.
//
// A pool job targets its model seat (`<pod>-<member>@<rig>`) and keeps between `min` and `max` extra seats beside it,
// named `<member>-s<n>`. Evaluation is pure planning: it reads the pool's state through an injected reader, decides
// what should change (add N seats, finish starting a seat, drain a free seat, remove a seat, move a waiting row to a
// free seat, wake a seat holding a waiting row, reap a seat that stopped working) and hands those intents to the
// executor, which applies them outside the scheduler tick (fork-seat-pool-executor.ts). The policy itself never creates,
// launches, stops, removes, moves or sends anything, so one slow launch can't hold every other job's evaluation.

import type { Policy, PolicyEvaluation, PolicyJob } from "./types.js";

export const SEAT_POOL_POLICY_NAME = "seat-pool";

/** A command the executor runs: an argv (never a shell string) and how long it may take. */
export interface SeatPoolCommand {
  argv: string[];
  timeoutSeconds: number;
}

export interface SeatPoolSpec {
  min: number;
  max: number;
  cooldownSeconds: number;
  idleGraceSeconds: number;
  /** How long a pending row waits for the seat it is addressed to before the pool moves it or wakes that seat. */
  dispatchAfterSeconds: number;
  /** True empties the pool as its seats become free, and adds none: the kill switch. */
  drain: boolean;
  /** Existing seats (logical ids) this pool takes over, so they are counted and drained like its own. */
  adopt: string[];
  /** Absolute working directory for a new seat; `{slot}` (required) and `{rig}` are replaced. */
  cwdTemplate: string;
  /** Prints `{"desired": N}`: how many extra seats the pool should have. Absent: the rows waiting for a seat. */
  demandCmd: SeatPoolCommand | null;
  /** Must exit 0 before a free seat is stopped and removed. */
  releaseCmd: SeatPoolCommand | null;
  /** Runs after a seat is added and before its first launch, so it can prepare the seat's working directory. */
  prepareCmd: SeatPoolCommand | null;
  /** Runs before the rows of a seat whose session is gone are moved, so the work they track can be released. */
  reapCmd: SeatPoolCommand | null;
  /** How long a live seat out of usage, waiting for input or working may go without an activity change before the
   *  pool takes it out (only with its release command's consent); null: never. */
  stuckAfterSeconds: number | null;
}

const SPEC_KEYS = new Set([
  "min", "max", "cooldown_s", "idle_grace_s", "dispatch_after_s", "stuck_after_s", "drain", "adopt", "cwd_template",
  "demand_cmd", "release_cmd", "prepare_cmd", "reap_cmd",
]);
const DEFAULT_COOLDOWN_SECONDS = 60;
const DEFAULT_IDLE_GRACE_SECONDS = 300;
const DEFAULT_DISPATCH_AFTER_SECONDS = 60;
const DEFAULT_COMMAND_TIMEOUT_SECONDS = 60;

type SpecProblem = { field: string; message: string };

function wholeNumber(value: unknown, field: string, fallback?: number): number | SpecProblem {
  if (value === undefined && fallback !== undefined) return fallback;
  return Number.isInteger(value) && (value as number) >= 0
    ? value as number
    : { field, message: `seat-pool: ${field} must be a whole number of 0 or more` };
}

function command(value: unknown, field: string): SeatPoolCommand | null | SpecProblem {
  if (value === undefined) return null;
  const problem = { field, message: `seat-pool: ${field} must be { argv: [program, ...args], timeout_s: <seconds> }` };
  if (!value || typeof value !== "object" || Array.isArray(value)) return problem;
  const record = value as Record<string, unknown>;
  if (Object.keys(record).some((key) => key !== "argv" && key !== "timeout_s")) return problem;
  const argv = record["argv"];
  if (!Array.isArray(argv) || argv.length === 0 || argv.some((part) => typeof part !== "string") || !(argv[0] as string).trim()) return problem;
  const timeout = record["timeout_s"] ?? DEFAULT_COMMAND_TIMEOUT_SECONDS;
  if (!Number.isInteger(timeout) || (timeout as number) <= 0) {
    return { field: `${field}.timeout_s`, message: `seat-pool: ${field}.timeout_s must be a positive whole number of seconds` };
  }
  return { argv: argv as string[], timeoutSeconds: timeout as number };
}

const isProblem = (value: unknown): value is SpecProblem =>
  !!value && typeof value === "object" && "message" in value && "field" in value;

/** The spec in the job's `context:` block, or what is wrong with it. Registration and update check it the same way. */
export function parseSeatPoolSpec(context: Record<string, unknown>): { spec: SeatPoolSpec } | { problem: SpecProblem } {
  const unknown = Object.keys(context).filter((key) => !SPEC_KEYS.has(key));
  if (unknown.length > 0) {
    return { problem: { field: unknown[0]!, message: `seat-pool: unknown field ${unknown.join(", ")}; known fields are ${[...SPEC_KEYS].join(", ")}` } };
  }
  const min = wholeNumber(context["min"], "min", 0);
  const max = wholeNumber(context["max"], "max");
  const cooldownSeconds = wholeNumber(context["cooldown_s"], "cooldown_s", DEFAULT_COOLDOWN_SECONDS);
  const idleGraceSeconds = wholeNumber(context["idle_grace_s"], "idle_grace_s", DEFAULT_IDLE_GRACE_SECONDS);
  const dispatchAfterSeconds = wholeNumber(context["dispatch_after_s"], "dispatch_after_s", DEFAULT_DISPATCH_AFTER_SECONDS);
  for (const value of [min, max, cooldownSeconds, idleGraceSeconds, dispatchAfterSeconds]) if (isProblem(value)) return { problem: value };
  if ((max as number) < (min as number)) return { problem: { field: "max", message: "seat-pool: max must be at least min" } };
  const stuckAfterSeconds = context["stuck_after_s"] ?? null;
  if (stuckAfterSeconds !== null && (!Number.isInteger(stuckAfterSeconds) || (stuckAfterSeconds as number) <= 0)) {
    return { problem: { field: "stuck_after_s", message: "seat-pool: stuck_after_s must be a positive whole number of seconds" } };
  }
  const drain = context["drain"] ?? false;
  if (typeof drain !== "boolean") return { problem: { field: "drain", message: "seat-pool: drain must be true or false" } };
  const adopt = context["adopt"] ?? [];
  if (!Array.isArray(adopt) || adopt.some((id) => typeof id !== "string" || !id.trim())) {
    return { problem: { field: "adopt", message: "seat-pool: adopt must be a list of logical ids" } };
  }
  const cwdTemplate = context["cwd_template"];
  if (typeof cwdTemplate !== "string" || !cwdTemplate.startsWith("/") || !cwdTemplate.includes("{slot}")) {
    return { problem: { field: "cwd_template", message: "seat-pool: cwd_template must be an absolute path containing {slot}, so no two seats share a working directory" } };
  }
  const placeholder = cwdTemplate.match(/\{(?!slot\}|rig\})[^}]*\}/);
  if (placeholder) return { problem: { field: "cwd_template", message: `seat-pool: cwd_template may use only {slot} and {rig} (found ${placeholder[0]})` } };
  const commands: Record<string, SeatPoolCommand | null> = {};
  for (const field of ["demand_cmd", "release_cmd", "prepare_cmd", "reap_cmd"]) {
    const parsed = command(context[field], field);
    if (isProblem(parsed)) return { problem: parsed };
    commands[field] = parsed;
  }
  return {
    spec: {
      min: min as number, max: max as number, cooldownSeconds: cooldownSeconds as number, idleGraceSeconds: idleGraceSeconds as number,
      dispatchAfterSeconds: dispatchAfterSeconds as number, drain, adopt: [...new Set(adopt as string[])], cwdTemplate,
      demandCmd: commands["demand_cmd"]!, releaseCmd: commands["release_cmd"]!, prepareCmd: commands["prepare_cmd"]!,
      reapCmd: commands["reap_cmd"]!, stuckAfterSeconds: stuckAfterSeconds as number | null,
    },
  };
}

/** What the spec lacks to be evaluated, or null. A job update checks a new spec with this too. */
export function seatPoolSpecProblem(spec: Pick<PolicyJob, "context">): SpecProblem | null {
  const parsed = parseSeatPoolSpec(spec.context);
  return "problem" in parsed ? parsed.problem : null;
}

export function slotWorkingDirectory(template: string, rigName: string, slotMemberId: string): string {
  return template.replaceAll("{slot}", slotMemberId).replaceAll("{rig}", rigName);
}

/** `adding`: recorded, the add not yet confirmed. `added`: the node exists without a session. `live`: launched and
 *  admitted. `draining`: out of admission, on its way to removal. `retired`: removed, kept so its name is never reused. */
export type SeatPoolSlotPhase = "adding" | "added" | "live" | "draining" | "retired";

export interface SeatPoolModel {
  rigId: string;
  rigName: string;
  podNamespace: string;
  memberId: string;
  logicalId: string;
  nodeId: string;
  sessionName: string;
}

/** Why a seat isn't taking a row, read before the pool moves the row or wakes the seat. `stopped`: no live session
 *  (for a seat of the pool, whatever its account's usage). `usage_limit`: its provider account is out of usage. `needs_input`: a prompt waits for an answer. `idle`: at its
 *  prompt with nothing running in the background. `working`: anything else, including not known. */
export type SeatPoolSeatCause = "stopped" | "usage_limit" | "needs_input" | "idle" | "working";

export interface SeatPoolSlotView {
  slotId: number;
  logicalId: string;
  sessionName: string;
  nodeId: string | null;
  phase: Exclude<SeatPoolSlotPhase, "retired">;
  adopted: boolean;
  /** False once a linked node no longer exists (someone removed it). */
  nodeExists: boolean;
  /** Pending, in-progress and blocked rows addressed to the seat. */
  openRows: number;
  /** Messages the typing guard holds for the seat, not yet delivered. */
  heldMessages: number;
  /** When the seat last became idle at a prompt, with no needs-input and no background shell; null when it isn't. */
  idleSince: string | null;
  /** When the seat's activity last changed; null when not known. */
  stateSince: string | null;
  /** Meaningful for a live seat whose node exists. */
  cause: SeatPoolSeatCause;
  /** A row about the seat's refused release is open: until that row closes the pool leaves the seat as it is, even
   *  if its session ends or it becomes free: it neither reaps nor drains it, nor gives it a row. */
  quarantined: boolean;
}

/** A pending row addressed to the model, to one of the pool's seats or to a seat the pool removed. */
export interface SeatPoolPendingRow {
  qitemId: string;
  /** The session name it is addressed to, as the pool names that seat. */
  destination: string;
  /** When it reached `destination`: its latest reroute, or its creation. */
  waitingSince: string;
  /** Whether the pool already nudged `destination` about this row. */
  nudged: boolean;
}

export interface SeatPoolState {
  model: SeatPoolModel | null;
  /** Why the model isn't taking a row. */
  modelCause: SeatPoolSeatCause;
  restoring: boolean;
  slots: SeatPoolSlotView[];
  /** The spec's adopt entries that exist in the rig and no pool has linked yet. */
  adoptable: Array<{ logicalId: string; nodeId: string }>;
  /** Pending rows addressed to the model, to the pool's seats and to the seats it removed, longest waiting first. */
  pending: SeatPoolPendingRow[];
  /** The demand command's last good answer, when the spec has one. */
  demand: { desired: number; sampledAt: string } | null;
  /** The latest add or removal in this pool. */
  lastScaleAt: string | null;
}

export type SeatPoolIntent =
  | { kind: "adopt"; logicalId: string; nodeId: string }
  | { kind: "add"; count: number }
  /** Finish bringing up a seat that was added but not launched (also after a restart interrupted it). */
  | { kind: "launch"; slotId: number }
  | { kind: "drain"; slotId: number }
  /** Remove a seat that never took work, or forget one whose node is gone. */
  | { kind: "remove"; slotId: number }
  /** Move a waiting row to a free seat, only while it is still pending and addressed to `from`, and wake that seat. */
  | { kind: "dispatch"; qitemId: string; from: string; slotId: number }
  /** Launch a stopped seat (the model or one of the pool's) that holds a waiting row. */
  | { kind: "relaunch"; seat: string; nodeId: string }
  /** Remind an idle seat of a waiting row: once per row and seat. */
  | { kind: "nudge"; seat: string; qitemId: string }
  /** Tell the model's escalation owner that a seat holding waiting rows needs input. */
  | { kind: "escalate"; seat: string; qitemIds: string[] }
  /** Take out a seat that stopped working (see seatPoolReapCause). */
  | { kind: "reap"; slotId: number; why: SeatPoolReapCause };

export interface SeatPoolPlan {
  intents: SeatPoolIntent[];
  /** Why the pool holds, or what it is doing. */
  reason: string;
  /** Extra seats wanted, or null when the pool holds as it is. */
  target: number | null;
  current: number;
}

/** Why a live seat of the pool is to be reaped. `no_session`: its session is gone; its rows go back to the model and
 *  its node is removed. `usage_limit` and `stuck`: it is live but out of usage, or waiting for input or working, with
 *  no activity change for `stuck_after_s`; it is stopped and reaped only if its release command agrees, and is
 *  quarantined otherwise. */
export type SeatPoolReapCause = "no_session" | "usage_limit" | "stuck";

/** Why the seat is to be reaped now, or null. The planner and, just before acting, the executor both ask this. */
export function seatPoolReapCause(spec: Pick<SeatPoolSpec, "stuckAfterSeconds">, slot: SeatPoolSlotView, nowMs: number): SeatPoolReapCause | null {
  if (slot.phase !== "live" || !slot.nodeExists || slot.quarantined) return null;
  if (slot.cause === "stopped") return "no_session";
  if (slot.cause === "idle" || spec.stuckAfterSeconds === null || slot.stateSince === null) return null;
  if (nowMs - Date.parse(slot.stateSince) < spec.stuckAfterSeconds * 1000) return null;
  return slot.cause === "usage_limit" ? "usage_limit" : "stuck";
}

/** Whether the model or a seat of the pool is out of provider usage: the pool then adds and launches nothing. */
export function seatPoolOutOfUsage(state: Pick<SeatPoolState, "modelCause" | "slots">): boolean {
  return state.modelCause === "usage_limit" || state.slots.some((slot) => slot.nodeExists && slot.cause === "usage_limit");
}

/**
 * Pure: the same state and clock always give the same plan.
 *
 * A pending row waits once it has been at its seat for `dispatch_after_s` (since its creation or its latest reroute).
 * A waiting row addressed to the model or to a seat the pool removed goes to a free seat (live, idle at a prompt, no
 * open row, no held message), the longest waiting first; one that finds no free seat is demand. A waiting row the pool
 * doesn't move wakes the seat holding it by why that seat isn't taking it: a stopped seat is launched, an idle one is
 * nudged once for the row, one that needs input is escalated, and one out of usage waits. Only pending rows are read,
 * so a blocked or claimed row is never moved or counted. A seat of the pool whose session is gone is reaped rather
 * than launched, and so is a live one out of usage or stuck past `stuck_after_s` (seatPoolReapCause), even under
 * drain or a usage limit.
 *
 * The target is the demand (the demand command's last answer, or the waiting rows no free seat takes plus the seats
 * holding work), never below the seats holding work plus the seats still starting, clamped to min..max; with `drain`
 * it is 0, and nothing is moved or woken. A demand answer older than `sampleMaxAgeMs` holds the pool's size as it is.
 * While a seat of the pool is out of usage, the pool adds no seat and launches none: neither a stopped seat nor one it
 * added and has not started, which waits as it is (and may still be removed). Only a free seat idle
 * for `idle_grace_s` is drained, the pool's own before adopted ones and the newest first. Adds and new drains wait for
 * `cooldown_s` after the last add or removal, except under `drain`.
 */
export function planSeatPool(spec: SeatPoolSpec, state: SeatPoolState, nowMs: number, sampleMaxAgeMs: number): SeatPoolPlan {
  const hold = (reason: string): SeatPoolPlan => ({ intents: [], reason, target: null, current: state.slots.length });
  if (!state.model) return hold("model_not_found");
  if (state.restoring) return hold("restore_in_progress");
  const model = state.model;

  const intents: SeatPoolIntent[] = [];
  if (!spec.drain) for (const seat of state.adoptable) intents.push({ kind: "adopt", ...seat });

  const present = state.slots.filter((slot) => slot.nodeId === null || slot.nodeExists);
  for (const gone of state.slots.filter((slot) => !present.includes(slot))) intents.push({ kind: "remove", slotId: gone.slotId });
  for (const slot of present.filter((s) => s.phase === "draining")) intents.push({ kind: "drain", slotId: slot.slotId });
  for (const slot of present) {
    const why = seatPoolReapCause(spec, slot, nowMs);
    if (why) intents.push({ kind: "reap", slotId: slot.slotId, why });
  }

  const starting = present.filter((slot) => slot.phase === "adding" || slot.phase === "added");
  const live = present.filter((slot) => slot.phase === "live");
  // A quarantined seat is never free: the pool gives it no row and never drains it.
  const idle = (slot: SeatPoolSlotView) => !slot.quarantined && slot.openRows === 0 && slot.heldMessages === 0 && slot.idleSince !== null;
  const usageLimited = seatPoolOutOfUsage(state);

  const waiting = state.pending.filter((row) => nowMs - Date.parse(row.waitingSince) >= spec.dispatchAfterSeconds * 1000);
  const seatOf = new Map(present.map((slot) => [slot.sessionName, slot]));
  const movable = waiting.filter((row) => !seatOf.has(row.destination));
  const receivers = spec.drain ? [] : live.filter((slot) => idle(slot) && slot.cause === "idle");
  const dispatched = movable.slice(0, receivers.length);
  dispatched.forEach((row, i) => intents.push({ kind: "dispatch", qitemId: row.qitemId, from: row.destination, slotId: receivers[i]!.slotId }));
  const receiving = new Set(receivers.slice(0, dispatched.length));

  if (!spec.drain) {
    const holders = new Map<string, { nodeId: string; cause: SeatPoolSeatCause; rows: SeatPoolPendingRow[] }>();
    for (const row of waiting) {
      if (dispatched.includes(row)) continue;
      const slot = seatOf.get(row.destination);
      // A seat of the pool whose session is gone is reaped, not launched: its rows go back to the model.
      const holder = slot
        ? (slot.phase === "live" && slot.nodeId && slot.cause !== "stopped" ? { nodeId: slot.nodeId, cause: slot.cause } : null)
        : row.destination === model.sessionName ? { nodeId: model.nodeId, cause: state.modelCause } : null;
      if (!holder) continue; // a seat the pool removed: the row waits for a free seat
      const entry = holders.get(row.destination) ?? { ...holder, rows: [] };
      entry.rows.push(row);
      holders.set(row.destination, entry);
    }
    for (const [seat, holder] of holders) {
      if (holder.cause === "stopped" && !usageLimited) intents.push({ kind: "relaunch", seat, nodeId: holder.nodeId });
      else if (holder.cause === "idle") {
        for (const row of holder.rows.filter((r) => !r.nudged)) intents.push({ kind: "nudge", seat, qitemId: row.qitemId });
      } else if (holder.cause === "needs_input") intents.push({ kind: "escalate", seat, qitemIds: holder.rows.map((r) => r.qitemId) });
    }
  }

  const occupied = live.filter((slot) => !idle(slot) || receiving.has(slot));
  const free = live.filter((slot) => idle(slot) && !receiving.has(slot) && nowMs - Date.parse(slot.idleSince!) >= spec.idleGraceSeconds * 1000);
  const current = live.length + starting.length;
  const cooling = !spec.drain && state.lastScaleAt !== null && nowMs - Date.parse(state.lastScaleAt) < spec.cooldownSeconds * 1000;

  let target: number;
  let reason: string;
  if (spec.drain) {
    target = 0;
    reason = "draining";
  } else {
    let desired: number | null;
    if (spec.demandCmd) {
      const fresh = state.demand !== null && nowMs - Date.parse(state.demand.sampledAt) <= sampleMaxAgeMs;
      desired = fresh ? state.demand!.desired : null;
    } else {
      desired = movable.length - dispatched.length + occupied.length;
    }
    if (desired === null) {
      // No current answer from the demand command: keep what exists and finish what was started.
      if (!usageLimited) for (const slot of starting) intents.push({ kind: "launch", slotId: slot.slotId });
      return { intents, reason: "demand_sample_stale", target: null, current };
    }
    target = Math.min(spec.max, Math.max(spec.min, desired, occupied.length + starting.length));
    reason = target > current ? "scale_up" : target < current ? "scale_down" : "steady";
    if (usageLimited && target > current) {
      target = current;
      reason = "usage_limit";
    }
  }

  const surplus = Math.max(0, current - target);
  const drainOrder = [...free].sort((a, b) => Number(a.adopted) - Number(b.adopted) || b.slotId - a.slotId);
  if (!cooling) for (const slot of drainOrder.slice(0, surplus)) intents.push({ kind: "drain", slotId: slot.slotId });
  // A seat that never started holds no work. It goes only for the surplus free seats can't cover (a lowered max, or drain).
  const removeStarting = [...starting].sort((a, b) => b.slotId - a.slotId).slice(0, Math.max(0, surplus - drainOrder.length));
  for (const slot of starting) {
    if (removeStarting.includes(slot)) intents.push({ kind: "remove", slotId: slot.slotId });
    else if (!usageLimited) intents.push({ kind: "launch", slotId: slot.slotId });
  }
  if (usageLimited && starting.length > removeStarting.length) reason = "usage_limit";
  if (target > current && !cooling) intents.push({ kind: "add", count: target - current });
  if (cooling && target !== current) reason = "cooldown";
  return { intents, reason, target, current };
}

const HELD_REASONS = new Set(["model_not_found", "restore_in_progress", "demand_sample_stale", "usage_limit"]);

export interface SeatPoolPolicyDeps {
  readState(job: { jobId: string; targetSession: string; spec: SeatPoolSpec }): SeatPoolState | Promise<SeatPoolState>;
  /** Hands the plan to the executor; false when the pool's previous plan is still being applied. */
  submit(jobId: string, intents: SeatPoolIntent[]): boolean;
  now?: () => number;
}

/** A demand answer counts while it is no older than two evaluation intervals. */
export function seatPoolSampleMaxAgeMs(intervalSeconds: number): number {
  return 2 * intervalSeconds * 1000;
}

export function makeSeatPoolPolicy(deps: SeatPoolPolicyDeps): Policy {
  return {
    name: SEAT_POOL_POLICY_NAME,
    async evaluate(job: PolicyJob): Promise<PolicyEvaluation> {
      const parsed = parseSeatPoolSpec(job.context);
      // Registration and update refuse an invalid spec; one that is invalid here holds the pool rather than act on it.
      if ("problem" in parsed) return { action: "skip", reason: "seat_pool_spec_invalid", notes: { ...parsed.problem } };
      const state = await deps.readState({ jobId: job.jobId, targetSession: job.target.session, spec: parsed.spec });
      const plan = planSeatPool(parsed.spec, state, deps.now?.() ?? Date.now(), seatPoolSampleMaxAgeMs(job.intervalSeconds));
      // The executor also refreshes the demand sample, so a plan with nothing to do is still submitted.
      if (!deps.submit(job.jobId, plan.intents)) return { action: "skip", reason: "seat_pool_busy" };
      const notes = { target: plan.target, current: plan.current, reason: plan.reason, intents: plan.intents };
      if (plan.intents.length > 0) return { action: "skip", reason: "seat_pool_planned", notes };
      // A pool held by something it can't fix says so in its history; a pool with nothing to change is quiet.
      return HELD_REASONS.has(plan.reason)
        ? { action: "skip", reason: "seat_pool_held", notes }
        : { action: "skip", reason: "seat_pool_steady", notes };
    },
  };
}
