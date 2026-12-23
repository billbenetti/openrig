// T-037303: the environment of a process outside every pane is read once, not on every step. With a few hundred queued
// suite-flock on the host (372 on Dec 22) and a slow event loop, the reads (2 at a time, one 5 s deadline) never ended,
// started over on the next step, and the one left unread held every free seat of the pool.

import { describe, it, expect } from "vitest";
import {
  readProcSeatEnvironment,
  readSeatPoolBusySessions,
  seatPoolBusyFromProcess,
  type BusyProcessRow,
  type SeatPoolBusyReadDeps,
  type SeatPoolProcessSeat,
} from "../src/domain/seat-pool-busy.js";

const PROGRAMS = ["suite-flock", "congelar-eval"];
const STARTED = "Tue Dec 22 12:00:00 2026";
const LATER = "Tue Dec 22 12:30:00 2026";
const NOW = Date.parse("Tue Dec 22 13:00:00 2026");
const SEATS: BusyProcessRow[] = [
  { pid: 100, ppid: 1, command: "/bin/bash -l", startedAt: "Tue Dec 22 08:00:00 2026" },
  { pid: 101, ppid: 100, command: "claude", startedAt: "Tue Dec 22 08:00:01 2026" },
  { pid: 200, ppid: 1, command: "/bin/bash -l", startedAt: "Tue Dec 22 08:00:00 2026" },
  { pid: 201, ppid: 200, command: "claude", startedAt: "Tue Dec 22 08:00:01 2026" },
];
const flock = (pid: number, startedAt: string | undefined = STARTED, command = "bash /x/suite-flock nice -n 10 t"): BusyProcessRow =>
  ({ pid, ppid: 1, command, startedAt });
const inPane = (tmuxPane: string | null): SeatPoolProcessSeat => ({ tmuxPane, sessionName: null });

/** Two free seats, a@r in %1 and b@r in %2, and a host whose processes and reader the test changes between steps. */
function host(processSeat: NonNullable<SeatPoolBusyReadDeps["processSeat"]>) {
  const state = { rows: [] as BusyProcessRow[], read: processSeat, asked: [] as number[] };
  const deps: SeatPoolBusyReadDeps = {
    processes: async () => [...SEATS, ...state.rows],
    panes: async () => [
      { paneId: "%1", panePid: 100, session: "a@r", active: true }, { paneId: "%2", panePid: 200, session: "b@r", active: true },
    ],
    paneOf: (session) => ({ paneId: session === "a@r" ? "%1" : "%2", tmuxSession: session }),
    processSeat: (pid) => { state.asked.push(pid); return state.read(pid); },
    nowMs: () => NOW,
  };
  const step = async (timeoutMs = 1000) => {
    const busy = await readSeatPoolBusySessions(["a@r", "b@r"], PROGRAMS, deps, { timeoutMs });
    return { a: busy.get("a@r"), b: busy.get("b@r") };
  };
  return { state, step };
}

describe("T-037303: a process's environment is read once", () => {
  it("300 orphans and a slow read: each step goes on from the last one, and the free seat is freed", async () => {
    const { state, step } = host(async (pid) => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      return inPane(pid === 1000 ? "%1" : "%9");
    });
    state.rows = Array.from({ length: 300 }, (_, i) => flock(1000 + i));
    const first = await step(150);
    expect(first.b).toMatch(/^environment of pid \d+ not read: /);
    expect(seatPoolBusyFromProcess(first.b)).toBe(false);
    let last = first;
    let steps = 1;
    for (; steps < 40 && last.b !== null; steps += 1) last = await step(150);
    expect(last).toEqual({ a: "suite-flock (pid 1000, TMUX_PANE %1)", b: null });
    expect(new Set(state.asked).size).toBe(300);
    // At most the 2 reads a step left running are asked again by the next one
    const asked = state.asked.length;
    expect(asked).toBeLessThanOrEqual(300 + 2 * steps);
    await step();
    expect(state.asked.length).toBe(asked);
  });

  it("a process already known holds only its seat when its environment can no longer be read; one never read holds every seat", async () => {
    const { state, step } = host(async () => inPane("%1"));
    state.rows = [flock(1000)];
    expect(await step()).toEqual({ a: "suite-flock (pid 1000, TMUX_PANE %1)", b: null });
    state.read = async () => { throw new Error("EMFILE: too many open files"); };
    expect(await step()).toEqual({ a: "suite-flock (pid 1000, TMUX_PANE %1)", b: null });
    state.rows = [flock(1000), flock(1001)];
    const both = await step();
    expect(both.a).toBe("suite-flock (pid 1000, TMUX_PANE %1)");
    expect(both.b).toBe("environment of pid 1001 not read: EMFILE: too many open files");
    // A failure is not kept: it is read again, and once it answers it frees the seat.
    state.read = async () => inPane("%9");
    expect((await step()).b).toBeNull();
    expect(state.asked).toEqual([1000, 1001, 1001]);
  });

  it("a read that answers past the deadline counts on the next step", async () => {
    let answer: (seat: SeatPoolProcessSeat) => void = () => {};
    const { state, step } = host(() => new Promise((resolve) => { answer = resolve; }));
    state.rows = [flock(1000)];
    expect((await step(20)).b).toMatch(/not read/);
    answer(inPane("%1"));
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(await step(20)).toEqual({ a: "suite-flock (pid 1000, TMUX_PANE %1)", b: null });
    expect(state.asked).toEqual([1000]);
  });

  it("a read that answers while the next step waits for a turn is not made again", async () => {
    const answers: Array<() => void> = [];
    const { state, step } = host(() => new Promise((resolve) => { answers.push(() => resolve(inPane("%1"))); }));
    state.rows = [flock(1000), flock(1001)];
    expect((await step(20)).b).toMatch(/not read/);
    const next = step();
    await new Promise((resolve) => setTimeout(resolve, 20));
    for (const answer of answers) answer();
    expect((await next).b).toBeNull();
    expect(state.asked).toEqual([1000, 1001]);
  });

  it.each([
    ["the pid is another process's now (another start)", flock(1000, LATER)],
    ["the process ran another program (exec, maybe with another environment)", flock(1000, STARTED, "bash /x/congelar-eval /d")],
  ])("read again when %s", async (_why, next) => {
    const { state, step } = host(async () => inPane("%1"));
    state.rows = [flock(1000)];
    await step();
    state.rows = [next];
    state.read = async () => inPane("%2");
    const after = await step();
    expect(after.a).toBeNull();
    expect(after.b).toMatch(/\(pid 1000, TMUX_PANE %2\)$/);
    expect(state.asked).toEqual([1000, 1000]);
  });

  it("a process with no start, or gone when it was read, is asked every time; one that left the table is forgotten", async () => {
    const { state, step } = host(async (pid) => (pid === 1001 ? null : inPane("%1")));
    state.rows = [{ ...flock(1000), startedAt: undefined }, flock(1001), flock(1002)];
    await step();
    await step();
    expect([...state.asked].sort()).toEqual([1000, 1000, 1001, 1001, 1002]);
    state.rows = [];
    await step();
    state.rows = [flock(1002)];
    state.asked.length = 0;
    await step();
    expect(state.asked).toEqual([1002]);
  });

  it("an environment that reads empty (a process in the middle of an exec) holds every seat and is asked again; one with other variables only is kept", async () => {
    const environ: Record<string, string> = { "/proc/1000/environ": "", "/proc/1001/environ": "PATH=/bin\0" };
    const io = { readFile: async (path: string) => environ[path]!, ownerUid: async () => 1000, uid: 1000 };
    const { state, step } = host((pid) => readProcSeatEnvironment(pid, io));
    state.rows = [flock(1000), flock(1001)];
    const unread = "environment of pid 1000 not read: the environment read empty";
    expect(await step()).toEqual({ a: unread, b: unread });
    expect(seatPoolBusyFromProcess(unread)).toBe(false);
    environ["/proc/1000/environ"] = "PATH=/bin\0TMUX_PANE=%2\0";
    expect(await step()).toEqual({ a: null, b: "suite-flock (pid 1000, TMUX_PANE %2)" });
    await step();
    expect([...state.asked].sort()).toEqual([1000, 1000, 1001]);
  });
});
