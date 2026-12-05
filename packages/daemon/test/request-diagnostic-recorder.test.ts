import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { SLOW_OPERATION_MAX_FILES, SLOW_OPERATION_RETENTION_MS, SLOW_OPERATION_ROTATION_COUNT, SlowOpRecorder } from "../src/domain/slow-op-recorder.js";
const dirs: string[] = [];
afterEach(() => { vi.restoreAllMocks(); for (const p of dirs.splice(0)) fs.rmSync(p, { force: true, recursive: true }); });
// T-027576: the fork keeps 6 rotated files and, past them, any file younger than a day, up to 32 (T-009903). This
// fixture bounds the files by the count alone, as the upstream recorder does (3 rotated, no retention by age): the
// ceiling of 3 drops a 4th rotated file without reading its mtime, so the 4-file ceiling below holds whatever the
// clock; the fork's default is pinned by the last test.
const BOUNDED = { rotationCount: 3, retentionMs: 0, maxFiles: 3 };
function fixture(options = {}) { const dir = fs.mkdtempSync(path.join(os.tmpdir(), "request-records-")); dirs.push(dir); const file = path.join(dir, "slow.jsonl"); return { dir, file, recorder: new SlowOpRecorder({ logPath: file, ...BOUNDED, ...options }) }; }
function rows(file: string) { return fs.readFileSync(file, "utf8").trim().split("\n").map(s => JSON.parse(s)); }
it("writes fast diagnostic events asynchronously with bounded backlog, explicit drops and private rotation", async () => {
  const { recorder, file, dir } = fixture({ maxBytes: 1000 });
  const wait = vi.spyOn(Atomics, "wait");
  try {
    expect(recorder.recordDiagnostic({ schema: "openrig.request-phase/v1", seq: 1, phase: "node_arrival" })).toBe(true);
    expect(recorder.recordDiagnostic({ field: "x".repeat(1025) })).toBe(false);
    await recorder.flush();
    recorder.recordDiagnostic({ schema: "openrig.request-phase/v1", seq: 3, phase: "response_finish", status: 200 });
    await recorder.flush();
    expect(rows(file).at(-1).coverage).toMatchObject({ offered: 3, enqueued: 1, dropped: 1, acknowledged: 1, pending: 0 });
    for (let i = 0; i < 1025; i++) recorder.recordDiagnostic({ seq: i + 4, phase: "test" });
    await recorder.flush(); recorder.recordDiagnostic({ phase: "tail" }); await recorder.flush();
    expect(rows(file).at(-1).coverage.dropped).toBe(2);
    expect(wait).not.toHaveBeenCalled();
    const files = fs.readdirSync(dir); expect(files.length).toBeLessThanOrEqual(4);
    for (const name of files) { const stat = fs.statSync(path.join(dir, name)); expect(stat.size).toBeLessThanOrEqual(1000); expect(stat.mode & 0o777).toBe(0o600); }
  } finally { await recorder.close(); }
});
it("retains write-failure and worker-loss drain refusal", async () => {
  const { recorder, file } = fixture();
  try {
    fs.mkdirSync(file); recorder.recordDiagnostic({ phase: "write_failure" });
    await expect(recorder.flush()).rejects.toThrow("recorder_write_failed");
  } finally { await recorder.close().catch(() => {}); }
  expect(recorder.recordDiagnostic({ phase: "after_close" })).toBe(false);
  const second = fixture();
  await (second.recorder as any).worker.terminate();
  expect(second.recorder.recordDiagnostic({ phase: "lost" })).toBe(false);
  await expect(second.recorder.flush()).rejects.toThrow("terminated");
  await second.recorder.close().catch(() => {});
});
it("keeps the fork's retention as the recorder default: 6 rotated, a day by age, at most 32 files (T-009903)", async () => {
  expect([SLOW_OPERATION_ROTATION_COUNT, SLOW_OPERATION_RETENTION_MS, SLOW_OPERATION_MAX_FILES]).toEqual([6, 24 * 60 * 60 * 1000, 32]);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "request-records-")); dirs.push(dir);
  const recorder = new SlowOpRecorder({ logPath: path.join(dir, "slow.jsonl") });
  try {
    expect(recorder as any).toMatchObject({ rotationCount: 6, retentionMs: 24 * 60 * 60 * 1000, maxFiles: 32 });
  } finally { await recorder.close(); }
});
