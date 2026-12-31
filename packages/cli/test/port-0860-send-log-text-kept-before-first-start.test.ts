// T-042201 (port 0.8.6): retention.send_log_text_days = 0, chosen with the new CLI before the upgraded daemon's first
// start, keeps the text of every sent message for good. Through the real path: `rig config set`'s store writes the file,
// the daemon's own settings store reads it, and the sweep the daemon runs at start applies it to a database that held
// old messages before the upgrade. Synthetic rows, a temporary home, no network and no daemon.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import Database from "better-sqlite3";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ConfigStore } from "../src/config-store.js";
import { ALL_MIGRATIONS } from "../../daemon/src/db/all-migrations.js";
import { migrate } from "../../daemon/src/db/migrate.js";
import { OutboxHandler } from "../../daemon/src/domain/outbox-handler.js";
import { SettingsStore } from "../../daemon/src/domain/user-settings/settings-store.js";
import { startQueueRetentionScheduler } from "../../daemon/src/index.js";

const KEY = "retention.send_log_text_days";
const ENV = "OPENRIG_RETENTION_SEND_LOG_TEXT_DAYS";
const MIGRATION = "239_outbox_text_scrubbed.sql";
const DAY = 86_400_000;
const ago = (days: number) => new Date(Date.now() - days * DAY).toISOString();

let dir: string;
let configPath: string;
let db: Database.Database;

beforeEach(() => {
  vi.stubEnv(ENV, undefined);
  dir = mkdtempSync(join(tmpdir(), "send-log-first-start-"));
  configPath = join(dir, "config.json");
  // The database as the version before left it, holding a message already past the 90-day default.
  db = new Database(":memory:");
  migrate(db, ALL_MIGRATIONS.filter((m) => m.name !== MIGRATION));
  new OutboxHandler(db).record({ outboxId: "old", senderSession: "lead@team", destinationSession: "worker@team", body: "text of old" });
  db.prepare("UPDATE outbox_entries SET ts_dispatched = ?, delivery_state = 'delivered', delivered_at = ? WHERE outbox_id = 'old'").run(ago(200), ago(200));
});
afterEach(() => { db.close(); rmSync(dir, { recursive: true, force: true }); vi.restoreAllMocks(); vi.unstubAllEnvs(); });

const body = () => (db.prepare("SELECT body FROM outbox_entries WHERE outbox_id = 'old'").get() as { body: string }).body;

/** One daemon start: its migrations, then its boot sweep, given 1.5 s (the control's sweep acts within the same time).
 *  Returns what the sweep logged, an error included. */
async function start(): Promise<string[]> {
  migrate(db, ALL_MIGRATIONS);
  const lines: string[] = [];
  const log = vi.spyOn(console, "log").mockImplementation((line: unknown) => { lines.push(String(line)); });
  const error = vi.spyOn(console, "error").mockImplementation((line: unknown) => { lines.push(String(line)); });
  const store = new SettingsStore(configPath);
  const handle = startQueueRetentionScheduler({ rigRepo: { db }, settingsStore: store as never });
  expect(handle).not.toBeNull();
  await new Promise((resolve) => setTimeout(resolve, 1500));
  clearInterval(handle!);
  log.mockRestore();
  error.mockRestore();
  return lines.filter((line) => line.startsWith("[queue-retention]"));
}
/** Moves the first archive window (14 days from the upgrade) into the past. */
const windowOver = () => db.prepare("UPDATE schema_migrations SET applied_at = ? WHERE name = ?").run(ago(30), MIGRATION);

describe("retention.send_log_text_days = 0 before the upgraded daemon's first start", () => {
  it.each([
    ["saved with rig config set", () => { new ConfigStore(configPath).set(KEY, "0"); }, "file"],
    ["given in the daemon's environment", () => { vi.stubEnv(ENV, "0"); }, "env"],
  ] as const)("%s: the daemon reads 0, and the text stays at the first start and after the 14-day window", async (_name, choose, source) => {
    choose();
    expect(new SettingsStore(configPath).resolveOne(KEY)).toMatchObject({ value: 0, source, defaultValue: 90 });
    expect(await start()).toEqual([]);
    expect(body()).toBe("text of old");
    windowOver();
    expect(await start()).toEqual([]);
    expect(body()).toBe("text of old");
  });

  it("the control: with nothing chosen, the first start keeps the text for 14 days and says so, and after them it goes", async () => {
    expect(new SettingsStore(configPath).resolveOne(KEY)).toMatchObject({ value: 90, source: "default" });
    expect(await start()).toEqual([expect.stringMatching(/older than 90 days keep their text until /)]);
    expect(body()).toBe("text of old");
    windowOver();
    expect(await start()).toEqual([expect.stringMatching(/Removed the text of 1 completed sent message\(s\) older than 90 days/)]);
    expect(body()).toBe("");
  });
});
