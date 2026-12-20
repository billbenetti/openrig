// T-035222 (port 0.8.0, F1): the fork's operator-bearer retry (withOperatorBearerRetry) must repeat only the 401 of this
// home's own daemon, never the sign-in door's own 401 (the one marked x-openrig-front-door, #4637/#4649/#4734/#4896),
// ARQUITETURA §1 D9. The door's 401 may carry the same JSON body as the daemon's ({"error":"unauthorized"}), so the
// x-openrig-front-door mark is the only thing that tells them apart. All values here are synthetic.
import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DaemonClient, withOperatorBearerRetry, isLocalOperatorTarget, type DaemonResponse } from "../src/client.js";

const OLD = "synthetic-rotated-away-bearer", NEW = "synthetic-current-bearer-from-file";
/** This home's own daemon as the suite resolves it (no OPENRIG_URL, no daemon.json: the configured 127.0.0.1:7433). */
const LOCAL = "http://127.0.0.1:7433";

describe("withOperatorBearerRetry: the sign-in door's 401 is never retried with the file's bearer (D9)", () => {
  let dir: string;
  let file: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "port-0800-bearer-door-"));
    file = path.join(dir, "openrig-bearer.token");
    fs.writeFileSync(file, `${NEW}\n`, { mode: 0o600 });
    for (const k of ["OPENRIG_URL", "RIGGED_URL", "OPENRIG_HEADERS_FILE", "OPENRIG_TERMINAL_BEARER_TOKEN", "OPENRIG_SESSION_NAME", "RIGGED_SESSION_NAME"]) vi.stubEnv(k, undefined);
    vi.stubEnv("OPENRIG_AUTH_BEARER_TOKEN", OLD);
    vi.stubEnv("OPENRIG_AUTH_BEARER_FILE", file);
    // Precondition: without it every case below would pass by "not local", proving nothing about the door.
    expect(isLocalOperatorTarget(LOCAL)).toBe(true);
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("a 401 marked by the sign-in door: one call to send, and that same 401 comes back as it came", async () => {
    const seen: Array<string | undefined> = [];
    const doorAnswer: DaemonResponse<{ error: string }> = {
      status: 401,
      data: { error: "unauthorized" },
      headers: new Headers({ "content-type": "application/json", "x-openrig-front-door": "closed" }),
    };
    const send = async (headers: Record<string, string>): Promise<DaemonResponse<{ error: string }>> => {
      seen.push(headers.Authorization);
      return doorAnswer;
    };
    const res = await withOperatorBearerRetry(LOCAL, undefined, send);
    expect(seen).toEqual([`Bearer ${OLD}`]);
    expect(res).toBe(doorAnswer);
    expect(res.status).toBe(401);
    expect(res.headers?.get("x-openrig-front-door")).toBe("closed");
  });

  it("control: the daemon's own 401 (same body, no door mark) is retried once with the file's bearer", async () => {
    const seen: Array<string | undefined> = [];
    const send = async (headers: Record<string, string>): Promise<DaemonResponse<{ ok?: boolean; error?: string }>> => {
      seen.push(headers.Authorization);
      return headers.Authorization === `Bearer ${NEW}`
        ? { status: 200, data: { ok: true }, headers: new Headers({ "content-type": "application/json" }) }
        : { status: 401, data: { error: "unauthorized" }, headers: new Headers({ "content-type": "application/json" }) };
    };
    const res = await withOperatorBearerRetry(LOCAL, undefined, send);
    expect(seen).toEqual([`Bearer ${OLD}`, `Bearer ${NEW}`]);
    expect(res.status).toBe(200);
  });

  it("through DaemonClient.post to this home's daemon: a door-marked 401 is one request on the wire, never a 2nd with the file's bearer", async () => {
    const calls: Array<{ url: string; authorization: string | undefined }> = [];
    const fetchImpl = (async (url: string, init: RequestInit) => {
      if (String(url).endsWith("/healthz")) {
        return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "content-type": "application/json" } });
      }
      const h = (init.headers ?? {}) as Record<string, string>;
      calls.push({ url: String(url), authorization: h.Authorization });
      return new Response(JSON.stringify({ error: "unauthorized" }), {
        status: 401,
        headers: { "content-type": "application/json", "x-openrig-front-door": "closed" },
      });
    }) as unknown as typeof fetch;
    const client = new DaemonClient(LOCAL, {
      fetchImpl,
      ownerProbe: async () => ({ state: "same-user", pid: 1, uid: 1, callerUid: 1 }),
    });
    const res = await withOperatorBearerRetry(client.baseUrl, undefined, (headers) =>
      client.post<Record<string, unknown>>("/api/mission-control/action", { action: "noop" }, { headers }));
    expect(calls).toEqual([{ url: `${LOCAL}/api/mission-control/action`, authorization: `Bearer ${OLD}` }]);
    expect(res.status).toBe(401);
    expect(res.headers?.get("x-openrig-front-door")).toBe("closed");
  });
});
