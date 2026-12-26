// PostToolBatch runs between every tool batch and the next model request, so its relay must not block the seat.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

type Hook = { command: string; async?: boolean };
const manifest = JSON.parse(readFileSync(new URL("../assets/plugins/openrig-core/hooks/claude.json", import.meta.url), "utf8")) as {
  hooks: Record<string, { hooks: Hook[] }[]>;
};
const relays = (event: string) => manifest.hooks[event]!.flatMap((g) => g.hooks).filter((h) => h.command.includes("activity-relay.cjs"));

describe("Claude activity relay blocking", () => {
  it("runs in the background on PostToolBatch only", () => {
    expect(relays("PostToolBatch").map((h) => h.async)).toEqual([true]);
    for (const event of Object.keys(manifest.hooks).filter((e) => e !== "PostToolBatch")) {
      expect(relays(event).filter((h) => h.async)).toEqual([]);
    }
  });
});
