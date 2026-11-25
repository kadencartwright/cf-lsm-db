import { describe, expect, it } from "vitest";
import { main } from "../../examples/documents.ts";
import { MemStore } from "../../src/index.ts";

describe("non-analytics consumer (examples/documents.ts)", () => {
  it("documents + secondary index via batches, scans and snapshots, surviving reopen", async () => {
    const r = await main(new MemStore(), () => undefined);
    expect(r.retryDeduplicated).toBe(true);
    expect(r.now).toEqual(["Ada", "Alan T."]);
    expect(r.then).toEqual(["Ada", "Alan", "Grace"]);
    expect(r.again).toEqual(r.now);
  });
});
