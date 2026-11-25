import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { main } from "../../examples/documents.ts";
import { memStore } from "../../src/index.ts";

describe("non-analytics consumer (examples/documents.ts)", () => {
  it.live("documents + secondary index via batches, scans and snapshots, surviving reopen", () =>
    Effect.gen(function* () {
      const r = yield* main(memStore(), () => undefined);
      expect(r.retryDeduplicated).toBe(true);
      expect(r.now).toEqual(["Ada", "Alan T."]);
      expect(r.then).toEqual(["Ada", "Alan", "Grace"]);
      expect(r.again).toEqual(r.now);
    }),
  );
});
