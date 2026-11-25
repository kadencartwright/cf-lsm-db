import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { memStore } from "../../src/core/store.ts";
import { runModel } from "../support/model.ts";

describe("randomized model (memory store)", () => {
  for (const seed of [1, 2, 3, 4, 5, 6, 7, 8, 42, 1337, 9001, 31337]) {
    it.live(`seed ${seed}`, () =>
      Effect.gen(function* () {
        const st = yield* runModel({ seed, steps: 300, store: (now) => memStore(now) });
        console.log(seed, JSON.stringify(st));
        expect(st.writes).toBeGreaterThan(50);
        expect(st.compactions + st.flushes).toBeGreaterThan(0);
      }),
    );
  }
});
