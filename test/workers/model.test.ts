/** The randomized state-machine check, against the REAL emulated R2 binding. */
import { describe, expect, it } from "vitest";
import { R2Store } from "../../src/core/store.ts";
import { runModel } from "../support/model.ts";
import { E, freshShard } from "./helpers.ts";

describe("randomized model (emulated R2)", () => {
  for (const seed of [11, 22, 33, 44]) {
    it(`seed ${seed}`, async () => {
      const st = await runModel({ seed, steps: 200, store: new R2Store(E.SLATE_BUCKET), shard: freshShard() });
      console.log(`model seed ${seed}: ${JSON.stringify(st)}`);
      expect(st.restarts + st.compactions).toBeGreaterThan(0);
    });
  }
});
