import { describe, expect, it } from "vitest";
import { MemStore } from "../../src/core/store.ts";
import { runModel } from "../support/model.ts";

describe("randomized model (MemStore)", () => {
  for (const seed of [1, 2, 3, 4, 5, 6, 7, 8, 42, 1337, 9001, 31337]) {
    it(`seed ${seed}`, async () => {
      const st = await runModel({ seed, steps: 300, store: (now) => new MemStore(now) });
      console.log(seed, JSON.stringify(st));
      expect(st.writes).toBeGreaterThan(50);
      expect(st.compactions + st.flushes).toBeGreaterThan(0);
    });
  }
});
