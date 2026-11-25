/**
 * Consumer-side change reading straight from the object store: every version
 * with seq in [plan.from, plan.upTo] from the plan's tables, in key order.
 * Bounded memory (one read-ahead span per table). Generic: the engine has no idea
 * what the consumer does with the changes.
 */
import { Effect } from "effect";
import type { ConsumerPlan } from "./engine.ts";
import { mergeSources } from "./merge.ts";
import type { Pull } from "./pull.ts";
import type { ObjectStoreShape } from "./store.ts";
import { RangeCache, type ReadError, TableReader } from "./tables.ts";
import type { Version } from "./types.ts";

export function readChanges(store: ObjectStoreShape, plan: Pick<ConsumerPlan, "from" | "upTo" | "tables">, readaheadBytes = 1 << 20): Pull<Version, ReadError> {
  const reader = new TableReader(store, new RangeCache(0));
  const merged = mergeSources(plan.tables.map((t) => reader.iterate(t, undefined, undefined, readaheadBytes)));
  return Effect.gen(function* () {
    for (;;) {
      const c = yield* merged;
      if (c === undefined) return undefined;
      const out = c.filter((v) => v.seq >= plan.from && v.seq <= plan.upTo);
      if (out.length) return out;
    }
  });
}
