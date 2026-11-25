/**
 * Consumer-side change reading straight from the object store: every version
 * with seq in [plan.from, plan.upTo] from the plan's tables, in key order.
 * Bounded memory (one block per table). Generic: the engine has no idea what
 * the consumer does with the changes.
 */
import type { ConsumerPlan } from "./engine.ts";
import { mergeSources } from "./merge.ts";
import type { ObjectStore } from "./store.ts";
import { RangeCache, TableReader } from "./tables.ts";
import type { Version } from "./types.ts";

export async function* readChanges(store: ObjectStore, plan: Pick<ConsumerPlan, "from" | "upTo" | "tables">, readaheadBytes = 1 << 20): AsyncGenerator<Version> {
  const reader = new TableReader(store, new RangeCache(0));
  const sources = plan.tables.map((t) => reader.iterate(t, undefined, undefined, readaheadBytes));
  for await (const v of mergeSources(sources)) if (v.seq >= plan.from && v.seq <= plan.upTo) yield v;
}
