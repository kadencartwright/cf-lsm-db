/**
 * In-process engine benchmark (MemStore, no network): the parity gate for the
 * Effect migration. Writes, point reads, scans, flush + compaction, recovery.
 *   pnpm --filter @slate/lsm-r2-db core-bench [label]
 */
import { join, resolve } from "node:path";
import { Effect, FileSystem } from "effect";
import { defaultConfig, memStore, ShardEngine, utf8 } from "../src/index.ts";
import { runCompaction } from "../src/core/compactor.ts";
import { RangeCache } from "../src/core/tables.ts";
import { runLocal } from "./local.ts";

const label = process.argv[2] ?? "baseline";
const cfg = { ...defaultConfig, groupDelayMs: 0, flushBytes: 4 << 20, tableBytes: 8 << 20, l0CompactTrigger: 1 << 30 };
const out: Record<string, number> = {};
const time = <E, R>(name: string, f: () => Effect.Effect<number, E, R>) =>
  Effect.gen(function* () {
    const runs: number[] = [];
    let n = 0;
    for (let i = 0; i < 3; i++) {
      const t0 = performance.now();
      n = yield* f();
      runs.push(performance.now() - t0);
    }
    const best = Math.min(...runs);
    out[`${name}_ms`] = +best.toFixed(1);
    out[`${name}_per_s`] = Math.round(n / (best / 1000));
    yield* Effect.logInfo(`${name.padEnd(28)} ${best.toFixed(1)} ms  ${Math.round(n / (best / 1000))}/s`);
  });

const N = 20_000;
const program = Effect.gen(function* () {
  let mem = memStore();
  let e = yield* ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(64 << 20) });
  const key = (i: number) => utf8(`k/${String(i).padStart(8, "0")}`);
  yield* time("write_batches_of_50", () =>
    Effect.gen(function* () {
      mem = memStore();
      e = yield* ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(64 << 20) });
      const writes = [];
      for (let i = 0; i < N; i += 50) writes.push(e.write(Array.from({ length: 50 }, (_, j) => ({ kind: "put" as const, key: key(i + j), value: utf8(`value-${i + j}-${"x".repeat(80)}`) }))));
      yield* Effect.all(writes, { concurrency: "unbounded" });
      return N;
    }),
  );
  yield* time("point_get_memtable", () =>
    Effect.gen(function* () {
      for (let i = 0; i < N; i += 7) yield* e.get(key(i));
      return Math.ceil(N / 7);
    }),
  );
  yield* e.flush();
  yield* time("point_get_sst", () =>
    Effect.gen(function* () {
      for (let i = 0; i < N; i += 7) yield* e.get(key(i));
      return Math.ceil(N / 7);
    }),
  );
  yield* time("scan_all_pages_1000", () =>
    Effect.gen(function* () {
      let start = utf8("k/");
      let n = 0;
      for (;;) {
        const p = yield* e.scan({ start, end: utf8("k0"), limit: 1000 });
        n += p.items.length;
        if (!p.more) break;
        const last = p.items[p.items.length - 1]!.key;
        start = new Uint8Array(last.length + 1);
        start.set(last);
      }
      return n;
    }),
  );
  yield* time("overwrite_flush_compact", () =>
    Effect.gen(function* () {
      for (let r = 0; r < 3; r++) {
        const writes = [];
        for (let i = 0; i < N; i += 50) writes.push(e.write(Array.from({ length: 50 }, (_, j) => ({ kind: "put" as const, key: key(i + j), value: utf8(`r${r}-${i + j}`) }))));
        yield* Effect.all(writes, { concurrency: "unbounded" });
        yield* e.flush();
      }
      for (;;) {
        const job = e.planCompaction(true);
        if (!job) break;
        yield* runCompaction(mem, ShardEngine.message(job), { register: (a, b, c) => Effect.sync(() => e.registerAttempt(a, b, c)), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
      }
      return N * 3;
    }),
  );
  yield* time("recover_open", () => Effect.scoped(ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(0) })).pipe(Effect.as(1)));
  const file = join(resolve(import.meta.dirname, "../../.."), "results", "effect-baseline.json");
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(join(file, ".."), { recursive: true });
  const all = (yield* fs.exists(file)) ? JSON.parse(yield* fs.readFileString(file)) : {};
  all[label] = { at: new Date().toISOString(), node: process.version, n: N, ...out };
  yield* fs.writeFileString(file, JSON.stringify(all, null, 2));
});

runLocal(program);
