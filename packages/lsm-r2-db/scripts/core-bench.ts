/**
 * In-process engine benchmark (MemStore, no network): the parity gate for the
 * Effect migration. Writes, point reads, scans, flush + compaction, recovery.
 *   pnpm --filter @slate/lsm-r2-db core-bench [label]
 */
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { join, resolve } from "node:path";
import { defaultConfig, MemStore, ShardEngine, utf8 } from "../src/index.ts";
import { runCompaction } from "../src/core/compactor.ts";
import { RangeCache } from "../src/core/tables.ts";

const label = process.argv[2] ?? "baseline";
const cfg = { ...defaultConfig, groupDelayMs: 0, flushBytes: 4 << 20, tableBytes: 8 << 20, l0CompactTrigger: 1 << 30 };
const out: Record<string, number> = {};
const time = async (name: string, f: () => Promise<number>) => {
  const runs: number[] = [];
  let n = 0;
  for (let i = 0; i < 3; i++) {
    const t0 = performance.now();
    n = await f();
    runs.push(performance.now() - t0);
  }
  const best = Math.min(...runs);
  out[`${name}_ms`] = +best.toFixed(1);
  out[`${name}_per_s`] = Math.round(n / (best / 1000));
  console.error(`${name.padEnd(28)} ${best.toFixed(1)} ms  ${Math.round(n / (best / 1000))}/s`);
};

const N = 20_000;
let mem = new MemStore();
let e = await ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(64 << 20) });
await time("write_batches_of_50", async () => {
  mem = new MemStore();
  e = await ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(64 << 20) });
  const ps = [];
  for (let i = 0; i < N; i += 50) ps.push(e.write(Array.from({ length: 50 }, (_, j) => ({ kind: "put" as const, key: utf8(`k/${String(i + j).padStart(8, "0")}`), value: utf8(`value-${i + j}-${"x".repeat(80)}`) }))));
  await Promise.all(ps);
  return N;
});
await time("point_get_memtable", async () => {
  for (let i = 0; i < N; i += 7) await e.get(utf8(`k/${String(i).padStart(8, "0")}`));
  return Math.ceil(N / 7);
});
await e.flush();
await time("point_get_sst", async () => {
  for (let i = 0; i < N; i += 7) await e.get(utf8(`k/${String(i).padStart(8, "0")}`));
  return Math.ceil(N / 7);
});
await time("scan_all_pages_1000", async () => {
  let start = utf8("k/");
  let n = 0;
  for (;;) {
    const p = await e.scan({ start, end: utf8("k0"), limit: 1000 });
    n += p.items.length;
    if (!p.more) break;
    const last = p.items[p.items.length - 1]!.key;
    start = new Uint8Array(last.length + 1);
    start.set(last);
  }
  return n;
});
await time("overwrite_flush_compact", async () => {
  for (let r = 0; r < 3; r++) {
    const ps = [];
    for (let i = 0; i < N; i += 50) ps.push(e.write(Array.from({ length: 50 }, (_, j) => ({ kind: "put" as const, key: utf8(`k/${String(i + j).padStart(8, "0")}`), value: utf8(`r${r}-${i + j}`) }))));
    await Promise.all(ps);
    await e.flush();
  }
  for (;;) {
    const job = e.planCompaction(true);
    if (!job) break;
    await runCompaction(mem, ShardEngine.message(job), { register: async (a, b, c) => e.registerAttempt(a, b, c), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
  }
  return N * 3;
});
await time("recover_open", async () => {
  await ShardEngine.open({ store: mem, shard: 0, config: cfg, cache: new RangeCache(0) });
  return 1;
});

const file = join(resolve(import.meta.dirname, "../../.."), "results", "effect-baseline.json");
mkdirSync(join(file, ".."), { recursive: true });
const all = existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : {};
all[label] = { at: new Date().toISOString(), node: process.version, n: N, ...out };
writeFileSync(file, JSON.stringify(all, null, 2));
