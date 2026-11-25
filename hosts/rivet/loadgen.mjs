import { createRequire } from "node:module"; const require = createRequire(import.meta.url);
// Closed-loop load cell, run INSIDE the swarm overlay network (no deps).
// usage: node loadgen.mjs <apiUrl> <workload> <shards> <conc> <durMs> <ns>
const [api, workload, shardsS, concS, durS, nsS] = process.argv.slice(2);
const shards = Number(shardsS), conc = Number(concS), DUR = Number(durS), ns = Number(nsS), WARM = 1000;
const value = "v".padEnd(128, "x");
const segs = [];
for (let s = 0; s < shards; s++)
  for (let i = 0; ; i++) {
    const r = await (await fetch(`${api}/v1/route?key=mx${i}/k`)).json();
    if (r.shard === s) { segs.push(`mx${i}`); break; }
  }
const op = {
  write: (w, i) => fetch(`${api}/v1/kv/${segs[w % shards]}/w${w}-${i}?ns=${ns}`, { method: "PUT", body: value }),
  batch: (w, i) => fetch(`${api}/v1/batch?ns=${ns}`, { method: "POST", body: JSON.stringify({ ops: Array.from({ length: 10 }, (_, j) => ({ op: "put", key: `${segs[w % shards]}/b${w}-${i}-${j}`, value })) }) }),
  read: (w, i) => fetch(`${api}/v1/kv/${segs[w % shards]}/w${w % 64}-${i % 40}?ns=${ns}`),
}[workload];
const cpu = () => { const l = require("fs").readFileSync("/proc/stat", "utf8").split("\n")[0].trim().split(/\s+/).slice(1).map(Number); return { idle: l[3] + l[4], total: l.reduce((a, b) => a + b, 0) }; };
const lat = []; let ok = 0, errors = 0; const errs = {};
const t0 = performance.now(), from = t0 + WARM, stop = from + DUR; let c0 = null;
await Promise.all(Array.from({ length: conc }, async (_, w) => {
  for (let i = 0; ; i++) {
    const s = performance.now(); if (s >= stop) return;
    if (!c0 && s >= from) c0 = cpu();
    try {
      const r = await op(w, i); await r.arrayBuffer();
      if (r.status >= 500 || (r.status >= 400 && r.status !== 404)) throw new Error(`HTTP ${r.status}`);
      const e = performance.now(); if (s >= from && e <= stop) { ok++; lat.push(e - s); }
    } catch (x) { errors++; errs[String(x.message ?? x).slice(0, 40)] = (errs[String(x.message ?? x).slice(0, 40)] ?? 0) + 1; }
  }
}));
const c1 = cpu(); lat.sort((a, b) => a - b);
const p = (q) => lat.length ? +lat[Math.min(lat.length - 1, Math.floor(q * lat.length))].toFixed(1) : 0;
console.log(JSON.stringify({ workload, shards, conc, opsPerSec: Math.round(ok / DUR * 1000), p50: p(0.5), p99: p(0.99), errors, errs, hostCpuBusyPct: Math.round((1 - (c1.idle - c0.idle) / (c1.total - c0.total)) * 100) }));
