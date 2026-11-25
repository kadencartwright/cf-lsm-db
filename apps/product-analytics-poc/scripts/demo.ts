/**
 * Analytics POC demo on the local Alchemy stack (alchemy dev, emulated R2/DO/Queues):
 * capture events over HTTP and watch them reach Iceberg with NO manual export call —
 * the ExportCoordinator Durable Objects do it from their alarms. Then show exactly-once
 * totals, tail eviction, and auth refusal. `pnpm --filter @slate/product-analytics-poc demo`
 */
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { startFixture, stopFixture } from "@slate/lsm-r2-db/dev-tools";
import { events } from "../src/events.ts";
import { appDir, repo } from "./paths.ts";

const f = await startFixture({
  instance: `demo-${Date.now().toString(36)}`,
  cwd: appDir,
  workerName: "slate-analytics",
  config: { flushBytes: 256 * 1024, idleFlushMs: 1000, l0CompactTrigger: 4 },
  env: { ANALYTICS_TAIL_EVICTION: "1", EXPORT_IDLE_MS: "500", EXPORT_TUNING: JSON.stringify({ maxSeqs: 200 }) },
  tokens: { writer: { token: "demo-writer", role: "write" } },
});
const H = (t: string) => ({ authorization: `Bearer ${t}`, "content-type": "application/json" });
const api = async (method: string, path: string, body?: unknown, token = f.token) => {
  const r = await fetch(f.url + path, { method, headers: H(token), body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: r.status, body: (await r.json()) as any };
};
const show = (label: string, v: unknown) => console.log(`${label.padEnd(46)} ${typeof v === "string" ? v : JSON.stringify(v)}`);
const out: Record<string, unknown> = {};
try {
  const N = Number(process.env.N ?? 20_000);
  const teams = [1, 2, 3, 4, 5, 6, 7, 8];
  const t0 = performance.now();
  let requests = 0;
  const all = [...events(N, 77)];
  const inflight = new Set<Promise<unknown>>();
  for (let i = 0; i < all.length; i += 50) {
    const team = teams[(i / 50) % teams.length]!;
    const p = api("POST", "/analytics/v1/capture", { team, requestId: `demo-${i}`, events: all.slice(i, i + 50).map((e) => ({ event: e.event, distinct_id: e.distinct_id, timestamp: e.timestamp, uuid: e.uuid, properties: { $browser: e.browser, $os: e.os } })) }, "demo-writer").then((r) => {
      if (r.status !== 200) throw new Error(JSON.stringify(r.body));
    });
    requests++;
    inflight.add(p);
    p.finally(() => inflight.delete(p));
    if (inflight.size >= 16) await Promise.race(inflight);
  }
  await Promise.all(inflight);
  const ingestMs = performance.now() - t0;
  show("captured", { events: N, requests, ms: Math.round(ingestMs), eventsPerSec: Math.round(N / (ingestMs / 1000)) });
  out.ingest = { events: N, requests, ms: Math.round(ingestMs) };
  // Wait for automatic export (no export call).
  const t1 = performance.now();
  let st: any;
  for (;;) {
    st = (await api("GET", "/analytics/v1/status")).body;
    const lag = st.shards.reduce((a: number, s: any) => a + (s.lastSeq - s.watermark), 0);
    if (lag === 0 && st.shards.every((s: any) => s.cursor === s.watermark)) break;
    if (performance.now() - t1 > 180_000) throw new Error(`export did not catch up: ${JSON.stringify(st)}`);
    await new Promise((r) => setTimeout(r, 500));
  }
  show("automatic export caught up after ingest (ms)", Math.round(performance.now() - t1));
  const t = (await api("GET", "/iceberg/v1/namespaces/analytics/tables/events")).body.metadata;
  const head = t.snapshots.find((s: any) => s["snapshot-id"] === t["current-snapshot-id"]);
  show("iceberg total-records (exactly once)", { total: Number(head.summary["total-records"]), expected: N, snapshots: t.snapshots.length, dataFiles: Number(head.summary["total-data-files"]) });
  show("per-shard watermark = cursor = lastSeq", st.shards.map((s: any) => ({ shard: s.shard, lastSeq: s.lastSeq, cursor: s.cursor, watermark: s.watermark, steps: s.coordinator.steps, retries: s.coordinator.attempts })));
  out.export = { total: Number(head.summary["total-records"]), snapshots: t.snapshots.length, dataFiles: Number(head.summary["total-data-files"]), catchUpMs: Math.round(performance.now() - t1), shards: st.shards.map((s: any) => ({ shard: s.shard, lastSeq: s.lastSeq, steps: s.coordinator.steps })) };
  // Opt-in tail eviction: compact each shard; exported events leave the DB, other keys stay.
  for (let s = 0; s < 4; s++) await api("POST", `/admin/${s}/compact`);
  await new Promise((r) => setTimeout(r, 3000));
  const left = [];
  for (const team of teams) left.push((await api("GET", `/v1/scan?prefix=${encodeURIComponent(`ev:${team}/`)}&limit=1000`)).body.items.length);
  show("event keys left in the DB after eviction", left);
  show("unauthenticated capture", (await fetch(f.url + "/analytics/v1/capture", { method: "POST", body: "{}" })).status);
  show("writer token on admin route", (await api("POST", "/admin/0/flush", undefined, "demo-writer")).status);
  out.eviction = { eventKeysLeftPerTeam: left };
  out.pass = Number(head.summary["total-records"]) === N;
  mkdirSync(join(repo, "results"), { recursive: true });
  writeFileSync(join(repo, "results", "analytics-demo.json"), JSON.stringify(out, null, 2));
  show("result", out.pass ? "PASS" : "FAIL");
} finally {
  await stopFixture(f);
}
