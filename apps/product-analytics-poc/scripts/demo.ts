/**
 * Analytics POC demo on the local Alchemy stack (alchemy dev, emulated R2/DO/Queues):
 * capture events over HTTP and watch them reach Iceberg with NO manual export call —
 * the ExportCoordinator Durable Objects do it from their alarms. Then show exactly-once
 * totals, tail eviction, and auth refusal.
 *
 * Then the Worker/container split end to end: the Rust lake-compute container (local
 * Docker, host network) reads and writes this Worker's emulated R2 through the dev-only
 * /__lake-s3 route; fresh queries (POST /analytics/v1/query: orchestration in the Worker,
 * SQL in the container) are checked against counts computed here, before and after a
 * layout compaction (POST /analytics/v1/compact: LayoutCompactor DO → container Rewrite →
 * commit in the DO), including read-your-writes over the unexported tail.
 * Set DEMO_COMPUTE=0 to skip the container part. `pnpm --filter @slate/product-analytics-poc demo`
 */
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { startFixture, stopFixture } from "@slate/lsm-r2-db/dev-tools";
import { events } from "../src/events.ts";
import { appDir, repo } from "./paths.ts";

const WITH_COMPUTE = process.env.DEMO_COMPUTE !== "0";
const COMPUTE_PORT = 15061;
const GATEWAY_KEY = `demo-gw-${Math.random().toString(36).slice(2)}`;
const COMPUTE_TOKEN = `demo-ct-${Math.random().toString(36).slice(2)}`;
const COMPUTE_NAME = "slate-demo-compute";
const docker = (...a: string[]) => execFileSync("docker", a, { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
const f = await startFixture({
  instance: `demo-${Date.now().toString(36)}`,
  cwd: appDir,
  workerName: "slate-analytics",
  config: { flushBytes: 256 * 1024, idleFlushMs: 1000, l0CompactTrigger: 4 },
  env: {
    ANALYTICS_TAIL_EVICTION: "1",
    EXPORT_IDLE_MS: "500",
    EXPORT_TUNING: JSON.stringify({ maxSeqs: 200 }),
    ...(WITH_COMPUTE
      ? { LAKE_COMPUTE_URL: `http://127.0.0.1:${COMPUTE_PORT}`, LAKE_COMPUTE_TOKEN: COMPUTE_TOKEN, LAKE_GATEWAY_KEY: GATEWAY_KEY, COMPACT_MIN_FILES: "4", COMPACT_INTERVAL_MS: "3600000", COMPACT_SNAPSHOT_AGE_MS: "0", COMPACT_FILE_GRACE_MS: "0" }
      : {}),
  },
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
  if (WITH_COMPUTE) out.compute = await computePart(all, teams);
  if (WITH_COMPUTE) out.pass = out.pass && (out.compute as any).pass;
  mkdirSync(join(repo, "results"), { recursive: true });
  writeFileSync(join(repo, "results", "analytics-demo.json"), JSON.stringify(out, null, 2));
  show("result", out.pass ? "PASS" : "FAIL");
} finally {
  if (WITH_COMPUTE) docker("rm", "-f", COMPUTE_NAME);
  await stopFixture(f);
}

/** Expected per-team counts are computed here from what was captured; the Worker + container must match. */
async function computePart(all: ReturnType<typeof events> extends Iterable<infer T> ? T[] : never, teams: number[]) {
  // The container runs on the host network so 127.0.0.1 is this machine (where alchemy dev listens).
  docker("rm", "-f", COMPUTE_NAME);
  docker("run", "-d", "--name", COMPUTE_NAME, "--network", "host", "--cpus", "2", "--memory", "8g",
    "-e", `PORT=${COMPUTE_PORT}`, "-e", `COMPUTE_TOKEN=${COMPUTE_TOKEN}`, "-e", `S3_ENDPOINT=${f.url}/__lake-s3`,
    "-e", `S3_ACCESS_KEY_ID=${GATEWAY_KEY}`, "-e", "S3_SECRET_ACCESS_KEY=unused", "-e", "MEMORY_LIMIT_MB=6144", "slate-lake-compute:local");
  const res: Record<string, unknown> = {};
  const expected = new Map<number, number>();
  for (let i = 0; i < all.length; i += 50) expected.set(teams[(i / 50) % teams.length]!, (expected.get(teams[(i / 50) % teams.length]!) ?? 0) + Math.min(50, all.length - i));
  const SQL = "SELECT count(*) n, count(DISTINCT uuid) u FROM events";
  const TRENDS = "SELECT date_trunc('day', timestamp) d, count(*) c FROM events WHERE event = '$pageview' GROUP BY 1 ORDER BY 1";
  const FUNNEL_SETUP = ["CREATE TABLE e AS SELECT distinct_id, event, timestamp ts FROM events WHERE event IN ('$pageview','signup_started','signup_completed')"];
  const FUNNEL = `WITH s1 AS (SELECT distinct_id, min(ts) t1 FROM e WHERE event = '$pageview' GROUP BY 1),
    s2 AS (SELECT s1.distinct_id, t1, min(e.ts) t2 FROM s1 JOIN e USING (distinct_id) WHERE e.event = 'signup_started' AND e.ts > t1 AND e.ts <= t1 + INTERVAL '1 hour' GROUP BY 1, 2)
    SELECT (SELECT count(*) FROM s1) a, (SELECT count(*) FROM s2) b`;
  for (let i = 0; ; i++) {
    const r = await api("POST", "/analytics/v1/query", { team: teams[0], sql: "SELECT 1 x" });
    if (r.status === 200) break;
    if (i > 100) throw new Error(`lake-compute not reachable through the Worker: ${JSON.stringify(r.body).slice(0, 400)}`);
    await new Promise((r) => setTimeout(r, 200));
  }
  const round = async (label: string) => {
    const per: any[] = [];
    let ok = true;
    for (const team of teams) {
      const q = (await api("POST", "/analytics/v1/query", { team, sql: SQL })).body;
      if (q.error) throw new Error(`${label} team ${team}: ${JSON.stringify(q)}`);
      const good = q.rows[0].n === expected.get(team) && q.rows[0].u === expected.get(team);
      ok &&= good;
      per.push({ team, n: q.rows[0].n, expected: expected.get(team), coldFiles: q.coldFiles, pruned: q.coldFilesPruned, tailRows: q.cuts[0].tailRows, ms: q.ms, computeMs: q.compute.ms, s3Requests: q.compute.s3Requests });
    }
    const tr = (await api("POST", "/analytics/v1/query", { team: teams[0], sql: TRENDS })).body;
    const fu = (await api("POST", "/analytics/v1/query", { team: teams[0], sql: FUNNEL, setup: FUNNEL_SETUP })).body;
    show(`${label}: fresh counts = expected (8 teams)`, ok);
    show(`${label}: per-query`, { coldFiles: per.map((p) => p.coldFiles), s3Requests: per.map((p) => p.s3Requests), ms: per.map((p) => p.ms) });
    return { ok, per, trends: tr.rows, funnel: fu.rows, trendsMs: tr.ms, funnelMs: fu.ms };
  };
  const before = await round("before compaction");
  const tc = performance.now();
  const comp = (await api("POST", "/analytics/v1/compact")).body;
  if (comp.error) throw new Error(`compact: ${JSON.stringify(comp)}`);
  const t = (await api("GET", "/iceberg/v1/namespaces/analytics/tables/events")).body.metadata;
  const head = t.snapshots.find((s: any) => s["snapshot-id"] === t["current-snapshot-id"]);
  show("compaction (LayoutCompactor → lake-compute)", { partitions: comp.partitions.length, filesIn: comp.partitions.reduce((a: number, p: any) => a + p.filesIn, 0), filesOut: comp.partitions.reduce((a: number, p: any) => a + p.filesOut, 0), failed: comp.partitions.filter((p: any) => p.commit !== "committed").length, ms: Math.round(performance.now() - tc), totalDataFiles: Number(head.summary["total-data-files"]), totalRecords: Number(head.summary["total-records"]) });
  const after = await round("after compaction");
  // Read-your-writes over the unexported tail: capture, then query with the receipt immediately.
  const extra = [...events(300, 4242)];
  const rc = await api("POST", "/analytics/v1/capture", { team: teams[0], requestId: "demo-tail", events: extra.map((e) => ({ event: e.event, distinct_id: e.distinct_id, timestamp: e.timestamp, uuid: `tail-${e.uuid}` })) }, "demo-writer");
  const ryw = (await api("POST", "/analytics/v1/query", { team: teams[0], sql: SQL, receipts: [rc.body] })).body;
  const rywOk = ryw.rows[0].n === expected.get(teams[0]!)! + 300;
  show("read-your-writes (300 just-captured events)", { n: ryw.rows[0].n, expected: expected.get(teams[0]!)! + 300, tailRows: ryw.cuts[0].tailRows, ok: rywOk });
  // Identity (option B): merge real users of team[0]; unique persons must drop by exactly the merges.
  const team0 = teams[0]!;
  const ids = [...new Set(all.filter((_, i) => teams[Math.floor(i / 50) % teams.length] === team0).map((e) => e.distinct_id))];
  const PERSONS = "SELECT count(DISTINCT distinct_id) ids, count(DISTINCT person_id) persons FROM events";
  const p0 = (await api("POST", "/analytics/v1/query", { team: team0, sql: PERSONS })).body.rows[0];
  const [x, y, z] = ids as [string, string, string];
  const ti = performance.now();
  if ((await api("POST", "/analytics/v1/identify", { team: team0, anon: x, user: `login-${x}` }, "demo-writer")).status !== 200) throw new Error("identify failed");
  await api("POST", "/analytics/v1/alias", { team: team0, a: y, b: `login-${x}` }, "demo-writer");
  await api("POST", "/analytics/v1/alias", { team: team0, a: z, b: y }, "demo-writer");
  const refused = (await api("POST", "/analytics/v1/identify", { team: team0, anon: "undefined", user: x }, "demo-writer")).status;
  let person = "";
  for (;;) {
    person = (await api("GET", `/analytics/v1/person?team=${team0}&distinct_id=${encodeURIComponent(z)}`)).body.person;
    if (person === `person:${x}`) break;
    if (performance.now() - ti > 30_000) throw new Error(`identity not materialized: ${person}`);
    await new Promise((r) => setTimeout(r, 50));
  }
  const mergeVisibleMs = Math.round(performance.now() - ti);
  const p1 = (await api("POST", "/analytics/v1/query", { team: team0, sql: PERSONS })).body;
  const identityOk = p1.rows[0].ids === p0.ids && p1.rows[0].persons === p0.persons - 2 && refused === 400;
  show("identity: 3 users merged (identify + 2 alias)", { idsBefore: p0.ids, personsBefore: p0.persons, personsAfter: p1.rows[0].persons, expected: p0.persons - 2, mergeVisibleMs, junkIdRefused: refused === 400, overrides: p1.identity.overrides, ok: identityOk });
  const same = JSON.stringify(before.trends) === JSON.stringify(after.trends) && JSON.stringify(before.funnel) === JSON.stringify(after.funnel);
  show("trends + funnel identical before/after compaction", same);
  res.before = before;
  res.compaction = { ...comp, totalDataFilesAfter: Number(head.summary["total-data-files"]) };
  res.after = after;
  res.readYourWrites = { n: ryw.rows[0].n, tailRows: ryw.cuts[0].tailRows, ok: rywOk };
  res.identity = { idsBefore: p0.ids, personsBefore: p0.persons, personsAfter: p1.rows[0].persons, mergeVisibleMs, person, ok: identityOk };
  res.pass = before.ok && after.ok && rywOk && same && comp.partitions.length > 0 && comp.partitions.every((p: any) => p.commit === "committed") && identityOk;
  return res;
}
