/**
 * Runnable client example. `pnpm demo` starts its own temporary fixture;
 * `pnpm demo -- http://127.0.0.1:1337` uses a running `pnpm dev`.
 */
import { SlateClient } from "../src/client.ts";
import { type Fixture, startFixture, stopFixture } from "./local.ts";

const external = process.argv.find((a) => a.startsWith("http"));
let f: Fixture | null = null;
const url = external ?? (f = await startFixture({ instance: `demo-${Date.now().toString(36)}` })).url;
const c = new SlateClient(url, 5, f?.token ?? process.env.SLATE_TOKEN);
const show = (label: string, v: unknown) => console.log(`${label.padEnd(44)} ${JSON.stringify(v)}`);
try {
  const tag = Date.now().toString(36);
  const t = `demo${tag}`;
  const shard = await c.route(`${t}/x`);
  show("route segment → shard", { segment: t, shard });
  const r1 = await c.batch([{ op: "put", key: `${t}/apple`, value: "red" }, { op: "put", key: `${t}/banana`, value: "yellow" }, { op: "put", key: `${t}/cherry`, value: "dark" }], `demo-${tag}-1`);
  show("atomic batch receipt", r1);
  show("retry same requestId (lost ack)", await c.batch([{ op: "put", key: `${t}/apple`, value: "red" }, { op: "put", key: `${t}/banana`, value: "yellow" }, { op: "put", key: `${t}/cherry`, value: "dark" }], `demo-${tag}-1`));
  const snap = await c.snapshot(shard, 120_000);
  show("snapshot lease (stored in R2 chain)", snap);
  const r2 = await c.batch([{ op: "put", key: `${t}/apple`, value: "green" }, { op: "delete", key: `${t}/banana` }]);
  show("read-your-writes get(minSeq)", await c.get(`${t}/apple`, { minSeq: r2.seq }));
  show("current scan", (await c.scan(`${t}/`)).items);
  show("snapshot scan (independent reader)", (await c.snapshotScan(shard, snap.id, `${t}/`)).items);
  show("flush hot tail → L0 SST", await c.admin(shard, "flush"));
  show("compact via Queue job", (await c.admin(shard, "compact")).planned);
  for (let i = 0; i < 100; i++) {
    const st = await c.admin(shard, "status");
    if (st.l0 === 0) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  show("snapshot get after compaction", await c.snapshotGet(shard, snap.id, `${t}/banana`));
  const st = await c.admin(shard, "status");
  show("shard status", { gen: st.gen, epoch: st.epoch, lastSeq: st.lastSeq, l0: st.l0, l1: st.l1, wals: st.wals, r2: { classA: st.r2.classA, classB: st.r2.classB }, sqliteWrites: st.do.sqliteWrites });
  show("release snapshot", await c.releaseSnapshot(shard, snap.id));
} finally {
  if (f) await stopFixture(f);
}
