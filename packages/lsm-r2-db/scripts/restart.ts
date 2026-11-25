/**
 * Restart/recovery against the PERSISTENT dev fixture state (.alchemy/local, instance "dev").
 *   pnpm restart-check           write markers, stop alchemy dev, start again, verify
 *   pnpm restart-check -- erase  additionally delete that shard's DO SQLite while stopped
 * Do not run while `pnpm dev` is running (same fixture).
 */
import { SlateClient } from "../src/client.ts";
import { eraseDoState, r2Files, startFixture, stopFixture } from "./local.ts";

const erase = process.argv.includes("erase");
let f = await startFixture({ instance: "dev", testHooks: true });
let c = new SlateClient(f.url, 5, f.token);
const tag = `rs${Date.now().toString(36)}`;
const shard = await c.route(`${tag}/x`);
const receipts = [];
for (let i = 0; i < 20; i++) receipts.push(await c.batch([{ op: "put", key: `${tag}/${i}`, value: `v${i}` }, { op: "put", key: `${tag}/${i}/twin`, value: `v${i}` }], `${tag}-${i}`));
const before = await c.admin(shard, "status");
const doId = (await c.test<{ id: string }>("GET", `${shard}/do-id`)).id;
await stopFixture(f);
const r2Count = r2Files().length;
const removed = erase ? eraseDoState(f, doId) : [];
const r2Preserved = r2Files().length === r2Count; // nothing under the emulated R2 dir was touched while stopped
f = await startFixture({ instance: "dev", testHooks: true });
c = new SlateClient(f.url, 5, f.token);
try {
  const after = await c.admin(shard, "status");
  let ok = true;
  for (let i = 0; i < 20; i++) {
    const [a, b] = await Promise.all([c.get(`${tag}/${i}`), c.get(`${tag}/${i}/twin`)]);
    ok &&= a.value === `v${i}` && b.value === `v${i}`;
    const retry = await c.batch([{ op: "put", key: `${tag}/${i}`, value: `v${i}` }, { op: "put", key: `${tag}/${i}/twin`, value: `v${i}` }], `${tag}-${i}`);
    ok &&= retry.deduplicated && retry.seq === receipts[i]!.seq;
  }
  console.log(JSON.stringify({ shard, erasedLocalDoState: removed, r2FilesPreserved: r2Preserved, before: { gen: before.gen, epoch: before.epoch, lastSeq: before.lastSeq }, after: { gen: after.gen, epoch: after.epoch, lastSeq: after.lastSeq, recovery: after.metrics.recovery }, verified: ok }, null, 2));
  if (!ok) process.exitCode = 1;
} finally {
  await stopFixture(f);
}
