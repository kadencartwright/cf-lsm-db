/**
 * Restart/recovery against the PERSISTENT dev fixture state (.alchemy/local, instance "dev").
 *   pnpm restart-check           write markers, stop alchemy dev, start again, verify
 *   pnpm restart-check -- erase  additionally delete that shard's DO SQLite while stopped
 * Do not run while `pnpm dev` is running (same fixture).
 */
import { Console, Effect } from "effect";
import { type Receipt, SlateClient } from "../src/client.ts";
import { eraseDoState, fixture, r2Files, runLocal } from "./local.ts";

runLocal(
  Effect.gen(function* () {
    const erase = process.argv.includes("erase");
    let f = yield* fixture({ instance: "dev", testHooks: true });
    let c = yield* SlateClient.make({ baseUrl: f.url, token: f.token });
    const tag = `rs${Date.now().toString(36)}`;
    const shard = yield* c.route(`${tag}/x`);
    const twin = (i: number) => [{ op: "put" as const, key: `${tag}/${i}`, value: `v${i}` }, { op: "put" as const, key: `${tag}/${i}/twin`, value: `v${i}` }];
    const receipts: Receipt[] = [];
    for (let i = 0; i < 20; i++) receipts.push(yield* c.batch(twin(i), `${tag}-${i}`));
    const before = yield* c.admin(shard, "status");
    const doId = (yield* c.test<{ id: string }>("GET", `${shard}/do-id`)).id;
    yield* f.stop();
    const r2Count = (yield* r2Files).length;
    const removed = erase ? yield* eraseDoState(f, doId) : [];
    const r2Preserved = (yield* r2Files).length === r2Count; // nothing under the emulated R2 dir was touched while stopped
    f = yield* fixture({ instance: "dev", testHooks: true });
    c = yield* SlateClient.make({ baseUrl: f.url, token: f.token });
    const after = yield* c.admin(shard, "status");
    let ok = true;
    for (let i = 0; i < 20; i++) {
      const [a, b] = yield* Effect.all([c.get(`${tag}/${i}`), c.get(`${tag}/${i}/twin`)], { concurrency: 2 });
      ok &&= a.value === `v${i}` && b.value === `v${i}`;
      const retry = yield* c.batch(twin(i), `${tag}-${i}`);
      ok &&= retry.deduplicated && retry.seq === receipts[i]!.seq;
    }
    yield* Console.log(JSON.stringify({ shard, erasedLocalDoState: removed, r2FilesPreserved: r2Preserved, before: { gen: before.gen, epoch: before.epoch, lastSeq: before.lastSeq }, after: { gen: after.gen, epoch: after.epoch, lastSeq: after.lastSeq, recovery: after.metrics.recovery }, verified: ok }, null, 2));
    if (!ok) return yield* Effect.fail("restart verification failed");
  }),
);
