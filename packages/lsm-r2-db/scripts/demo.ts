/**
 * Runnable client example. `pnpm demo` starts its own temporary fixture;
 * `pnpm demo -- http://127.0.0.1:1337` uses a running `pnpm dev`.
 */
import { Console, Effect } from "effect";
import { SlateClient } from "../src/client.ts";
import { fixture, runLocal } from "./local.ts";

const show = (label: string, v: unknown) => Console.log(`${label.padEnd(44)} ${JSON.stringify(v)}`);

runLocal(
  Effect.gen(function* () {
    const external = process.argv.find((a) => a.startsWith("http"));
    const f = external ? null : yield* fixture({ instance: `demo-${Date.now().toString(36)}` });
    const c = yield* SlateClient.make({ baseUrl: external ?? f!.url, token: f?.token ?? process.env.SLATE_TOKEN });
    const tag = Date.now().toString(36);
    const t = `demo${tag}`;
    const shard = yield* c.route(`${t}/x`);
    yield* show("route segment → shard", { segment: t, shard });
    const fruit = [{ op: "put", key: `${t}/apple`, value: "red" }, { op: "put", key: `${t}/banana`, value: "yellow" }, { op: "put", key: `${t}/cherry`, value: "dark" }] as const;
    yield* show("atomic batch receipt", yield* c.batch([...fruit], `demo-${tag}-1`));
    yield* show("retry same requestId (lost ack)", yield* c.batch([...fruit], `demo-${tag}-1`));
    const snap = yield* c.snapshot(shard, 120_000);
    yield* show("snapshot lease (stored in R2 chain)", snap);
    const r2 = yield* c.batch([{ op: "put", key: `${t}/apple`, value: "green" }, { op: "delete", key: `${t}/banana` }]);
    yield* show("read-your-writes get(minSeq)", yield* c.get(`${t}/apple`, { minSeq: r2.seq }));
    yield* show("current scan", (yield* c.scan(`${t}/`)).items);
    yield* show("snapshot scan (independent reader)", (yield* c.snapshotScan(shard, snap.id, `${t}/`)).items);
    yield* show("flush hot tail → L0 SST", yield* c.admin(shard, "flush"));
    yield* show("compact via Queue job", (yield* c.admin(shard, "compact")).planned);
    for (let i = 0; i < 100; i++) {
      if ((yield* c.admin(shard, "status")).l0 === 0) break;
      yield* Effect.sleep(100);
    }
    yield* show("snapshot get after compaction", yield* c.snapshotGet(shard, snap.id, `${t}/banana`));
    const st = yield* c.admin(shard, "status");
    yield* show("shard status", { gen: st.gen, epoch: st.epoch, lastSeq: st.lastSeq, l0: st.l0, l1: st.l1, wals: st.wals, r2: { classA: st.r2.classA, classB: st.r2.classB }, sqliteWrites: st.do.sqliteWrites });
    yield* show("release snapshot", yield* c.releaseSnapshot(shard, snap.id));
  }),
);
