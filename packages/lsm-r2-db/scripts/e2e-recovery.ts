/**
 * Process-level recovery acceptance test under `alchemy dev` (workerd + local
 * R2/Queue simulators, persisted under .alchemy/local).
 *
 *  1. Acknowledge batches (concurrent, multi-key, with deletes and requestIds),
 *     a snapshot, a flush and a queue-driven compaction, plus an unflushed tail.
 *  2. SIGKILL the whole runtime while more batches are in flight.
 *  3. Delete ONLY the test shard's Durable Object SQLite files on disk.
 *     The emulated R2 bucket (and other shards' DO files) are preserved.
 *  4. Restart `alchemy dev` on the same stage and verify: every acknowledged
 *     batch/deletion, the snapshot view, all dedupe receipts, and atomicity of
 *     batches whose acknowledgements were lost in the crash.
 */
import { mkdirSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import * as Effect from "effect/Effect";
import { type BatchOp, SlateClient } from "../src/client.ts";
import { eraseDoState, type Fixture, r2Files, root, startFixture, stopFixture } from "./local.ts";

const instance = `e2e-${Date.now().toString(36)}`;
const config = { flushBytes: 64 * 1024, blockBytes: 1024, tableBytes: 64 * 1024, l0CompactTrigger: 3, checkpointEvery: 16, groupDelayMs: 2 };
const assert = (c: unknown, m: string) => {
  if (!c) throw new Error(`ASSERTION FAILED: ${m}`);
};

const program = Effect.gen(function* () {
  const evidence: Record<string, unknown> = { instance, startedAt: new Date().toISOString(), config };
  let f: Fixture = yield* Effect.promise(() => startFixture({ instance, testHooks: true, config }));
  yield* Effect.addFinalizer(() => Effect.promise(() => stopFixture(f)));
  const c = new SlateClient(f.url, 0, f.token);
  const seg = yield* Effect.promise(async () => {
    for (let i = 0; i < 1000; i++) if ((await c.route(`acc${i}/x`)) === 1) return `acc${i}`;
    throw new Error("no segment");
  });
  const S = 1;
  const otherSeg = yield* Effect.promise(async () => {
    for (let i = 0; i < 1000; i++) if ((await c.route(`iso${i}/x`)) === 2) return `iso${i}`;
    throw new Error("no segment");
  });
  const model = new Map<string, string | null>();
  const log: { seq: number; ops: BatchOp[] }[] = [];
  const acked: { requestId: string; ops: BatchOp[]; seq: number }[] = [];
  const view = (seq: number) => {
    const m = new Map<string, string>();
    for (const b of [...log].sort((a, b) => a.seq - b.seq)) if (b.seq <= seq) for (const o of b.ops) o.op === "put" ? m.set(o.key, o.value) : m.delete(o.key);
    return m;
  };
  const batchOps = (i: number, phase: string): BatchOp[] => {
    const ops: BatchOp[] = [1, 2, 3].map((j) => ({ op: "put", key: `${seg}/b${String(i).padStart(4, "0")}/${j}`, value: `${phase}-${i}-${"x".repeat(200)}` }));
    if (phase !== "crash" && i % 7 === 6) ops.push({ op: "delete", key: `${seg}/b${String(i - 3).padStart(4, "0")}/2` });
    return ops;
  };
  const send = async (i: number, phase: string) => {
    const ops = batchOps(i, phase);
    const requestId = `${phase}-${i}`;
    const r = await c.batch(ops, requestId);
    acked.push({ requestId, ops, seq: r.seq });
    log.push({ seq: r.seq, ops });
  };
  yield* Effect.promise(async () => {
    await c.put(`${otherSeg}/k`, "other-shard");
    for (let round = 0; round < 3; round++) {
      await Promise.all(Array.from({ length: 40 }, (_, i) => send(round * 40 + i, `r${round}`)));
      await c.admin(S, "flush");
    }
  });
  const snap = yield* Effect.promise(() => c.snapshot(S, 3_600_000));
  const snapView = view(snap.seq);
  yield* Effect.promise(async () => {
    await c.admin(S, "compact");
    for (let i = 0; i < 200; i++) {
      const st = await c.admin(S, "status");
      if (st.l1 > 0 && st.l0 === 0) break;
      await new Promise((r) => setTimeout(r, 100));
    }
    await Promise.all(Array.from({ length: 30 }, (_, i) => send(200 + i, "tail")));
  });
  const before = yield* Effect.promise(() => c.admin(S, "status"));
  assert(before.l1 > 0, "compaction installed through the queue");
  assert(before.wals > 0, "an unflushed WAL tail exists");
  const doId = (yield* Effect.promise(() => c.test<{ id: string }>("GET", `${S}/do-id`))).id;

  // ---- crash: SIGKILL the runtime while batches are in flight ----
  const inflight: { requestId: string; ops: BatchOp[] }[] = [];
  const crashWrites = Array.from({ length: 40 }, (_, i) => {
    const ops = batchOps(500 + i, "crash");
    const requestId = `crash-${i}`;
    inflight.push({ requestId, ops });
    return c.batch(ops, requestId).then(
      (r) => {
        acked.push({ requestId, ops, seq: r.seq });
        log.push({ seq: r.seq, ops });
        return "acked";
      },
      () => "lost",
    );
  });
  yield* Effect.promise(() => new Promise((r) => setTimeout(r, 15)));
  yield* Effect.promise(() => stopFixture(f, true));
  const crashOutcomes = yield* Effect.promise(() => Promise.all(crashWrites));
  evidence.crash = { inflight: inflight.length, ackedBeforeKill: crashOutcomes.filter((x) => x === "acked").length, lostAcks: crashOutcomes.filter((x) => x === "lost").length };

  // ---- erase ONLY this shard's DO SQLite; keep R2 ----
  const r2Before = r2Files().length;
  const doFilesBefore = readdirSync(f.doDir);
  const removed = eraseDoState(f, doId);
  assert(removed.length > 0 && removed.every((n) => n.startsWith(doId)), "removed only the test shard's sqlite files");
  const doFilesAfter = readdirSync(f.doDir);
  assert(r2Files().length === r2Before, "R2 files untouched");
  evidence.erased = { doId, removed, otherDoFilesKept: doFilesAfter, doFilesBefore: doFilesBefore.length, r2FilesPreserved: r2Before };

  // ---- restart on the same stage / persisted emulator state ----
  f = yield* Effect.promise(() => startFixture({ instance, testHooks: true, config }));
  const c2 = new SlateClient(f.url, 0, f.token);
  const local = yield* Effect.promise(() => c2.test("GET", `${S}/local`));
  assert(local.meta.length === 0 && !local.engineLoaded, "the test DO starts with empty SQLite");
  const after = yield* Effect.promise(() => c2.admin(S, "status"));
  const last = acked.reduce((m, a) => Math.max(m, a.seq), 0);
  assert(after.lastSeq >= last, `recovered lastSeq ${after.lastSeq} >= highest acked ${last}`);
  assert(after.epoch > before.epoch, "a new owner epoch was claimed");
  // Lost-ack batches: each is atomic (all keys or none) and a retry deduplicates.
  const lostApplied: string[] = [];
  yield* Effect.promise(async () => {
    for (const q of inflight) {
      if (acked.some((a) => a.requestId === q.requestId)) continue;
      const puts = q.ops.filter((o) => o.op === "put") as { key: string; value: string }[];
      const got = await Promise.all(puts.map((o) => c2.get(o.key)));
      const present = got.filter((g, i) => g.value === puts[i]!.value).length;
      assert(present === 0 || present === puts.length, `batch ${q.requestId} is atomic (${present}/${puts.length})`);
      const r = await c2.batch(q.ops, q.requestId);
      assert(r.deduplicated === (present === puts.length), `retry of ${q.requestId}: dedup=${r.deduplicated} present=${present}`);
      if (present) lostApplied.push(q.requestId);
      acked.push({ requestId: q.requestId, ops: q.ops, seq: r.seq });
      log.push({ seq: r.seq, ops: q.ops });
    }
  });
  (evidence.crash as Record<string, unknown>).lostButCommitted = lostApplied.length;
  // Full content check against the reference model.
  const finalSeq = Math.max(...acked.map((a) => a.seq));
  const expected = view(finalSeq);
  const got = new Map<string, string>();
  yield* Effect.promise(async () => {
    let after: string | undefined;
    for (;;) {
      const p = await c2.scan(`${seg}/`, { limit: 1000, after });
      for (const it of p.items) got.set(it.key, it.value);
      if (!p.more) break;
      after = p.nextAfter!;
    }
  });
  assert(got.size === expected.size && [...expected].every(([k, v]) => got.get(k) === v), `all acknowledged batches/deletions present (${got.size} vs ${expected.size})`);
  // Snapshot lease + view (independent reader).
  const ss = yield* Effect.promise(() => c2.snapshotScan(S, snap.id, `${seg}/`, 1000));
  assert(ss.seq === snap.seq && ss.items.length === snapView.size && ss.items.every((i) => snapView.get(i.key) === i.value), "snapshot view survived");
  // Dedupe receipts.
  let dedup = 0;
  yield* Effect.promise(async () => {
    for (const a of acked) {
      const r = await c2.batch(a.ops, a.requestId);
      assert(r.deduplicated && r.seq === a.seq, `receipt for ${a.requestId}`);
      dedup++;
    }
    const mm = await c2.batch([{ op: "put", key: `${seg}/zz`, value: "1" }], acked[0]!.requestId).then(() => 200, (e) => e.status);
    assert(mm === 422, "requestId reuse with different payload fails");
  });
  const other = yield* Effect.promise(() => c2.get(`${otherSeg}/k`));
  assert(other.value === "other-shard", "other shard intact");
  Object.assign(evidence, {
    shard: S,
    segment: seg,
    ackedBatches: acked.length,
    keysVerified: got.size,
    snapshot: { id: snap.id, seq: snap.seq, keys: snapView.size },
    receiptsVerified: dedup,
    before: { gen: before.gen, epoch: before.epoch, lastSeq: before.lastSeq, wals: before.wals, l0: before.l0, l1: before.l1 },
    after: { gen: after.gen, epoch: after.epoch, lastSeq: after.lastSeq, recovery: after.metrics.recovery, recoveryR2: after.r2 },
    result: "PASS",
  });
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(join(root, "results", "e2e-recovery.json"), JSON.stringify(evidence, null, 2));
  console.log(JSON.stringify(evidence, null, 2));
});

await Effect.runPromise(Effect.scoped(program)).catch((e) => {
  console.error(e);
  process.exit(1);
});
