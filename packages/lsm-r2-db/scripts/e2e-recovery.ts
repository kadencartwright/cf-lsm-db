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
import { join } from "node:path";
import { Console, Effect, FileSystem, Fiber } from "effect";
import { type BatchOp, SlateClient } from "../src/client.ts";
import { eraseDoState, fixture, r2Files, root, runLocal } from "./local.ts";

const instance = `e2e-${Date.now().toString(36)}`;
const config = { flushBytes: 64 * 1024, blockBytes: 1024, tableBytes: 64 * 1024, l0CompactTrigger: 3, checkpointEvery: 16, groupDelayMs: 2 };
const assert = (c: unknown, m: string) => (c ? Effect.void : Effect.fail(`ASSERTION FAILED: ${m}`));

const program = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const evidence: Record<string, unknown> = { instance, startedAt: new Date().toISOString(), config };
  let f = yield* fixture({ instance, testHooks: true, config });
  const c = yield* SlateClient.make({ baseUrl: f.url, retries: 0, token: f.token });
  const segmentOn = (prefix: string, shard: number) =>
    Effect.gen(function* () {
      for (let i = 0; i < 1000; i++) if ((yield* c.route(`${prefix}${i}/x`)) === shard) return `${prefix}${i}`;
      return yield* Effect.fail("no segment");
    });
  const S = 1;
  const seg = yield* segmentOn("acc", S);
  const otherSeg = yield* segmentOn("iso", 2);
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
  const record = (requestId: string, ops: BatchOp[], seq: number) =>
    Effect.sync(() => {
      acked.push({ requestId, ops, seq });
      log.push({ seq, ops });
    });
  const send = (i: number, phase: string) => {
    const ops = batchOps(i, phase);
    const requestId = `${phase}-${i}`;
    return c.batch(ops, requestId).pipe(Effect.flatMap((r) => record(requestId, ops, r.seq)));
  };
  yield* c.put(`${otherSeg}/k`, "other-shard");
  for (let round = 0; round < 3; round++) {
    yield* Effect.forEach(Array.from({ length: 40 }, (_, i) => round * 40 + i), (i) => send(i, `r${round}`), { concurrency: "unbounded", discard: true });
    yield* c.admin(S, "flush");
  }
  const snap = yield* c.snapshot(S, 3_600_000);
  const snapView = view(snap.seq);
  yield* c.admin(S, "compact");
  for (let i = 0; i < 200; i++) {
    const st = yield* c.admin(S, "status");
    if (st.l1 > 0 && st.l0 === 0) break;
    yield* Effect.sleep(100);
  }
  yield* Effect.forEach(Array.from({ length: 30 }, (_, i) => 200 + i), (i) => send(i, "tail"), { concurrency: "unbounded", discard: true });
  const before = yield* c.admin(S, "status");
  yield* assert(before.l1 > 0, "compaction installed through the queue");
  yield* assert(before.wals > 0, "an unflushed WAL tail exists");
  const doId = (yield* c.test<{ id: string }>("GET", `${S}/do-id`)).id;

  // ---- crash: SIGKILL the runtime while batches are in flight ----
  const inflight = Array.from({ length: 40 }, (_, i) => ({ requestId: `crash-${i}`, ops: batchOps(500 + i, "crash") }));
  const crashWrites = yield* Effect.forEach(
    inflight,
    (q) =>
      c.batch(q.ops, q.requestId).pipe(
        Effect.flatMap((r) => record(q.requestId, q.ops, r.seq)),
        Effect.as("acked" as const),
        Effect.orElseSucceed(() => "lost" as const),
      ),
    { concurrency: "unbounded" },
  ).pipe(Effect.forkChild);
  yield* Effect.sleep(30);
  yield* f.stop(true);
  const crashOutcomes = yield* Fiber.join(crashWrites);
  evidence.crash = { inflight: inflight.length, ackedBeforeKill: crashOutcomes.filter((x) => x === "acked").length, lostAcks: crashOutcomes.filter((x) => x === "lost").length };

  // ---- erase ONLY this shard's DO SQLite; keep R2 ----
  const r2Before = (yield* r2Files).length;
  const doFilesBefore = yield* fs.readDirectory(f.doDir);
  const removed = yield* eraseDoState(f, doId);
  yield* assert(removed.length > 0 && removed.every((n) => n.startsWith(doId)), "removed only the test shard's sqlite files");
  const doFilesAfter = yield* fs.readDirectory(f.doDir);
  yield* assert((yield* r2Files).length === r2Before, "R2 files untouched");
  evidence.erased = { doId, removed, otherDoFilesKept: doFilesAfter, doFilesBefore: doFilesBefore.length, r2FilesPreserved: r2Before };

  // ---- restart on the same stage / persisted emulator state ----
  f = yield* fixture({ instance, testHooks: true, config });
  const c2 = yield* SlateClient.make({ baseUrl: f.url, retries: 0, token: f.token });
  const local = yield* c2.test("GET", `${S}/local`);
  yield* assert(local.meta.length === 0 && !local.engineLoaded, "the test DO starts with empty SQLite");
  const after = yield* c2.admin(S, "status");
  const last = acked.reduce((m, a) => Math.max(m, a.seq), 0);
  yield* assert(after.lastSeq >= last, `recovered lastSeq ${after.lastSeq} >= highest acked ${last}`);
  yield* assert(after.epoch > before.epoch, "a new owner epoch was claimed");
  // Lost-ack batches: each is atomic (all keys or none) and a retry deduplicates.
  const lostApplied: string[] = [];
  for (const q of inflight) {
    if (acked.some((a) => a.requestId === q.requestId)) continue;
    const puts = q.ops.filter((o) => o.op === "put") as { key: string; value: string }[];
    const got = yield* Effect.forEach(puts, (o) => c2.get(o.key), { concurrency: "unbounded" });
    const present = got.filter((g, i) => g.value === puts[i]!.value).length;
    yield* assert(present === 0 || present === puts.length, `batch ${q.requestId} is atomic (${present}/${puts.length})`);
    const r = yield* c2.batch(q.ops, q.requestId);
    yield* assert(r.deduplicated === (present === puts.length), `retry of ${q.requestId}: dedup=${r.deduplicated} present=${present}`);
    if (present) lostApplied.push(q.requestId);
    yield* record(q.requestId, q.ops, r.seq);
  }
  (evidence.crash as Record<string, unknown>).lostButCommitted = lostApplied.length;
  // Full content check against the reference model.
  const expected = view(Math.max(...acked.map((a) => a.seq)));
  const got = new Map<string, string>();
  let afterKey: string | undefined;
  for (;;) {
    const p = yield* c2.scan(`${seg}/`, { limit: 1000, after: afterKey });
    for (const it of p.items) got.set(it.key, it.value);
    if (!p.more) break;
    afterKey = p.nextAfter!;
  }
  yield* assert(got.size === expected.size && [...expected].every(([k, v]) => got.get(k) === v), `all acknowledged batches/deletions present (${got.size} vs ${expected.size})`);
  // Snapshot lease + view (independent reader).
  const ss = yield* c2.snapshotScan(S, snap.id, `${seg}/`, 1000);
  yield* assert(ss.seq === snap.seq && ss.items.length === snapView.size && ss.items.every((i) => snapView.get(i.key) === i.value), "snapshot view survived");
  // Dedupe receipts.
  let dedup = 0;
  for (const a of acked) {
    const r = yield* c2.batch(a.ops, a.requestId);
    yield* assert(r.deduplicated && r.seq === a.seq, `receipt for ${a.requestId}`);
    dedup++;
  }
  const reuse = yield* c2.batch([{ op: "put", key: `${seg}/zz`, value: "1" }], acked[0]!.requestId).pipe(Effect.flip);
  yield* assert(reuse._tag === "SlateHttpError" && reuse.status === 422, "requestId reuse with different payload fails");
  const other = yield* c2.get(`${otherSeg}/k`);
  yield* assert(other.value === "other-shard", "other shard intact");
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
  yield* fs.makeDirectory(join(root, "results"), { recursive: true });
  yield* fs.writeFileString(join(root, "results", "e2e-recovery.json"), JSON.stringify(evidence, null, 2));
  yield* Console.log(JSON.stringify(evidence, null, 2));
});

runLocal(program);
