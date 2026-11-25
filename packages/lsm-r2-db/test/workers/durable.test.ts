/**
 * End-to-end through the API Worker, the shard-owner Durable Object (SQLite),
 * the emulated R2 bucket and the emulated Queue.
 */
import { abortAllDurableObjects } from "cloudflare:test";
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { ShardEngine } from "../../src/core/engine.ts";
import { shardClient } from "../../src/cloudflare/shard-owner.ts";
import { call, E, until } from "./helpers.ts";

const segmentOn = (shard: number, tag: string) =>
  Effect.gen(function* () {
    for (let i = 0; i < 500; i++) if ((yield* call("GET", `/v1/route?key=${tag}${i}/x`)).body.shard === shard) return `${tag}${i}`;
    return yield* Effect.die(new Error("no segment"));
  });

describe("DECISIVE: acknowledged state survives loss of all DO memory and SQLite (R2 preserved)", () => {
  it.live("batches, deletions, snapshots and dedupe receipts are rebuilt from R2 alone", () =>
    Effect.gen(function* () {
      const S = 1;
      const seg = yield* segmentOn(S, "acc");
      const other = yield* segmentOn(2, "iso");
      const ow = yield* call("PUT", `/v1/kv/${other}/k`, "other-shard");
      const model = new Map<string, string>();
      const log: { seq: number; ops: [string, string | null][] }[] = [];
      const acked: { requestId: string; ops: any[]; seq: number }[] = [];
      const apply = (seq: number) => {
        const m = new Map<string, string>();
        for (const b of [...log].sort((a, c) => a.seq - c.seq)) if (b.seq <= seq) for (const [k, v] of b.ops) v === null ? m.delete(k) : m.set(k, v);
        return m;
      };
      const send = (i: number, phase: string) =>
        Effect.gen(function* () {
          const keys = [`${seg}/b${i}/1`, `${seg}/b${i}/2`, `${seg}/b${i}/3`];
          const ops: any[] = keys.map((k) => ({ op: "put", key: k, value: `${phase}-${i}` }));
          if (i % 5 === 4) ops.push({ op: "delete", key: `${seg}/b${i - 2}/2` });
          const requestId = `acc-${phase}-${i}`;
          const r = yield* call("POST", "/v1/batch", { requestId, ops });
          expect(r.status).toBe(200);
          acked.push({ requestId, ops, seq: r.body.seq });
          log.push({ seq: r.body.seq, ops: ops.map((o) => [o.key, o.op === "put" ? o.value : null]) });
        });
      yield* Effect.all(Array.from({ length: 25 }, (_, i) => send(i, "p1")), { concurrency: "unbounded" });
      yield* call("POST", `/admin/${S}/flush`);
      yield* Effect.all(Array.from({ length: 25 }, (_, i) => send(i, "p2")), { concurrency: "unbounded" });
      const snap = yield* call("POST", "/v1/snapshots", { shard: S, ttlMs: 3_600_000 });
      expect(snap.status).toBe(200);
      const snapView = apply(snap.body.seq);
      yield* call("POST", `/admin/${S}/flush`);
      // compaction through the queue, then an unflushed tail on top
      yield* call("POST", `/admin/${S}/compact`);
      yield* until(call("GET", `/admin/${S}/status`), (r) => r.body.l1 > 0 && r.body.l0 === 0);
      yield* Effect.all(Array.from({ length: 15 }, (_, i) => send(i + 100, "p3")), { concurrency: "unbounded" });
      yield* call("DELETE", `/v1/kv/${seg}/b0/1`);
      log.push({ seq: (yield* call("GET", `/admin/${S}/status`)).body.lastSeq, ops: [[`${seg}/b0/1`, null]] });
      const before = (yield* call("GET", `/admin/${S}/status`)).body;
      expect(before.wals).toBeGreaterThan(0); // part of the state lives only in the WAL tail
      for (const [k, v] of apply(before.lastSeq)) model.set(k, v);

      // ---- lose everything local: SQLite + alarm + memory (R2 untouched) ----
      yield* call("POST", `/test/${S}/erase-local`);
      yield* Effect.promise(() => abortAllDurableObjects());
      const local = yield* call("GET", `/test/${S}/local`);
      expect(local.body).toMatchObject({ meta: [], engineLoaded: false });

      // ---- reopen and verify ----
      const after = (yield* call("GET", `/admin/${S}/status`)).body;
      expect(after.lastSeq).toBe(before.lastSeq);
      expect(after.epoch).toBe(before.epoch + 1);
      expect(after.metrics.recovery.walsReplayed).toBe(before.wals);
      const scan = yield* call("GET", `/v1/scan?prefix=${seg}/&limit=1000`);
      expect(Object.fromEntries(scan.body.items.map((x: any) => [x.key, x.value]))).toEqual(Object.fromEntries([...model].sort()));
      // snapshot lease and view survive (independent reader, no owner)
      const ss = yield* call("GET", `/v1/snapshots/${S}/${snap.body.id}/scan?prefix=${seg}/&limit=1000`);
      expect(ss.status).toBe(200);
      expect(Object.fromEntries(ss.body.items.map((x: any) => [x.key, x.value]))).toEqual(Object.fromEntries([...snapView].sort()));
      expect(after.snapshots.map((s: any) => s.id)).toContain(snap.body.id);
      // dedupe receipts survive: every retry returns its original receipt
      for (const a of acked) {
        const r = yield* call("POST", "/v1/batch", { requestId: a.requestId, ops: a.ops });
        expect(r.body).toMatchObject({ seq: a.seq, deduplicated: true });
      }
      const mismatch = yield* call("POST", "/v1/batch", { requestId: acked[0]!.requestId, ops: [{ op: "put", key: `${seg}/zzz`, value: "1" }] });
      expect(mismatch.status).toBe(422);
      // unrelated shard untouched
      expect((yield* call("GET", `/v1/kv/${other}/k`)).body).toMatchObject({ value: "other-shard", seq: ow.body.seq });
      // local SQLite holds only control state (no per-mutation rows)
      const local2 = yield* call("GET", `/test/${S}/local`);
      expect(local2.body.tables).toEqual(["meta"]);
      expect(local2.body.meta.length).toBeLessThanOrEqual(2);
    }),
  );
});

describe("Queue-driven compaction", () => {
  it.live("duplicate queue delivery installs once; data and snapshots intact", () =>
    Effect.gen(function* () {
      const S = 3;
      const seg = yield* segmentOn(S, "dup");
      for (let r = 0; r < 3; r++) {
        yield* Effect.all(Array.from({ length: 20 }, (_, i) => call("PUT", `/v1/kv/${seg}/${i}`, `r${r}`)), { concurrency: "unbounded" });
        yield* call("POST", `/admin/${S}/flush`);
      }
      const planned = yield* shardClient(E, S).planCompaction(true);
      if (!planned) return yield* Effect.die(new Error("no job"));
      const msg = planned as ReturnType<typeof ShardEngine.message>;
      yield* Effect.promise(() => E.COMPACTION_QUEUE.send(msg));
      yield* Effect.promise(() => E.COMPACTION_QUEUE.send(msg));
      const st = yield* until(call("GET", `/admin/${S}/status`), (r) => r.body.jobs.some((j: any) => j.jobId === msg.jobId && j.status === "installed"));
      yield* Effect.sleep(500);
      const st2 = (yield* call("GET", `/admin/${S}/status`)).body;
      expect(st2.metrics.compactionsInstalled).toBe(1);
      // The duplicate installed nothing: the table set is the one the first install produced.
      // (The generation itself may move: the shard's maintenance alarm can commit in the meantime.)
      expect(st2.l1Keys).toEqual(st.body.l1Keys);
      expect(st2.l0).toBe(0);
      for (let i = 0; i < 20; i++) expect((yield* call("GET", `/v1/kv/${seg}/${i}`)).body.value).toBe("r2");
    }),
  );

  it.live("alarm-driven maintenance flushes and dispatches compaction without explicit calls", () =>
    Effect.gen(function* () {
      const S = 0;
      yield* call("POST", `/test/${S}/restart`, { config: { flushBytes: 2048, l0CompactTrigger: 2 } });
      const seg = yield* segmentOn(S, "alarm");
      for (let i = 0; i < 120; i++) yield* call("PUT", `/v1/kv/${seg}/${i}`, "x".repeat(64));
      const st = yield* until(call("GET", `/admin/${S}/status`), (r) => r.body.metrics.compactionsInstalled > 0 && r.body.metrics.flushes >= 2, 30_000);
      expect(st.body.do.alarmsRun + st.body.metrics.flushes).toBeGreaterThan(0);
      const scan = yield* call("GET", `/v1/scan?prefix=${seg}/&limit=1000`);
      expect(scan.body.items.length).toBe(120);
    }),
  );
});
