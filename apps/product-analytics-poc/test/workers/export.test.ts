/**
 * Continuous export inside workerd: capture → engine (DO) → automatic, alarm-driven
 * export coordinator → Parquet (Rust→wasm) + Iceberg commit through the catalog DOs.
 * No manual export calls: the test only ingests and waits.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { events } from "../../src/events.ts";
import { call, E, until } from "./helpers.ts";

const capture = (team: number, n: number, seed: number) =>
  Effect.gen(function* () {
  const rows = [...events(n, seed)];
  let last: any;
  for (let i = 0; i < rows.length; i += 20) {
    const r = yield* call("POST", "/analytics/v1/capture", { team, requestId: `s${seed}-${i}`, events: rows.slice(i, i + 20).map((e) => ({ event: e.event, distinct_id: e.distinct_id, timestamp: e.timestamp, uuid: e.uuid, properties: { $browser: e.browser } })) }, "test-writer");
    expect(r.status).toBe(200);
    last = r.body;
  }
  return last as { shard: number; seq: number };
  });
const status = call("GET", "/analytics/v1/status", undefined, "test-reader").pipe(Effect.map((r) => r.body));

describe("analytics host: automatic continuous export", () => {
  it.live("exports incrementally and exactly once without manual triggers; the tail is evicted only after publication", () =>
    Effect.gen(function* () {
      const r1 = yield* capture(11, 200, 1);
      const shard = r1.shard;
      // Wait for the idle flush + coordinator alarms to publish everything.
      const s1 = yield* until(status, (s) => s.shards[shard].watermark >= s.shards[shard].lastSeq && s.shards[shard].cursor === s.shards[shard].watermark && s.shards[shard].lastSeq >= r1.seq);
      const st = s1.shards[shard];
      expect(st.coordinator.steps).toBeGreaterThan(1); // several bounded steps (maxSeqs = 8)
      expect(st.coordinator.exportedRows).toBe(200);
      expect(st.policies.length).toBe(1); // opt-in eviction installed by the app
      // More data later: incremental.
      const r2 = yield* capture(11, 100, 2);
      yield* until(status, (s) => s.shards[shard].watermark >= r2.seq);
      const t = (yield* call("GET", "/iceberg/v1/namespaces/analytics/tables/events")).body;
      const snap = t.metadata.snapshots.find((x: any) => x["snapshot-id"] === t.metadata["current-snapshot-id"]);
      expect(snap.summary["total-records"]).toBe("300");
      // Duplicate capture retries are deduplicated by the engine (no double export).
      const again = yield* call("POST", "/analytics/v1/capture", { team: 11, requestId: "s2-80", events: [...events(100, 2)].slice(80, 100).map((e) => ({ event: e.event, distinct_id: e.distinct_id, timestamp: e.timestamp, uuid: e.uuid, properties: { $browser: e.browser } })) }, "test-writer");
      expect(again.body.deduplicated).toBe(true);
      // Compaction with the retention policy evicts exported events from the DB tail.
      yield* call("POST", `/admin/${shard}/compact`);
      yield* until(call("GET", `/v1/scan?prefix=${encodeURIComponent("ev:11/")}&limit=5`).pipe(Effect.map((r) => r.body)), (b) => b.items.length === 0);
    }),
  );

  it.live("recovers from a crash between catalog commit and cursor advance (reconciliation), and refuses unauthenticated calls", () =>
    Effect.gen(function* () {
      expect((yield* call("POST", "/analytics/v1/capture", { team: 1, events: [{ event: "x", distinct_id: "d" }] }, null)).status).toBe(401);
      expect((yield* call("POST", "/analytics/v1/capture", { team: 1, events: [{ event: "x", distinct_id: "d" }] }, "test-reader")).status).toBe(403);
      expect((yield* call("GET", "/iceberg/v1/namespaces", undefined, null)).status).toBe(401);
      expect((yield* call("POST", "/admin/0/flush", undefined, "test-writer")).status).toBe(403);
      expect((yield* call("POST", "/test/0/clock", { offsetMs: 0 }, "test-writer")).status).toBe(403);
      // Identity facts share the shard but are never exported as events.
      expect((yield* call("POST", "/analytics/v1/identify", { team: 12, anon: "anon-7f3", user: "user@12" }, "test-writer")).status).toBe(200);
      // Arm the fault first: the next step that commits crashes right after its catalog commit.
      const shard = (yield* capture(12, 1, 2)).shard;
      yield* until(status, (x) => x.shards[shard].cursor === x.shards[shard].lastSeq);
      expect((yield* call("POST", `/analytics/v1/test-fault/${shard}`)).body).toBe(true);
      const r = yield* capture(12, 120, 3);
      expect(r.shard).toBe(shard);
      yield* call("POST", `/admin/${shard}/flush`);
      // /status is not one atomic read (table metadata first, then the shard, then the coordinator):
      // wait until a single response shows both the crash and the catalog ahead of the cursor.
      const mid = (yield* until(status, (x) => x.shards[shard].coordinator.lastError?.includes("injected crash") && x.shards[shard].watermark > (x.shards[shard].cursor ?? 0), 20_000)).shards[shard];
      expect(mid.watermark).toBeGreaterThan(mid.cursor ?? 0); // catalog ahead of the DB cursor
      expect(mid.coordinator.attempts).toBeGreaterThanOrEqual(1);
      // The automatic retry (backoff alarm) or a drain reconciles, then continues exactly once.
      const s = yield* until(status, (x) => x.shards[shard].watermark >= r.seq && x.shards[shard].cursor === x.shards[shard].watermark);
      expect(s.shards[shard].coordinator.attempts).toBe(0);
      const t = (yield* call("GET", "/iceberg/v1/namespaces/analytics/tables/events")).body;
      const total = t.metadata.snapshots.find((x: any) => x["snapshot-id"] === t.metadata["current-snapshot-id"]).summary["total-records"];
      expect(Number(total)).toBeGreaterThanOrEqual(121);
      void E;
    }),
  );
});
