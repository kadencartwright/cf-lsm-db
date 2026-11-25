/**
 * The sorted-run format over the real Cloudflare wire (workerd): explicit
 * activation through the admin route, a v1-shaped lease request over DO RPC is
 * refused with the typed error (never a view), and the API Worker's independent
 * reader (which asks for `view: 2`) keeps serving snapshot and published reads,
 * including across a trivial move to a deeper run.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { shardClient } from "../../src/cloudflare/shard-owner.ts";
import { call, E, until } from "./helpers.ts";

const segmentOn = (shard: number, tag: string) =>
  Effect.gen(function* () {
    for (let i = 0; i < 500; i++) if ((yield* call("GET", `/v1/route?key=${tag}${i}/x`)).body.shard === shard) return `${tag}${i}`;
    return yield* Effect.die(new Error("no segment"));
  });

const S = 2;

describe("sorted-run format over the wire", () => {
  it.live("activation is explicit; v1 lease requests are refused; v2 readers (the API Worker) keep reading through moves", () =>
    Effect.gen(function* () {
      const seg = yield* segmentOn(S, "fmt");
      const keys = Array.from({ length: 30 }, (_, i) => `${seg}/k${String(i).padStart(3, "0")}`);
      expect((yield* call("POST", "/v1/batch", { ops: keys.map((k) => ({ op: "put", key: k, value: `v-${k}` })) })).status).toBe(200);
      yield* call("POST", `/admin/${S}/flush`);
      yield* call("POST", `/admin/${S}/compact`);
      yield* until(call("GET", `/admin/${S}/status`), (r) => r.body.l1 > 0 && r.body.l0 === 0, 30_000);
      const snap = (yield* call("POST", "/v1/snapshots", { shard: S, ttlMs: 60_000 })).body;
      const owner = shardClient(E, S);
      // Before activation a v1-shaped request (no `view`) gets a complete L0 + L1 view.
      const legacy = yield* owner.acquireReadLease({ shared: false });
      expect(legacy.view).toHaveProperty("l1");
      expect((yield* call("GET", `/admin/${S}/status`)).body.format).toBe(1);

      const act = yield* call("POST", `/admin/${S}/activate-runs`);
      expect(act.status).toBe(200);
      expect(act.body.activated).toBe(true);
      expect((yield* call("GET", `/admin/${S}/status`)).body.format).toBe(2);

      // v1-shaped requests are refused with the typed error over RPC, before any view is produced.
      const refused = yield* Effect.flip(owner.acquireReadLease({ shared: false }));
      expect(refused._tag).toBe("IncompatibleFormat");
      expect(refused.message).toMatch(/view: 2/);
      const v2 = yield* owner.acquireReadLease({ shared: false, view: 2 });
      expect(v2.view).toMatchObject({ format: 2 });

      // Move L1 one level down: published and snapshot reads still see everything.
      const st = (yield* call("GET", `/admin/${S}/status`)).body;
      const moved = yield* call("POST", `/test/${S}/move-tables`, { ids: st.l1Keys, toLevel: 2 });
      expect(moved.status).toBe(200);
      expect((yield* call("GET", `/admin/${S}/status`)).body.runs.map((r: { level: number }) => r.level)).toEqual([2]);
      for (const k of keys.slice(0, 10)) {
        const p = yield* call("GET", `/v1/published/${S}/kv/${k}`);
        expect([k, p.status, p.body.value]).toEqual([k, 200, `v-${k}`]);
        const s = yield* call("GET", `/v1/snapshots/${S}/${snap.id}/kv/${k}`);
        expect([k, s.status, s.body.value]).toEqual([k, 200, `v-${k}`]);
        expect((yield* call("GET", `/v1/kv/${k}`)).body.value).toBe(`v-${k}`);
      }
      // A second activation is a no-op.
      expect((yield* call("POST", `/admin/${S}/activate-runs`)).body.activated).toBe(false);
    }),
  );
});
