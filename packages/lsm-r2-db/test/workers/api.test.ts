import { exports } from "cloudflare:workers";
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";

const SELF = (exports as unknown as { default: Fetcher }).default;
const call = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://slate${path}`, { method, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body), headers: { authorization: "Bearer test-admin", ...headers } });
    return { status: r.status, body: (await r.json()) as any };
  });

describe("API worker + shard owner DO + R2 (emulated)", () => {
  it.live("put/get/delete/batch/scan across independent shards", () =>
    Effect.gen(function* () {
      const h = yield* call("GET", "/health");
      expect(h.body.shards).toBe(4);
      const w1 = yield* call("PUT", "/v1/kv/alpha/one", "1");
      expect(w1.status).toBe(200);
      expect(w1.body).toMatchObject({ seq: expect.any(Number), gen: expect.any(Number), deduplicated: false });
      const shardA = w1.body.shard;
      const g = yield* call("GET", "/v1/kv/alpha/one");
      expect(g.body).toMatchObject({ found: true, value: "1", shard: shardA });
      const b = yield* call("POST", "/v1/batch", { ops: [{ op: "put", key: "alpha/two", value: "2" }, { op: "put", key: "alpha/three", value: "3" }, { op: "delete", key: "alpha/one" }] });
      expect(b.status).toBe(200);
      expect(b.body.seq).toBe(w1.body.seq + 1);
      const s = yield* call("GET", "/v1/scan?prefix=alpha/");
      expect(s.body.items.map((x: any) => x.key)).toEqual(["alpha/three", "alpha/two"]);
      expect((yield* call("GET", "/v1/kv/alpha/one")).status).toBe(404);
      // find a segment on another shard
      let other = "";
      for (let i = 0; i < 50 && !other; i++) {
        const r = yield* call("GET", `/v1/route?key=t${i}/x`);
        if (r.body.shard !== shardA) other = `t${i}`;
      }
      const w2 = yield* call("PUT", `/v1/kv/${other}/x`, "y");
      expect(w2.body.shard).not.toBe(shardA);
      expect(w2.body.seq).toBe(1); // independent per-shard sequence
      const cross = yield* call("POST", "/v1/batch", { ops: [{ op: "put", key: "alpha/z", value: "1" }, { op: "put", key: `${other}/z`, value: "1" }] });
      expect(cross.status).toBe(400);
      expect(cross.body.message).toMatch(/cross-shard/);
    }),
  );

  it.live("idempotency keys: retry returns the original receipt; reuse with other contents fails", () =>
    Effect.gen(function* () {
      const a = yield* call("POST", "/v1/batch", { requestId: "req-1", ops: [{ op: "put", key: "idem/a", value: "1" }] });
      const b = yield* call("POST", "/v1/batch", { requestId: "req-1", ops: [{ op: "put", key: "idem/a", value: "1" }] });
      expect(b.body).toMatchObject({ seq: a.body.seq, deduplicated: true });
      const c = yield* call("POST", "/v1/batch", { requestId: "req-1", ops: [{ op: "put", key: "idem/a", value: "2" }] });
      expect(c.status).toBe(422);
      expect(c.body.error).toBe("IdempotencyKeyReused");
    }),
  );

  it.live("read-your-writes watermark and snapshot reads via the independent reader", () =>
    Effect.gen(function* () {
      const w = yield* call("PUT", "/v1/kv/snap/k", "v1");
      const shard = w.body.shard;
      expect((yield* call("GET", `/v1/kv/snap/k?minSeq=${w.body.seq}`)).body.value).toBe("v1");
      expect((yield* call("GET", `/v1/kv/snap/k?minSeq=${w.body.seq + 1000}`)).status).toBe(409);
      const p = yield* call("GET", `/v1/published/${shard}/kv/snap/k?minSeq=${w.body.seq}`);
      expect(p.body.value).toBe("v1");
      const snap = yield* call("POST", "/v1/snapshots", { shard, ttlMs: 60_000 });
      expect(snap.body.seq).toBe(w.body.seq);
      yield* call("PUT", "/v1/kv/snap/k", "v2");
      yield* call("DELETE", "/v1/kv/snap/gone");
      expect((yield* call("GET", `/v1/snapshots/${shard}/${snap.body.id}/kv/snap/k`)).body.value).toBe("v1");
      expect((yield* call("GET", "/v1/kv/snap/k")).body.value).toBe("v2");
      yield* call("POST", `/admin/${shard}/flush`);
      expect((yield* call("GET", `/v1/snapshots/${shard}/${snap.body.id}/kv/snap/k`)).body.value).toBe("v1");
      const rel = yield* call("DELETE", `/v1/snapshots/${shard}/${snap.body.id}`);
      expect(rel.body.released).toBe(true);
      // Readers cache the manifest for a bounded time (< gcGraceMs); after that the release is visible.
      yield* Effect.sleep(300);
      const gone = yield* call("GET", `/v1/snapshots/${shard}/${snap.body.id}/kv/snap/k`);
      expect(gone.status).toBe(410);
      expect(gone.body.error).toBe("SnapshotExpired");
    }),
  );
});
