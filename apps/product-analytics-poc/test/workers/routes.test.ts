/**
 * Worker routes added for the Worker/container split: identity (link + resolve
 * in the Worker over shard RPCs), fresh query / compaction refuse cleanly when
 * lake-compute is not configured, and the dev-only S3 gateway that a local
 * lake-compute container uses to reach this Worker's R2.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { call, E, SELF, until } from "./helpers.ts";

const BUCKET = "slate-analytics-data";
const sig = (key: string) => ({ authorization: `AWS4-HMAC-SHA256 Credential=${key}/20261125/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00` });
const s3 = (method: string, path: string, key = "test-gateway-key", headers: Record<string, string> = {}, body?: Uint8Array) => Effect.promise(() => SELF.fetch(`http://slate/__lake-s3/${path}`, { method, headers: { ...sig(key), ...headers }, body }));

describe("identity in the Worker (option B, materialized per shard)", () => {
  const person = (team: number, d: string) => call("GET", `/analytics/v1/person?team=${team}&distinct_id=${encodeURIComponent(d)}`, undefined, "test-reader").pipe(Effect.map((r) => r.body));
  // Applied automatically by the materializer's alarm; wait until it has caught up with the shard (else drain it).
  const settle = (team: number) =>
    until(call("GET", `/analytics/v1/identity?team=${team}`, undefined, "test-reader"), (r) => r.body.watermark >= r.body.lastSeq - 0 && r.body.materializer.lastError === null, 20_000).pipe(
      Effect.catchDefect(() => call("POST", `/analytics/v1/identity-drain?team=${team}`)),
      Effect.asVoid,
    );
  it.live("identify / alias: stable ids (the anonymous id names the person; later ids join it), team-scoped", () =>
    Effect.gen(function* () {
      expect((yield* call("POST", "/analytics/v1/identify", { team: 42, anon: "anon-1", user: "ana@x" }, "test-writer")).status).toBe(200);
      expect((yield* call("POST", "/analytics/v1/alias", { team: 42, a: "anon-2", b: "ana@x" }, "test-writer")).status).toBe(200);
      expect((yield* call("POST", "/analytics/v1/alias", { team: 42, a: "aaa-small", b: "anon-2" }, "test-writer")).status).toBe(200);
      // the same fact again is a no-op (facts are write-once)
      expect((yield* call("POST", "/analytics/v1/identify", { team: 42, anon: "anon-1", user: "ana@x" }, "test-writer")).body.written).toBe(0);
      yield* settle(42);
      for (const d of ["anon-1", "anon-2", "ana@x", "aaa-small"]) expect((yield* person(42, d)).person).toBe("person:anon-1");
      expect((yield* person(42, "solo")).person).toBe("person:solo");
      expect((yield* person(43, "ana@x")).person).toBe("person:ana@x");
    }),
  );
  it.live("guards: junk ids 400; two identified persons 409 unless forced; unmerge splits", () =>
    Effect.gen(function* () {
      expect((yield* call("POST", "/analytics/v1/identify", { team: 44, anon: "null", user: "u" }, "test-writer")).status).toBe(400);
      expect((yield* call("POST", "/analytics/v1/identify", { team: 44, anon: "d1", user: "u1" }, "test-writer")).status).toBe(200);
      expect((yield* call("POST", "/analytics/v1/identify", { team: 44, anon: "d2", user: "u2" }, "test-writer")).status).toBe(200);
      yield* settle(44);
      const m = yield* call("POST", "/analytics/v1/merge", { team: 44, a: "d1", b: "d2" }, "test-writer");
      expect(m.status).toBe(409);
      expect((yield* call("POST", "/analytics/v1/merge", { team: 44, a: "d1", b: "d2", force: true }, "test-writer")).status).toBe(200);
      yield* settle(44);
      expect((yield* person(44, "u2")).person).toBe("person:d1"); // d1's group is older
      expect((yield* call("POST", "/analytics/v1/unmerge", { team: 44, a: "d1", b: "d2" }, "test-writer")).status).toBe(403);
      expect((yield* call("POST", "/analytics/v1/unmerge", { team: 44, a: "d1", b: "d2" }, "test-admin")).status).toBe(200);
      yield* settle(44);
      expect((yield* person(44, "u2")).person).toBe("person:d2");
      expect((yield* person(44, "u1")).person).toBe("person:d1");
      const st = (yield* call("GET", "/analytics/v1/identity?team=44", undefined, "test-reader")).body;
      expect(st.materializer.applied).toBeGreaterThanOrEqual(3);
      expect(st.parked).toEqual([]);
      void E;
    }),
  );
});

describe("lake-compute routes without a compute backend", () => {
  it.live("query and compact answer 503, and still require their roles", () =>
    Effect.gen(function* () {
      expect((yield* call("POST", "/analytics/v1/query", { team: 1, sql: "SELECT 1" }, "test-reader")).status).toBe(503);
      expect((yield* call("POST", "/analytics/v1/compact", {}, "test-reader")).status).toBe(403);
      expect((yield* call("POST", "/analytics/v1/compact", {}, "test-admin")).status).toBe(503);
      expect((yield* call("POST", "/analytics/v1/query", { team: 1, sql: "SELECT 1" }, null)).status).toBe(401);
    }),
  );
});

describe("dev S3 gateway (/__lake-s3) over R2", () => {
  it.live("serves HEAD, ranged GET, PUT, ListObjectsV2; refuses other keys and unmapped buckets", () =>
    Effect.gen(function* () {
      const data = new TextEncoder().encode("0123456789abcdef");
      expect((yield* s3("PUT", `${BUCKET}/g/day=2026-01-01/a.parquet`, undefined, {}, data)).status).toBe(200);
      expect(yield* Effect.promise(async () => (await E.SLATE_BUCKET.get("g/day=2026-01-01/a.parquet"))!.text())).toBe("0123456789abcdef");
      const h = yield* s3("HEAD", `${BUCKET}/g/day%3D2026-01-01/a.parquet`);
      expect(h.status).toBe(200);
      expect(h.headers.get("content-length")).toBe("16");
      const r = yield* s3("GET", `${BUCKET}/g/day%3D2026-01-01/a.parquet`, undefined, { range: "bytes=4-7" });
      expect(r.status).toBe(206);
      expect(r.headers.get("content-range")).toBe("bytes 4-7/16");
      expect(yield* Effect.promise(() => r.text())).toBe("4567");
      const sfx = yield* s3("GET", `${BUCKET}/g/day=2026-01-01/a.parquet`, undefined, { range: "bytes=-3" });
      expect(yield* Effect.promise(() => sfx.text())).toBe("def");
      expect(sfx.headers.get("content-range")).toBe("bytes 13-15/16");
      const listing = yield* s3("GET", `${BUCKET}?list-type=2&prefix=g%2F`);
      const l = yield* Effect.promise(() => listing.text());
      expect(l).toContain("<Key>g/day=2026-01-01/a.parquet</Key>");
      expect(l).toContain("<Size>16</Size>");
      expect((yield* s3("HEAD", `${BUCKET}/g/missing`)).status).toBe(404);
      expect((yield* s3("GET", `${BUCKET}/g/day=2026-01-01/a.parquet`, "wrong-key")).status).toBe(403);
      expect((yield* Effect.promise(() => SELF.fetch(`http://slate/__lake-s3/${BUCKET}/g/day=2026-01-01/a.parquet`))).status).toBe(403);
      expect((yield* s3("GET", `other-bucket/x`)).status).toBe(403);
    }),
  );
});
