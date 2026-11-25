/**
 * Worker routes added for the Worker/container split: identity (link + resolve
 * in the Worker over shard RPCs), fresh query / compaction refuse cleanly when
 * lake-compute is not configured, and the dev-only S3 gateway that a local
 * lake-compute container uses to reach this Worker's R2.
 */
import { describe, expect, it } from "vitest";
import { call, E, SELF } from "./helpers.ts";

const BUCKET = "slate-analytics-data";
const sig = (key: string) => ({ authorization: `AWS4-HMAC-SHA256 Credential=${key}/20261125/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00` });
const s3 = (method: string, path: string, key = "test-gateway-key", headers: Record<string, string> = {}, body?: Uint8Array) => SELF.fetch(`http://slate/__lake-s3/${path}`, { method, headers: { ...sig(key), ...headers }, body });

describe("identity in the Worker", () => {
  it("links are transitive, idempotent and resolve to the smallest distinct_id", async () => {
    for (const [a, b] of [["zed", "mia"], ["mia", "ana"], ["zed", "ana"], ["bob", "cy"]]) expect((await call("POST", "/analytics/v1/identify", { team: 42, a, b }, "test-writer")).status).toBe(200);
    const person = async (d: string) => (await call("GET", `/analytics/v1/person?team=42&distinct_id=${d}`, undefined, "test-reader")).body.person;
    expect(await person("zed")).toBe("person:ana");
    expect(await person("mia")).toBe("person:ana");
    expect(await person("cy")).toBe("person:bob");
    expect(await person("solo")).toBe("person:solo");
    expect((await call("GET", "/analytics/v1/person?team=43&distinct_id=zed", undefined, "test-reader")).body.person).toBe("person:zed");
    expect((await call("POST", "/analytics/v1/identify", { team: 42, a: "x", b: "y" }, "test-reader")).status).toBe(403);
  });
});

describe("lake-compute routes without a compute backend", () => {
  it("query and compact answer 503, and still require their roles", async () => {
    expect((await call("POST", "/analytics/v1/query", { team: 1, sql: "SELECT 1" }, "test-reader")).status).toBe(503);
    expect((await call("POST", "/analytics/v1/compact", {}, "test-reader")).status).toBe(403);
    expect((await call("POST", "/analytics/v1/compact", {}, "test-admin")).status).toBe(503);
    expect((await call("POST", "/analytics/v1/query", { team: 1, sql: "SELECT 1" }, null)).status).toBe(401);
  });
});

describe("dev S3 gateway (/__lake-s3) over R2", () => {
  it("serves HEAD, ranged GET, PUT, ListObjectsV2; refuses other keys and unmapped buckets", async () => {
    const data = new TextEncoder().encode("0123456789abcdef");
    expect((await s3("PUT", `${BUCKET}/g/day=2026-01-01/a.parquet`, undefined, {}, data)).status).toBe(200);
    expect(await (await E.SLATE_BUCKET.get("g/day=2026-01-01/a.parquet"))!.text()).toBe("0123456789abcdef");
    const h = await s3("HEAD", `${BUCKET}/g/day%3D2026-01-01/a.parquet`);
    expect(h.status).toBe(200);
    expect(h.headers.get("content-length")).toBe("16");
    const r = await s3("GET", `${BUCKET}/g/day%3D2026-01-01/a.parquet`, undefined, { range: "bytes=4-7" });
    expect(r.status).toBe(206);
    expect(r.headers.get("content-range")).toBe("bytes 4-7/16");
    expect(await r.text()).toBe("4567");
    const sfx = await s3("GET", `${BUCKET}/g/day=2026-01-01/a.parquet`, undefined, { range: "bytes=-3" });
    expect(await sfx.text()).toBe("def");
    expect(sfx.headers.get("content-range")).toBe("bytes 13-15/16");
    const l = await (await s3("GET", `${BUCKET}?list-type=2&prefix=g%2F`)).text();
    expect(l).toContain("<Key>g/day=2026-01-01/a.parquet</Key>");
    expect(l).toContain("<Size>16</Size>");
    expect((await s3("HEAD", `${BUCKET}/g/missing`)).status).toBe(404);
    expect((await s3("GET", `${BUCKET}/g/day=2026-01-01/a.parquet`, "wrong-key")).status).toBe(403);
    expect((await SELF.fetch(`http://slate/__lake-s3/${BUCKET}/g/day=2026-01-01/a.parquet`)).status).toBe(403);
    expect((await s3("GET", `other-bucket/x`)).status).toBe(403);
  });
});
