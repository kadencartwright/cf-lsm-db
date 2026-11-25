/**
 * ObjectStore over an S3-compatible endpoint (path-style, SigV4) on Effect's
 * HttpClient, used by the Rivet host and the local RustFS stacks. Requires the
 * server to honor `If-None-Match: *` on PutObject atomically (verified for RustFS
 * 1.0.6 by scripts/s3-cas-check.ts). Provide any HttpClient layer (e.g.
 * FetchHttpClient.layer).
 */
import { Effect, Schema } from "effect";
import { HttpBody, HttpClient, HttpClientRequest, type HttpClientResponse } from "effect/http";
import { toHex } from "../core/bytes.ts";
import { StoreError } from "../core/errors.ts";
import type { ByteRange, ListOptions, ListPage, ObjectInfo, ObjectStoreShape } from "../core/store.ts";

export interface S3Config {
  endpoint: string; // e.g. http://slate-rustfs:9000
  bucket: string;
  accessKeyId: string;
  secretAccessKey: string;
  region?: string;
}

/** An S3 request answered with an unexpected status. */
export class S3Error extends Schema.TaggedError<S3Error>()("S3Error", { status: Schema.Number, body: Schema.String }) {}

const te = new TextEncoder();
const enc = (s: string) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
const encPath = (k: string) => k.split("/").map(enc).join("/");
const digest = (b: Uint8Array | string) => Effect.promise(() => crypto.subtle.digest("SHA-256", (typeof b === "string" ? te.encode(b) : b) as Uint8Array<ArrayBuffer>)).pipe(Effect.map((d) => toHex(new Uint8Array(d))));
const hmac = (key: Uint8Array | string, msg: string) =>
  Effect.promise(async () => {
    const k = await crypto.subtle.importKey("raw", (typeof key === "string" ? te.encode(key) : key) as Uint8Array<ArrayBuffer>, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    return new Uint8Array(await crypto.subtle.sign("HMAC", k, te.encode(msg)));
  });

export interface S3Store extends ObjectStoreShape {
  /** Create the bucket if missing (idempotent). */
  ensureBucket(): Effect.Effect<void, StoreError>;
}

/** An S3 object store using the HttpClient in context. */
export const s3Store = (c: S3Config): Effect.Effect<S3Store, never, HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const region = c.region ?? "us-east-1";
    let signingKey: { date: string; key: Uint8Array } | null = null;
    const keyFor = (date: string) =>
      Effect.gen(function* () {
        if (signingKey?.date !== date) signingKey = { date, key: yield* hmac(yield* hmac(yield* hmac(yield* hmac(`AWS4${c.secretAccessKey}`, date), region), "s3"), "aws4_request") };
        return signingKey.key;
      });
    const req = (op: string, method: "GET" | "PUT" | "POST" | "HEAD" | "DELETE", path: string, query: Record<string, string> = {}, body?: Uint8Array, headers: Record<string, string> = {}) =>
      Effect.gen(function* () {
        const u = new URL(c.endpoint);
        const canonPath = `/${c.bucket}${path ? `/${encPath(path)}` : ""}`;
        const qs = Object.keys(query).sort().map((k) => `${enc(k)}=${enc(query[k]!)}`).join("&");
        const now = new Date((yield* Effect.clockWith((cl) => cl.currentTimeMillis))).toISOString().replace(/[:-]|\.\d{3}/g, "");
        const date = now.slice(0, 8);
        const payloadHash = yield* digest(body ?? new Uint8Array());
        const h: Record<string, string> = { host: u.host, "x-amz-content-sha256": payloadHash, "x-amz-date": now };
        for (const [k, v] of Object.entries(headers)) h[k.toLowerCase()] = v;
        const names = Object.keys(h).sort();
        const canonical = [method, canonPath, qs, ...names.map((n) => `${n}:${h[n]!.trim()}`), "", names.join(";"), payloadHash].join("\n");
        const scope = `${date}/${region}/s3/aws4_request`;
        const toSign = ["AWS4-HMAC-SHA256", now, scope, yield* digest(canonical)].join("\n");
        const sig = toHex(yield* hmac(yield* keyFor(date), toSign));
        h.authorization = `AWS4-HMAC-SHA256 Credential=${c.accessKeyId}/${scope}, SignedHeaders=${names.join(";")}, Signature=${sig}`;
        delete h.host;
        const request = HttpClientRequest.make(method)(`${u.origin}${canonPath}${qs ? `?${qs}` : ""}`, { headers: h, ...(body ? { body: HttpBody.uint8Array(body, h["content-type"] ?? "application/octet-stream") } : {}) });
        return yield* client.execute(request);
      }).pipe(Effect.mapError((e) => new StoreError({ op, key: path, message: String((e as { message?: string })?.message ?? e) })));
    const text = (op: string, key: string, r: HttpClientResponse.HttpClientResponse) => r.text.pipe(Effect.mapError((e) => new StoreError({ op, key, message: String(e) })));
    const fail = (op: string, key: string, r: HttpClientResponse.HttpClientResponse) => text(op, key, r).pipe(Effect.flatMap((t) => Effect.fail(new StoreError({ op, key, message: `HTTP ${r.status}: ${t.slice(0, 300)}` }))));
    const store: S3Store = {
      ensureBucket: () =>
        req("ensureBucket", "PUT", "").pipe(Effect.flatMap((r) => (r.status < 300 || r.status === 409 ? text("ensureBucket", "", r).pipe(Effect.asVoid) : fail("ensureBucket", "", r)))),
      get: (key: string, range?: ByteRange) =>
        Effect.gen(function* () {
          const headers: Record<string, string> = {};
          if (range) headers.range = "suffix" in range ? `bytes=-${range.suffix}` : `bytes=${range.offset}-${range.offset + range.length - 1}`;
          const r = yield* req("get", "GET", key, {}, undefined, headers);
          if (r.status === 404) {
            yield* text("get", key, r).pipe(Effect.ignore);
            return null;
          }
          if (r.status >= 300) return yield* fail("get", key, r);
          return new Uint8Array(yield* r.arrayBuffer.pipe(Effect.mapError((e) => new StoreError({ op: "get", key, message: String(e) }))));
        }),
      head: (key: string) =>
        Effect.gen(function* () {
          const r = yield* req("head", "HEAD", key);
          if (r.status === 404) return null;
          if (r.status >= 300) return yield* Effect.fail(new StoreError({ op: "head", key, message: `HTTP ${r.status}` }));
          return { key, size: Number(r.headers["content-length"] ?? 0), uploaded: Date.parse(r.headers["last-modified"] ?? "") || 0 } satisfies ObjectInfo;
        }),
      put: (key: string, data: Uint8Array) => req("put", "PUT", key, {}, data).pipe(Effect.flatMap((r) => (r.status < 300 ? text("put", key, r).pipe(Effect.asVoid) : fail("put", key, r)))),
      putIfAbsent: (key: string, data: Uint8Array) =>
        req("putIfAbsent", "PUT", key, {}, data, { "if-none-match": "*" }).pipe(
          Effect.flatMap((r) => (r.status === 412 ? text("putIfAbsent", key, r).pipe(Effect.as(false)) : r.status < 300 ? text("putIfAbsent", key, r).pipe(Effect.as(true)) : fail("putIfAbsent", key, r))),
        ),
      list: (prefix: string, opts: ListOptions = {}) =>
        Effect.gen(function* () {
          const q: Record<string, string> = { "list-type": "2", prefix, "max-keys": String(opts.limit ?? 1000) };
          if (opts.cursor) q["continuation-token"] = opts.cursor;
          else if (opts.startAfter) q["start-after"] = opts.startAfter;
          const r = yield* req("list", "GET", "", q);
          const xml = yield* text("list", prefix, r);
          if (r.status >= 300) return yield* Effect.fail(new StoreError({ op: "list", key: prefix, message: `HTTP ${r.status}: ${xml.slice(0, 300)}` }));
          const objects: ObjectInfo[] = [];
          for (const m of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
            const get = (t: string) => m[1]!.match(new RegExp(`<${t}>([\\s\\S]*?)</${t}>`))?.[1] ?? "";
            objects.push({ key: unxml(get("Key")), size: Number(get("Size")), uploaded: Date.parse(get("LastModified")) || 0 });
          }
          const truncated = /<IsTruncated>true<\/IsTruncated>/.test(xml);
          const token = xml.match(/<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/)?.[1];
          return { objects, cursor: truncated && token ? unxml(token) : undefined } satisfies ListPage;
        }),
      delete: (keys: string[]) =>
        Effect.forEach(
          Array.from({ length: Math.ceil(keys.length / 1000) }, (_, i) => keys.slice(i * 1000, i * 1000 + 1000)),
          (chunk) => {
            const body = te.encode(`<Delete><Quiet>true</Quiet>${chunk.map((k) => `<Object><Key>${xml(k)}</Key></Object>`).join("")}</Delete>`);
            return req("delete", "POST", "", { delete: "" }, body, { "content-md5": md5Base64(body), "content-type": "application/xml" }).pipe(
              Effect.flatMap((r) => (r.status < 300 ? text("delete", chunk[0] ?? "", r).pipe(Effect.asVoid) : fail("delete", chunk[0] ?? "", r))),
            );
          },
          { discard: true },
        ),
    };
    return store;
  });

const xml = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const unxml = (s: string) => s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&");

/** Content-MD5 for DeleteObjects (WebCrypto has no MD5; small pure implementation). */
function md5Base64(data: Uint8Array): string {
  const s = [7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21];
  const K = Array.from({ length: 64 }, (_, i) => Math.floor(Math.abs(Math.sin(i + 1)) * 2 ** 32) >>> 0);
  const len = data.length;
  const padded = new Uint8Array(((len + 8) >> 6) * 64 + 64);
  padded.set(data);
  padded[len] = 0x80;
  const dv = new DataView(padded.buffer);
  dv.setUint32(padded.length - 8, (len * 8) >>> 0, true);
  dv.setUint32(padded.length - 4, Math.floor((len * 8) / 2 ** 32), true);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  for (let o = 0; o < padded.length; o += 64) {
    let A = a0, B = b0, C = c0, D = d0;
    for (let i = 0; i < 64; i++) {
      let F: number, g: number;
      if (i < 16) (F = (B & C) | (~B & D)), (g = i);
      else if (i < 32) (F = (D & B) | (~D & C)), (g = (5 * i + 1) % 16);
      else if (i < 48) (F = B ^ C ^ D), (g = (3 * i + 5) % 16);
      else (F = C ^ (B | ~D)), (g = (7 * i) % 16);
      F = (F + A + K[i]! + dv.getUint32(o + g * 4, true)) >>> 0;
      A = D;
      D = C;
      C = B;
      B = (B + ((F << s[i]!) | (F >>> (32 - s[i]!)))) >>> 0;
    }
    a0 = (a0 + A) >>> 0;
    b0 = (b0 + B) >>> 0;
    c0 = (c0 + C) >>> 0;
    d0 = (d0 + D) >>> 0;
  }
  const out = new Uint8Array(16);
  const ov = new DataView(out.buffer);
  [a0, b0, c0, d0].forEach((v, i) => ov.setUint32(i * 4, v, true));
  return btoa(String.fromCharCode(...out));
}
