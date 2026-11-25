/**
 * ObjectStore over an S3-compatible endpoint (path-style, SigV4, fetch only),
 * used by the Rivet variant against a local RustFS. Requires the server to
 * honor `If-None-Match: *` on PutObject atomically (verified for RustFS 1.0.6
 * by scripts/s3-cas-check.ts).
 */
import { toHex } from "../core/bytes.ts";
import type { ByteRange, ListPage, ObjectInfo, ObjectStore } from "../core/store.ts";

export interface S3Config {
  endpoint: string; // e.g. http://slate-rustfs:9000
  bucket: string;
  accessKeyId: string;
  secretAccessKey: string;
  region?: string;
}

const te = new TextEncoder();
const enc = (s: string) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
const encPath = (k: string) => k.split("/").map(enc).join("/");

async function sha256(b: Uint8Array | string) {
  return toHex(new Uint8Array(await crypto.subtle.digest("SHA-256", (typeof b === "string" ? te.encode(b) : b) as Uint8Array<ArrayBuffer>)));
}
async function hmac(key: Uint8Array | string, msg: string) {
  const k = await crypto.subtle.importKey("raw", (typeof key === "string" ? te.encode(key) : key) as Uint8Array<ArrayBuffer>, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return new Uint8Array(await crypto.subtle.sign("HMAC", k, te.encode(msg)));
}

export class S3Error extends Error {
  constructor(
    readonly status: number,
    body: string,
  ) {
    super(`S3 ${status}: ${body.slice(0, 300)}`);
  }
}

export class S3Store implements ObjectStore {
  private readonly region: string;
  private signingKey: { date: string; key: Uint8Array } | null = null;
  constructor(private readonly c: S3Config) {
    this.region = c.region ?? "us-east-1";
  }

  private async key(date: string) {
    if (this.signingKey?.date !== date) {
      const k = await hmac(await hmac(await hmac(await hmac(`AWS4${this.c.secretAccessKey}`, date), this.region), "s3"), "aws4_request");
      this.signingKey = { date, key: k };
    }
    return this.signingKey.key;
  }

  private async req(method: string, path: string, query: Record<string, string> = {}, body?: Uint8Array, headers: Record<string, string> = {}) {
    const u = new URL(this.c.endpoint);
    const canonPath = `/${this.c.bucket}${path ? `/${encPath(path)}` : ""}`;
    const qs = Object.keys(query)
      .sort()
      .map((k) => `${enc(k)}=${enc(query[k]!)}`)
      .join("&");
    const now = new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
    const date = now.slice(0, 8);
    const payloadHash = await sha256(body ?? new Uint8Array());
    const h: Record<string, string> = { host: u.host, "x-amz-content-sha256": payloadHash, "x-amz-date": now };
    for (const [k, v] of Object.entries(headers)) h[k.toLowerCase()] = v;
    const names = Object.keys(h).sort();
    const canonical = [method, canonPath, qs, ...names.map((n) => `${n}:${h[n]!.trim()}`), "", names.join(";"), payloadHash].join("\n");
    const scope = `${date}/${this.region}/s3/aws4_request`;
    const toSign = ["AWS4-HMAC-SHA256", now, scope, await sha256(canonical)].join("\n");
    const sig = toHex(await hmac(await this.key(date), toSign));
    h.authorization = `AWS4-HMAC-SHA256 Credential=${this.c.accessKeyId}/${scope}, SignedHeaders=${names.join(";")}, Signature=${sig}`;
    delete h.host;
    return fetch(`${u.origin}${canonPath}${qs ? `?${qs}` : ""}`, { method, headers: h, body: body as Uint8Array<ArrayBuffer> | undefined });
  }

  /** Create the bucket if missing (idempotent). */
  async ensureBucket() {
    const r = await this.req("PUT", "");
    const t = await r.text();
    if (!r.ok && r.status !== 409) throw new S3Error(r.status, t);
  }

  async get(key: string, range?: ByteRange) {
    const headers: Record<string, string> = {};
    if (range) headers.range = "suffix" in range ? `bytes=-${range.suffix}` : `bytes=${range.offset}-${range.offset + range.length - 1}`;
    const r = await this.req("GET", key, {}, undefined, headers);
    if (r.status === 404) {
      await r.body?.cancel();
      return null;
    }
    if (!r.ok) throw new S3Error(r.status, await r.text());
    return new Uint8Array(await r.arrayBuffer());
  }
  async head(key: string): Promise<ObjectInfo | null> {
    const r = await this.req("HEAD", key);
    if (r.status === 404) return null;
    if (!r.ok) throw new S3Error(r.status, "");
    return { key, size: Number(r.headers.get("content-length") ?? 0), uploaded: Date.parse(r.headers.get("last-modified") ?? "") || 0 };
  }
  async put(key: string, data: Uint8Array) {
    const r = await this.req("PUT", key, {}, data);
    const t = await r.text();
    if (!r.ok) throw new S3Error(r.status, t);
  }
  async putIfAbsent(key: string, data: Uint8Array) {
    const r = await this.req("PUT", key, {}, data, { "if-none-match": "*" });
    const t = await r.text();
    if (r.status === 412) return false;
    if (!r.ok) throw new S3Error(r.status, t);
    return true;
  }
  async list(prefix: string, opts: { startAfter?: string; cursor?: string; limit?: number } = {}): Promise<ListPage> {
    const q: Record<string, string> = { "list-type": "2", prefix, "max-keys": String(opts.limit ?? 1000) };
    if (opts.cursor) q["continuation-token"] = opts.cursor;
    else if (opts.startAfter) q["start-after"] = opts.startAfter;
    const r = await this.req("GET", "", q);
    const xml = await r.text();
    if (!r.ok) throw new S3Error(r.status, xml);
    const objects: ObjectInfo[] = [];
    for (const m of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
      const get = (t: string) => m[1]!.match(new RegExp(`<${t}>([\\s\\S]*?)</${t}>`))?.[1] ?? "";
      objects.push({ key: unxml(get("Key")), size: Number(get("Size")), uploaded: Date.parse(get("LastModified")) || 0 });
    }
    const truncated = /<IsTruncated>true<\/IsTruncated>/.test(xml);
    const token = xml.match(/<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/)?.[1];
    return { objects, cursor: truncated && token ? unxml(token) : undefined };
  }
  async delete(keys: string[]) {
    for (let i = 0; i < keys.length; i += 1000) {
      const body = te.encode(`<Delete><Quiet>true</Quiet>${keys.slice(i, i + 1000).map((k) => `<Object><Key>${xml(k)}</Key></Object>`).join("")}</Delete>`);
      const md5 = await md5Base64(body);
      const r = await this.req("POST", "", { delete: "" }, body, { "content-md5": md5, "content-type": "application/xml" });
      const t = await r.text();
      if (!r.ok) throw new S3Error(r.status, t);
    }
  }
}

const xml = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const unxml = (s: string) => s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&");

/** Content-MD5 for DeleteObjects (WebCrypto has no MD5; small pure implementation). */
async function md5Base64(data: Uint8Array): Promise<string> {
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
