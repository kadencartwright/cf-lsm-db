/**
 * Client for slate-lake-compute (packages/lake-iceberg/compute, Rust): the
 * data-heavy Iceberg work that cannot run in a Worker — sorting/rewriting
 * Parquet and SQL over Parquet + in-memory rows.
 *
 * Transport: gRPC-web (binary, HTTP/1.1) over the `HttpClient` in context, so
 * the same client runs in Node and in a Durable Object (provide
 * `FetchHttpClient.layer` with `FetchHttpClient.Fetch` set to
 * `ctx.container.getTcpPort(50051).fetch`). Native gRPC (HTTP/2) clients — and
 * Workers forwarding inbound TCP to the container — use the same service; see
 * proto/lake_compute.proto. Protobuf is hand-encoded (no dependency).
 */

import { Effect } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";
import { ComputeError } from "./errors.ts";

export { ComputeError };

export interface ColumnMetrics { fieldId: number; size: number; values: number; nulls: number; lower: Uint8Array | null; upper: Uint8Array | null }
export interface ComputeDataFile { path: string; bytes: number; records: number; columns: ColumnMetrics[]; splitOffsets: number[] }
export interface IoStats { getRequests: number; getBytes: number; putRequests: number; putBytes: number; listRequests: number; headRequests: number }
export interface RewriteRequest {
  inputPaths: string[];
  outputDir: string;
  /** Iceberg schema JSON (struct with fields). */
  schema: unknown;
  sortBy?: string[];
  rowGroupRows?: number;
  maxRowsPerFile?: number;
  zstdLevel?: number;
  /** Sizes of inputPaths (Iceberg manifests record them): the service skips one HEAD per file. */
  inputSizes?: number[];
}
export interface RewriteResponse { files: ComputeDataFile[]; rowsIn: number; rowsOut: number; io: IoStats; ms: number }
export interface QuerySource {
  name: string;
  schema: unknown;
  parquetPaths?: string[];
  /** Sizes of parquetPaths (from Iceberg manifests): the service skips one HEAD per file. */
  parquetSizes?: number[];
  /** Rows as JSON objects in Iceberg units (timestamptz = microseconds since epoch). */
  rows?: Record<string, unknown>[];
}
export interface QueryStats { rows: number; io: IoStats; ms: number; rowGroupsPruned: number; rowGroupsMatched: number }
export interface QueryResponse { columns: string[]; rows: Record<string, unknown>[]; stats: QueryStats }

/** What callers need from lake-compute (a LakeComputeClient, or a LakeComputeContainer stub). */
export interface LakeCompute {
  rewrite(req: RewriteRequest): Effect.Effect<RewriteResponse, ComputeError>;
  query(sql: string, sources: QuerySource[], setup?: string[]): Effect.Effect<QueryResponse, ComputeError>;
}

const SERVICE = "slate.lake.compute.v1.LakeCompute";

export class LakeComputeClient implements LakeCompute {
  private constructor(
    private readonly baseUrl: string,
    private readonly token: string | undefined,
    private readonly http: HttpClient.HttpClient,
  ) {}

  static make(baseUrl: string, o: { token?: string | undefined } = {}): Effect.Effect<LakeComputeClient, never, HttpClient.HttpClient> {
    return Effect.gen(function* () {
      return new LakeComputeClient(baseUrl, o.token, yield* HttpClient.HttpClient);
    });
  }

  health(): Effect.Effect<{ version: string; engine: string }, ComputeError> {
    return Effect.gen({ self: this }, function* () {
      const [m] = yield* this.call("Health", new Uint8Array());
      const f = decode(m ?? new Uint8Array());
      return { version: str(f, 1), engine: str(f, 2) };
    });
  }

  rewrite(r: RewriteRequest): Effect.Effect<RewriteResponse, ComputeError> {
    return Effect.gen({ self: this }, function* () {
      const w = new Writer();
      for (const p of r.inputPaths) w.string(1, p);
      w.string(2, r.outputDir).string(3, JSON.stringify(r.schema));
      for (const s of r.sortBy ?? []) w.string(4, s);
      w.uint(5, r.rowGroupRows ?? 0).uint(6, r.maxRowsPerFile ?? 0).uint(7, r.zstdLevel ?? 0);
      if (r.inputSizes?.length) w.packed(8, r.inputSizes);
      const [m] = yield* this.call("Rewrite", w.finish());
      const f = decode(m!);
      return {
        files: msgs(f, 1).map((d) => ({
          path: str(d, 1), bytes: num(d, 2), records: num(d, 3),
          columns: msgs(d, 4).map((c) => ({ fieldId: num(c, 1), size: num(c, 2), values: num(c, 3), nulls: num(c, 4), lower: (d0(c, 5) as Uint8Array | undefined) ?? null, upper: (d0(c, 6) as Uint8Array | undefined) ?? null })),
          splitOffsets: packedOrRepeated(d, 5),
        })),
        rowsIn: num(f, 2), rowsOut: num(f, 3), io: io(msgs(f, 4)[0]), ms: dbl(f, 5),
      };
    });
  }

  /** `setup` statements run first in the same session (e.g. CREATE TEMP TABLE … AS SELECT to scan once). */
  query(sql: string, sources: QuerySource[], setup: string[] = []): Effect.Effect<QueryResponse, ComputeError> {
    return Effect.gen({ self: this }, function* () {
      const w = new Writer().string(1, sql);
      for (const st of setup) w.string(3, st);
      for (const s of sources) {
        const sw = new Writer().string(1, s.name).string(2, JSON.stringify(s.schema));
        for (const p of s.parquetPaths ?? []) sw.string(3, p);
        if (s.parquetSizes?.length) sw.packed(5, s.parquetSizes);
        if (s.rows?.length) sw.bytes(4, new TextEncoder().encode(s.rows.map((r) => JSON.stringify(r)).join("\n")));
        w.message(2, sw.finish());
      }
      const chunks = yield* this.call("Query", w.finish());
      const out: QueryResponse = { columns: [], rows: [], stats: { rows: 0, io: io(undefined), ms: 0, rowGroupsPruned: 0, rowGroupsMatched: 0 } };
      const td = new TextDecoder();
      for (const c of chunks) {
        const f = decode(c);
        const cols = (f.get(1) ?? []).map((b) => td.decode(b as Uint8Array));
        if (cols.length) out.columns = cols;
        const nd = d0(f, 2) as Uint8Array | undefined;
        if (nd?.length) for (const line of td.decode(nd).split("\n")) if (line) out.rows.push(JSON.parse(line));
        const st = msgs(f, 3)[0];
        if (st) out.stats = { rows: num(st, 1), io: io(msgs(st, 2)[0]), ms: dbl(st, 3), rowGroupsPruned: num(st, 4), rowGroupsMatched: num(st, 5) };
      }
      return out;
    });
  }

  /** One gRPC-web call; returns the response messages (unary: one; server-streaming: many). */
  private call(method: string, msg: Uint8Array): Effect.Effect<Uint8Array[], ComputeError> {
    return Effect.gen({ self: this }, function* () {
      const body = new Uint8Array(5 + msg.length);
      new DataView(body.buffer).setUint32(1, msg.length);
      body.set(msg, 5);
      const headers: Record<string, string> = { "x-grpc-web": "1", accept: "application/grpc-web+proto" };
      if (this.token) headers.authorization = `Bearer ${this.token}`;
      const req = HttpClientRequest.post(`${this.baseUrl.replace(/\/$/, "")}/${SERVICE}/${method}`, { headers, body: HttpBody.uint8Array(body, "application/grpc-web+proto") });
      const transport = (e: { message: string; cause?: unknown }) => new ComputeError({ grpcStatus: -1, message: e.cause ? `${e.message}: ${String((e.cause as { message?: string })?.message ?? e.cause)}` : e.message });
      const res = yield* this.http.execute(req).pipe(Effect.mapError(transport));
      const hs = res.headers["grpc-status"] ?? null;
      if (hs !== null && hs !== "0") return yield* new ComputeError({ grpcStatus: Number(hs), message: decodeURIComponent(res.headers["grpc-message"] ?? "") });
      if (res.status < 200 || res.status >= 300) return yield* new ComputeError({ grpcStatus: -1, message: `HTTP ${res.status}` });
      const buf = new Uint8Array(yield* res.arrayBuffer.pipe(Effect.mapError(transport)));
      const out: Uint8Array[] = [];
      let status = hs === null ? null : 0;
      let message = "";
      for (let o = 0; o + 5 <= buf.length; ) {
        const flag = buf[o]!;
        const len = new DataView(buf.buffer, buf.byteOffset + o + 1, 4).getUint32(0);
        const payload = buf.subarray(o + 5, o + 5 + len);
        o += 5 + len;
        if (flag & 0x80) {
          for (const line of new TextDecoder().decode(payload).split("\r\n")) {
            const i = line.indexOf(":");
            if (i < 0) continue;
            const k = line.slice(0, i).trim().toLowerCase();
            const v = line.slice(i + 1).trim();
            if (k === "grpc-status") status = Number(v);
            if (k === "grpc-message") message = decodeURIComponent(v);
          }
        } else out.push(payload);
      }
      if (status === null) return yield* new ComputeError({ grpcStatus: -1, message: "response without grpc-status trailer" });
      if (status !== 0) return yield* new ComputeError({ grpcStatus: status, message });
      return out;
    });
  }
}

// ---------------- minimal protobuf codec ----------------
class Writer {
  private parts: number[] = [];
  private chunks: Uint8Array[] = [];
  varint(n: number) {
    let v = BigInt.asUintN(64, BigInt(Math.trunc(n)));
    while (v >= 0x80n) {
      this.parts.push(Number(v & 0x7fn) | 0x80);
      v >>= 7n;
    }
    this.parts.push(Number(v));
  }
  private flush() {
    if (this.parts.length) this.chunks.push(Uint8Array.from(this.parts));
    this.parts = [];
  }
  uint(field: number, n: number) {
    if (n) {
      this.varint((field << 3) | 0);
      this.varint(n);
    }
    return this;
  }
  /** Packed repeated varints (zeros included). */
  packed(field: number, ns: number[]) {
    const inner = new Writer();
    for (const n of ns) inner.varint(n);
    return this.bytes(field, inner.finish());
  }
  bytes(field: number, b: Uint8Array) {
    this.varint((field << 3) | 2);
    this.varint(b.length);
    this.flush();
    this.chunks.push(b);
    return this;
  }
  string(field: number, s: string) {
    return this.bytes(field, new TextEncoder().encode(s));
  }
  message(field: number, b: Uint8Array) {
    return this.bytes(field, b);
  }
  finish(): Uint8Array {
    this.flush();
    const n = this.chunks.reduce((a, c) => a + c.length, 0);
    const out = new Uint8Array(n);
    let o = 0;
    for (const c of this.chunks) {
      out.set(c, o);
      o += c.length;
    }
    return out;
  }
}

type Fields = Map<number, (number | Uint8Array)[]>;
function decode(b: Uint8Array): Fields {
  const f: Fields = new Map();
  let o = 0;
  const varint = () => {
    let r = 0n;
    let s = 0n;
    for (;;) {
      const x = b[o++]!;
      r |= BigInt(x & 0x7f) << s;
      if (!(x & 0x80)) return r;
      s += 7n;
    }
  };
  while (o < b.length) {
    const tag = Number(varint());
    const field = tag >>> 3;
    const wt = tag & 7;
    let v: number | Uint8Array;
    if (wt === 0) v = Number(BigInt.asIntN(64, varint()));
    else if (wt === 1) {
      v = new DataView(b.buffer, b.byteOffset + o, 8).getFloat64(0, true);
      o += 8;
    } else if (wt === 2) {
      const len = Number(varint());
      v = b.subarray(o, o + len);
      o += len;
    } else if (wt === 5) {
      v = new DataView(b.buffer, b.byteOffset + o, 4).getUint32(0, true);
      o += 4;
    } else throw new Error(`unsupported wire type ${wt}`);
    const l = f.get(field);
    if (l) l.push(v);
    else f.set(field, [v]);
  }
  return f;
}
const d0 = (f: Fields, k: number) => f.get(k)?.[0];
const num = (f: Fields, k: number) => (d0(f, k) as number | undefined) ?? 0;
const dbl = num;
const str = (f: Fields, k: number) => {
  const v = d0(f, k);
  return v instanceof Uint8Array ? new TextDecoder().decode(v) : "";
};
const msgs = (f: Fields, k: number) => (f.get(k) ?? []).map((b) => decode(b as Uint8Array));
function packedOrRepeated(f: Fields, k: number): number[] {
  const out: number[] = [];
  for (const v of f.get(k) ?? []) {
    if (typeof v === "number") out.push(v);
    else {
      // packed varints
      let o = 0;
      while (o < v.length) {
        let r = 0n;
        let s = 0n;
        for (;;) {
          const x = v[o++]!;
          r |= BigInt(x & 0x7f) << s;
          if (!(x & 0x80)) break;
          s += 7n;
        }
        out.push(Number(BigInt.asIntN(64, r)));
      }
    }
  }
  return out;
}
function io(f: Fields | undefined): IoStats {
  if (!f) return { getRequests: 0, getBytes: 0, putRequests: 0, putBytes: 0, listRequests: 0, headRequests: 0 };
  return { getRequests: num(f, 1), getBytes: num(f, 2), putRequests: num(f, 3), putBytes: num(f, 4), listRequests: num(f, 5), headRequests: num(f, 6) };
}
