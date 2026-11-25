/**
 * Cloudflare host for slate-lake-compute (workerd only: imports cloudflare:workers).
 *
 *  - `LakeComputeContainer`: a container-backed Durable Object. It starts the
 *    Rust service with internet egress disabled, routes the container's
 *    S3 traffic (http://r2.internal) to `R2S3Gateway`, and calls the service with
 *    gRPC-web through `ctx.container.getTcpPort(50051).fetch`.
 *  - `R2S3Gateway`: an outbound handler that serves the minimal S3 subset the
 *    service uses (HEAD, ranged GET, PUT, ListObjectsV2) from R2 bindings. The
 *    container therefore holds no storage credentials; its only reach is the
 *    buckets named in `R2_GATEWAY_BUCKETS` ({"<s3 bucket>": "<R2 binding name>"}).
 *    Requests are not SigV4-verified: only this container's egress reaches it.
 *
 * Host Workers re-export both classes and bind the DO with a container image.
 */
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { wireFor } from "@slate/lsm-r2-db/cloudflare";
import { Effect, Schedule } from "effect";
import { FetchHttpClient, HttpClient } from "effect/http";
import { type LakeCompute, LakeComputeClient, type QuerySource, type RewriteRequest } from "./compute.ts";
import { ComputeError } from "./errors.ts";

export interface LakeComputeEnv {
  /** JSON {"<bucket>": "<R2 binding>"}: the only buckets the container can reach. */
  R2_GATEWAY_BUCKETS?: string;
  /** Bearer token between the DO and its container (defense in depth; the port is private). */
  COMPUTE_TOKEN?: string;
  COMPUTE_MEMORY_LIMIT_MB?: string;
  [binding: string]: unknown;
}

const PORT = 50051;

export type { LakeCompute };

/** DO RPC replies for lake-compute: success values, or an encoded ComputeError. `computeWire.from(() => stub.x())` decodes one. */
export const computeWire = wireFor<ComputeError>(ComputeError as never, (u): u is ComputeError => u instanceof ComputeError, (message) => new ComputeError({ grpcStatus: -1, message }));

/**
 * Pick the transport: `url` (any reachable service, e.g. a local Docker container in
 * development) or the container-backed Durable Object binding (production shape).
 */
export function lakeCompute(o: { url?: string | undefined; token?: string | undefined; binding?: DurableObjectNamespace<LakeComputeContainer> | undefined; instance?: string }): Effect.Effect<LakeCompute, ComputeError, HttpClient.HttpClient> {
  if (o.url) return LakeComputeClient.make(o.url, { token: o.token });
  const binding = o.binding;
  if (!binding) return Effect.fail(new ComputeError({ grpcStatus: -1, message: "lake-compute is not configured (set a URL or bind LakeComputeContainer)" }));
  const stub = () => binding.getByName(o.instance ?? "lake-compute-0");
  return Effect.succeed({
    rewrite: (req) => computeWire.from(() => stub().rewrite(req) as never),
    query: (sql, sources, setup) => computeWire.from(() => stub().query(sql, sources, setup) as never),
  });
}
const GATEWAY_HOST = "r2.internal";

export class LakeComputeContainer extends DurableObject<LakeComputeEnv> {
  private startedAt = 0;

  /** Start (or reuse) the container and wait until the gRPC service answers. */
  private client(): Effect.Effect<LakeComputeClient, ComputeError> {
    return Effect.gen({ self: this }, function* () {
      const c = this.ctx.container;
      if (!c) return yield* new ComputeError({ grpcStatus: -1, message: "LakeComputeContainer is not bound to a container image" });
      const token = this.env.COMPUTE_TOKEN ?? "";
      if (!c.running) {
        c.start({
          enableInternet: false,
          env: {
            S3_ENDPOINT: `http://${GATEWAY_HOST}`,
            S3_ACCESS_KEY_ID: "gateway",
            S3_SECRET_ACCESS_KEY: "gateway",
            COMPUTE_TOKEN: token,
            ...(this.env.COMPUTE_MEMORY_LIMIT_MB ? { MEMORY_LIMIT_MB: this.env.COMPUTE_MEMORY_LIMIT_MB } : {}),
          },
        });
        const exportsAny = (this.ctx as unknown as { exports: Record<string, Fetcher> }).exports;
        yield* Effect.tryPromise({ try: () => c.interceptOutboundHttp(GATEWAY_HOST, exportsAny.R2S3Gateway!), catch: (e) => new ComputeError({ grpcStatus: -1, message: `intercept outbound: ${String(e)}` }) });
        this.startedAt = Date.now();
      }
      const port = c.getTcpPort(PORT);
      // The container's port is the client's transport: fetch → getTcpPort(...).fetch.
      const client = yield* LakeComputeClient.make("http://compute", { token }).pipe(
        Effect.provide(FetchHttpClient.layer),
        Effect.provideService(FetchHttpClient.Fetch, ((url: string, init?: RequestInit) => port.fetch(url, init)) as typeof fetch),
      );
      yield* client.health().pipe(
        Effect.retry({ times: 150, schedule: Schedule.spaced(200) }),
        Effect.mapError((e) => new ComputeError({ grpcStatus: e.grpcStatus, message: `lake-compute container did not become ready: ${e.message}` })),
      );
      return client;
    });
  }

  health() {
    return computeWire.run(
      Effect.gen({ self: this }, function* () {
        const t0 = Date.now();
        const h = yield* (yield* this.client()).health();
        return { ...h, readyMs: Date.now() - t0, startedAt: this.startedAt };
      }),
    );
  }

  rewrite(req: RewriteRequest) {
    return computeWire.run(Effect.flatMap(this.client(), (c) => c.rewrite(req)));
  }

  query(sql: string, sources: QuerySource[], setup: string[] = []) {
    return computeWire.run(Effect.flatMap(this.client(), (c) => c.query(sql, sources, setup)));
  }
}

const xml = (s: string) => s.replace(/[<>&'"]/g, (c) => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;", "'": "&apos;", '"': "&quot;" })[c]!);
const etag = (e: string) => `"${e.replace(/"/g, "")}"`;

export class R2S3Gateway extends WorkerEntrypoint<LakeComputeEnv> {
  override fetch(req: Request): Promise<Response> {
    return Effect.runPromise(handleS3Gateway(req, this.env));
  }
}

/** An R2 call; a failure becomes an S3 InternalError response (never a throw). */
const r2 = <A>(f: () => Promise<A>) => Effect.tryPromise({ try: f, catch: (e) => s3Error(500, "InternalError", String((e as { message?: string })?.message ?? e)) });

/**
 * The S3 subset lake-compute uses (HEAD, ranged GET, PUT, DELETE, ListObjectsV2),
 * served from R2 bindings named in `R2_GATEWAY_BUCKETS`. As the container's
 * outbound handler no check is needed (only its egress reaches it). Mounted as a
 * Worker route for local development (`o.pathPrefix`), `o.accessKey` must equal the
 * SigV4 access key id the caller signs with.
 */
export function handleS3Gateway(req: Request, env: LakeComputeEnv, o: { pathPrefix?: string; accessKey?: string } = {}): Effect.Effect<Response> {
  return Effect.gen(function* () {
  if (o.accessKey !== undefined) {
    const m = (req.headers.get("authorization") ?? "").match(/Credential=([^/,\s]+)\//);
    if (!m || m[1] !== o.accessKey) return s3Error(403, "AccessDenied", "bad access key");
  }
  const url = new URL(req.url);
  const path = o.pathPrefix && url.pathname.startsWith(o.pathPrefix) ? url.pathname.slice(o.pathPrefix.length) : url.pathname;
  const parts = path.split("/").slice(1);
  const bucketName = decodeURIComponent(parts.shift() ?? "");
  const map = JSON.parse(env.R2_GATEWAY_BUCKETS ?? "{}") as Record<string, string>;
  const binding = map[bucketName];
  const bucket = binding ? (env[binding] as R2Bucket | undefined) : undefined;
  if (!bucket) return s3Error(403, "AccessDenied", `bucket ${bucketName} is not exposed to this container`);
  const key = parts.map(decodeURIComponent).join("/");

  if (!key && req.method === "GET") return yield* listObjects(bucket, bucketName, url.searchParams);
  if (!key) return s3Error(400, "InvalidRequest", "missing key");
  if (req.method === "HEAD") {
    const o = yield* r2(() => bucket.head(key));
    if (!o) return new Response(null, { status: 404 });
    return new Response(null, { status: 200, headers: meta(o) });
  }
  if (req.method === "GET") {
    const range = parseRange(req.headers.get("range"));
    const o = yield* r2(() => bucket.get(key, range ? { range } : undefined));
    if (!o) return s3Error(404, "NoSuchKey", key);
    const h = meta(o);
    if (!range) return new Response(o.body, { status: 200, headers: h });
    const r = o.range as { offset?: number; length?: number; suffix?: number } | undefined;
    const start = r?.suffix !== undefined ? Math.max(0, o.size - r.suffix) : (r?.offset ?? 0);
    const len = r?.suffix !== undefined ? o.size - start : (r?.length ?? o.size - start);
    h.set("content-length", String(len));
    h.set("content-range", `bytes ${start}-${start + len - 1}/${o.size}`);
    return new Response(o.body, { status: 206, headers: h });
  }
  if (req.method === "PUT") {
    const body = new Uint8Array(yield* r2(() => req.arrayBuffer()));
    const o = yield* r2(() => bucket.put(key, body));
    if (!o) return s3Error(412, "PreconditionFailed", key);
    return new Response(null, { status: 200, headers: { etag: etag(o.etag) } });
  }
  if (req.method === "DELETE") {
    yield* r2(() => bucket.delete(key));
    return new Response(null, { status: 204 });
  }
  return s3Error(501, "NotImplemented", `${req.method} is not supported by the gateway`);
  }).pipe(Effect.catch(Effect.succeed));
}

const listObjects = (bucket: R2Bucket, name: string, q: URLSearchParams) => Effect.gen(function* () {
  const prefix = q.get("prefix") ?? "";
  const delimiter = q.get("delimiter") ?? undefined;
  const res = yield* r2(() => bucket.list({ prefix, delimiter, cursor: q.get("continuation-token") ?? undefined, limit: Math.min(1000, Number(q.get("max-keys") ?? 1000)) }));
  const body =
    `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>${xml(name)}</Name><Prefix>${xml(prefix)}</Prefix><KeyCount>${res.objects.length}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>${res.truncated}</IsTruncated>` +
    (res.truncated ? `<NextContinuationToken>${xml(res.cursor)}</NextContinuationToken>` : "") +
    res.objects.map((o) => `<Contents><Key>${xml(o.key)}</Key><LastModified>${o.uploaded.toISOString()}</LastModified><ETag>${xml(etag(o.etag))}</ETag><Size>${o.size}</Size><StorageClass>STANDARD</StorageClass></Contents>`).join("") +
    res.delimitedPrefixes.map((p) => `<CommonPrefixes><Prefix>${xml(p)}</Prefix></CommonPrefixes>`).join("") +
    `</ListBucketResult>`;
  return new Response(body, { status: 200, headers: { "content-type": "application/xml" } });
});

function meta(o: R2Object): Headers {
  return new Headers({ "content-length": String(o.size), etag: etag(o.etag), "last-modified": o.uploaded.toUTCString(), "accept-ranges": "bytes", "content-type": "application/octet-stream" });
}

function parseRange(h: string | null): R2Range | undefined {
  const m = h?.match(/^bytes=(\d*)-(\d*)$/);
  if (!m) return undefined;
  if (m[1] === "") return { suffix: Number(m[2]) };
  const offset = Number(m[1]);
  return m[2] === "" ? { offset } : { offset, length: Number(m[2]) - offset + 1 };
}

function s3Error(status: number, code: string, message: string) {
  return new Response(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${xml(message)}</Message></Error>`, { status, headers: { "content-type": "application/xml" } });
}
