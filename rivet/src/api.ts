/**
 * HTTP API for the Rivet variant (same paths as the Cloudflare API Worker's core
 * subset, so scripts/max-throughput.ts and SlateClient work unchanged).
 */
import * as Docker from "@alchemy.run/docker";
import * as Rivet from "@alchemy.run/rivet";
import * as Effect from "effect/Effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { utf8 } from "../../src/core/bytes.ts";
import { shardFor } from "../../src/routing.ts";
import { Cluster } from "./cluster.ts";
import { SHARD_COUNT } from "./config.ts";
import SlateShard, { type Wire, type WireOp } from "./shard.ts";

const apiReplicas = Number(globalThis.process?.env?.SLATE_RIVET_API_REPLICAS ?? 4);

const json = (v: unknown, status = 200) => HttpServerResponse.json(v, { status });
const reply = <T>(r: Wire<T>, notFound = false) =>
  r.ok ? json(r.value, notFound ? 404 : 200) : json({ error: r.error.code, message: r.error.message }, r.error.status);

export default class SlateRivetApi extends Docker.Service<SlateRivetApi>()(
  "SlateRivetApi",
  Effect.gen(function* () {
    const cluster = yield* Rivet.Cluster;
    return {
      main: import.meta.url,
      port: 3000,
      replicas: apiReplicas,
      // Not published: the load generator runs inside the overlay network.
      networks: cluster.network?.kind === "docker" ? [{ name: cluster.network.name }] : [],
    };
  }).pipe(Effect.provide(Cluster)),
  Effect.gen(function* () {
    const shards = yield* SlateShard;
    return {
      fetch: Effect.gen(function* () {
        const req = yield* HttpServerRequest.HttpServerRequest;
        const u = new URL(req.url, "http://api");
        // `ns` selects a fresh set of shard actors (and R2/S3 prefixes) per experiment run.
        const ns = Number(u.searchParams.get("ns") ?? 0);
        const stub = (n: number) => shards.getByName(`shard-${n >= 1000 ? n : ns * 1000 + n}`);
        const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
        if (parts[0] === "health") return yield* json({ ok: true, mode: "LOCAL-RIVET", shards: SHARD_COUNT });
        if (parts[0] === "v1" && parts[1] === "route") return yield* json({ shard: shardFor(utf8(u.searchParams.get("key") ?? ""), SHARD_COUNT) });
        if (parts[0] === "v1" && parts[1] === "batch" && req.method === "POST") {
          const body = (yield* req.json) as { ops: WireOp[]; requestId?: string };
          const shard = shardFor(utf8(body.ops[0]!.key), SHARD_COUNT);
          if (body.ops.some((o) => shardFor(utf8(o.key), SHARD_COUNT) !== shard)) return yield* json({ error: "InvalidRequest", message: "batch spans shards" }, 400);
          return yield* reply(yield* stub(shard).write(body.ops, body.requestId ?? ""));
        }
        if (parts[0] === "v1" && parts[1] === "kv" && parts.length > 2) {
          const key = parts.slice(2).join("/");
          const shard = shardFor(utf8(key), SHARD_COUNT);
          if (req.method === "PUT") return yield* reply(yield* stub(shard).write([{ op: "put", key, value: yield* req.text }], req.headers["idempotency-key"] ?? ""));
          if (req.method === "DELETE") return yield* reply(yield* stub(shard).write([{ op: "delete", key }], ""));
          const r = yield* stub(shard).get(key, Number(u.searchParams.get("minSeq") ?? 0));
          return yield* reply(r, r.ok && !r.value.found);
        }
        if (parts[0] === "admin" && parts[2] === "status") return yield* reply(yield* stub(Number(parts[1])).status());
        if (parts[0] === "admin" && parts[2] === "reset-counters") return yield* reply(yield* stub(Number(parts[1])).resetCounters());
        return yield* json({ error: "NotFound" }, 404);
      }).pipe(Effect.orDie),
    };
  }),
) {}
