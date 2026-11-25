import * as Docker from "@alchemy.run/docker";
import * as Rivet from "@alchemy.run/rivet";
import * as Effect from "effect/Effect";
import { Cluster } from "./cluster.ts";
import { RUSTFS_IMAGE, RUSTFS_SERVICE, S3 } from "./config.ts";

/** RustFS as a swarm service on the control plane's overlay network (no published port). */
export const RustFS = Effect.gen(function* () {
  const cluster = yield* Rivet.Cluster;
  return yield* Docker.Service("SlateRustFS", {
    name: RUSTFS_SERVICE,
    image: RUSTFS_IMAGE,
    environment: { RUSTFS_ACCESS_KEY: S3.accessKeyId, RUSTFS_SECRET_KEY: S3.secretAccessKey },
    // SLATE_RUSTFS_DATA=<host dir> bind-mounts the data dir (e.g. a /dev/shm tmpfs dir for a
    // non-durable upper bound); unset = the container's own disk layer (durable, fsync-bound).
    ...(globalThis.process?.env?.SLATE_RUSTFS_DATA ? { volumes: [{ hostPath: globalThis.process.env.SLATE_RUSTFS_DATA, containerPath: "/data" }] } : {}),
    networks: cluster.network?.kind === "docker" ? [{ name: cluster.network.name }] : [],
  });
}).pipe(Effect.provide(Cluster));

/** An idle Node container on the same overlay network to run load from (scripts/rivet-bench.ts execs into it). */
export const LoadGen = Effect.gen(function* () {
  const cluster = yield* Rivet.Cluster;
  return yield* Docker.Service("SlateLoadGen", {
    name: "slate-loadgen",
    image: "node:24.19.0-bookworm-slim",
    command: ["sleep", "infinity"],
    networks: cluster.network?.kind === "docker" ? [{ name: cluster.network.name }] : [],
  });
}).pipe(Effect.provide(Cluster));
