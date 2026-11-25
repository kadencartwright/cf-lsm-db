/**
 * The same ShardEngine as the Cloudflare variant, hosted in a Rivet Durable
 * Object (one instance per shard name) with RustFS as the authoritative store.
 * Arguments/results cross the wire as JSON, so keys/values are UTF-8 strings.
 * Compaction runs in-process on the owner's node (no Queue on this platform).
 */
import * as Rivet from "@alchemy.run/rivet";
import * as Effect from "effect/Effect";
import { utf8, fromUtf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { S3Store } from "../../src/core/s3store.ts";
import { CountingStore } from "../../src/core/store.ts";
import { defaultConfig, type Op, SlateError } from "../../src/core/types.ts";
import { Nodes } from "./cluster.ts";
import { S3 } from "./config.ts";

export type WireOp = { op: "put"; key: string; value: string } | { op: "delete"; key: string };
export type Wire<T> = { ok: true; value: T } | { ok: false; error: { code: string; message: string; status: number } };

const hostname = globalThis.process?.env?.HOSTNAME ?? "unknown";

export default class SlateShard extends Rivet.DurableObject<SlateShard>()(
  "SlateShard",
  { main: import.meta.url },
  Effect.gen(function* () {
    return Effect.gen(function* () {
      const state = yield* Rivet.DurableObjectState;
      const shard = Number(String(state.id.name).replace("shard-", ""));
      const store = new CountingStore(new S3Store(S3));
      let engine: Promise<ShardEngine> | null = null;
      let timer: ReturnType<typeof setTimeout> | null = null;
      const eng = async () => {
        if (engine) {
          const e = await engine.catch(() => null);
          if (e && !e.dead) return e;
        }
        engine = (async () => {
          await (store.inner as S3Store).ensureBucket();
          const e: ShardEngine = await ShardEngine.open({
            store,
            shard,
            config: defaultConfig,
            onDue: (at) => {
              if (timer) return;
              timer = setTimeout(() => {
                timer = null;
                void e.maintain().catch(() => undefined);
              }, Math.max(20, at - Date.now()));
            },
            dispatch: async (msg) => {
              void runCompaction(store, msg, {
                register: async (j, t, a) => e.registerAttempt(j, t, a),
                install: async (j, t, a, o) => e.installCompaction(j, t, a, o),
              }).catch(() => undefined);
            },
          });
          return e;
        })();
        return engine;
      };
      const wrap = <T>(f: () => Promise<T>) =>
        Effect.promise(async (): Promise<Wire<T>> => {
          try {
            return { ok: true, value: await f() };
          } catch (x) {
            if (x instanceof SlateError) return { ok: false, error: { code: x.code, message: x.message, status: x.status } };
            return { ok: false, error: { code: "Internal", message: String(x), status: 500 } };
          }
        });
      return {
        write: (ops: WireOp[], requestId: string) =>
          wrap(async () => {
            const o: Op[] = ops.map((x) => (x.op === "put" ? { kind: "put", key: utf8(x.key), value: utf8(x.value) } : { kind: "del", key: utf8(x.key) }));
            return (await eng()).write(o, requestId);
          }),
        get: (key: string, minSeq: number) =>
          wrap(async () => {
            const r = await (await eng()).get(utf8(key), minSeq > 0 ? minSeq : undefined);
            return { shard: r.shard, seq: r.seq, found: r.value !== null, value: r.value ? fromUtf8(r.value) : null };
          }),
        status: () =>
          wrap(async () => {
            const e = await eng();
            const s = e.status();
            return { node: hostname, gen: s.gen, epoch: s.epoch, lastSeq: s.lastSeq, l0: s.l0, l1: s.l1, wals: s.wals, memBytes: s.memBytes, s3: store.counts, metrics: { commits: s.metrics.commits, groups: s.metrics.groups, avgGroupSize: s.metrics.avgGroupSize, flushes: s.metrics.flushes, compactionsInstalled: s.metrics.compactionsInstalled, recovery: s.metrics.recovery } };
          }),
        resetCounters: () =>
          wrap(async () => {
            (await eng()).resetMetrics();
            store.reset();
            return true;
          }),
      };
    });
  }).pipe(Effect.provide(Nodes)),
) {}
