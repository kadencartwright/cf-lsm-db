/**
 * The same ShardEngine as the Cloudflare variant, hosted in a Rivet Durable
 * Object (one instance per shard name) with RustFS as the authoritative store.
 * Arguments/results cross the wire as JSON, so keys/values are UTF-8 strings.
 * Compaction runs in-process on the owner's node (no Queue on this platform).
 */
import * as Rivet from "@alchemy.run/rivet";
import { countingStore, defaultConfig, fromUtf8, isSlateError, type Op, runCompaction, ShardEngine, statusOf, utf8 } from "@slate/lsm-r2-db";
import { s3Store } from "@slate/lsm-r2-db/adapters/s3";
import { Effect, Exit, Scope, Semaphore } from "effect";
import { FetchHttpClient } from "effect/http";
import { Nodes } from "./cluster.ts";
import { S3 } from "./config.ts";

export type WireOp = { op: "put"; key: string; value: string } | { op: "delete"; key: string };
export type Wire<T> = { ok: true; value: T } | { ok: false; error: { code: string; message: string; status: number } };

const hostname = globalThis.process?.env?.HOSTNAME ?? "unknown";

/** An Effect's outcome as a JSON wire reply (typed engine errors keep their tag and HTTP status). */
const toWire = <T>(e: Effect.Effect<T, unknown>): Effect.Effect<Wire<T>> =>
  e.pipe(
    Effect.map((value): Wire<T> => ({ ok: true, value })),
    Effect.catch((x) => Effect.succeed<Wire<T>>(isSlateError(x) ? { ok: false, error: { code: x._tag, message: x.message, status: statusOf[x._tag] } } : { ok: false, error: { code: "Internal", message: String((x as { message?: string })?.message ?? x), status: 500 } })),
    Effect.catchDefect((x) => Effect.succeed<Wire<T>>({ ok: false, error: { code: "Internal", message: String(x), status: 500 } })),
  );

export default class SlateShard extends Rivet.DurableObject<SlateShard>()(
  "SlateShard",
  { main: import.meta.url },
  Effect.gen(function* () {
    return Effect.gen(function* () {
      const state = yield* Rivet.DurableObjectState;
      const shard = Number(String(state.id.name).replace("shard-", ""));
      const s3 = yield* s3Store(S3).pipe(Effect.provide(FetchHttpClient.layer));
      const store = countingStore(s3);
      let current: { engine: ShardEngine; scope: Scope.Closeable } | null = null;
      let timer: ReturnType<typeof setTimeout> | null = null;
      const opening = Semaphore.makeUnsafe(1);
      /** The live engine incarnation; a dead one is retired and the next recovers from S3. */
      const eng: Effect.Effect<ShardEngine, unknown> = Effect.suspend(() => {
        if (current && !current.engine.dead) return Effect.succeed(current.engine);
        return opening.withPermits(1)(
          Effect.gen(function* () {
            if (current && !current.engine.dead) return current.engine;
            if (current) yield* Scope.close(current.scope, Exit.void);
            current = null;
            yield* s3.ensureBucket();
            const scope = yield* Scope.make();
            const engine: ShardEngine = yield* ShardEngine.open({
              store,
              shard,
              config: defaultConfig,
              onDue: (at) => {
                if (timer) return;
                timer = setTimeout(() => {
                  timer = null;
                  Effect.runFork(Effect.ignore(engine.maintain()));
                }, Math.max(20, at - Date.now()));
              },
              // No queue on this platform: compaction runs in-process on the owner's node.
              dispatch: (msg) =>
                Effect.sync(() => {
                  Effect.runFork(Effect.ignore(runCompaction(store, msg, { register: (j, t, a, c) => Effect.sync(() => engine.registerAttempt(j, t, a, c)), install: (j, t, a, o) => engine.installCompaction(j, t, a, o) })));
                }),
            }).pipe(Scope.provide(scope), Effect.tapError(() => Scope.close(scope, Exit.void)));
            current = { engine, scope };
            return engine;
          }),
        );
      });
      return {
        write: (ops: WireOp[], requestId: string) =>
          toWire(
            eng.pipe(
              Effect.flatMap((e) => {
                const o: Op[] = ops.map((x) => (x.op === "put" ? { kind: "put", key: utf8(x.key), value: utf8(x.value) } : { kind: "del", key: utf8(x.key) }));
                return e.write(o, requestId);
              }),
            ),
          ),
        get: (key: string, minSeq: number) =>
          toWire(
            eng.pipe(
              Effect.flatMap((e) => e.get(utf8(key), minSeq > 0 ? minSeq : undefined)),
              Effect.map((r) => ({ shard: r.shard, seq: r.seq, found: r.value !== null, value: r.value ? fromUtf8(r.value) : null })),
            ),
          ),
        status: () =>
          toWire(
            eng.pipe(
              Effect.map((e) => {
                const s = e.status();
                return { node: hostname, gen: s.gen, epoch: s.epoch, lastSeq: s.lastSeq, l0: s.l0, l1: s.l1, wals: s.wals, memBytes: s.memBytes, s3: store.counts, metrics: { commits: s.metrics.commits, groups: s.metrics.groups, avgGroupSize: s.metrics.avgGroupSize, flushes: s.metrics.flushes, compactionsInstalled: s.metrics.compactionsInstalled, recovery: s.metrics.recovery } };
              }),
            ),
          ),
        resetCounters: () =>
          toWire(
            eng.pipe(
              Effect.map((e) => {
                e.resetMetrics();
                store.reset();
                return true;
              }),
            ),
          ),
      };
    });
  }).pipe(Effect.provide(Nodes)),
) {}
