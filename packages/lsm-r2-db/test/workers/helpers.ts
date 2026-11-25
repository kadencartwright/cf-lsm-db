import { Effect } from "effect";
import { env, exports } from "cloudflare:workers";
import { utf8, fromUtf8 } from "../../src/core/bytes.ts";
import { type EngineDeps, ShardEngine } from "../../src/core/engine.ts";
import { keys } from "../../src/core/manifest.ts";
import { type FaultStore, faultStore, r2Store } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import type { Op } from "../../src/core/types.ts";
import type { Env } from "../../src/cloudflare/shard-owner.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

export const E = env as unknown as Env;
export const SELF = (exports as unknown as { default: Fetcher }).default;

/** One HTTP call to the Worker under test. */
export const call = (method: string, path: string, body?: unknown, token: string | null = "test-admin") =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://slate${path}`, { method, headers: token ? { authorization: `Bearer ${token}` } : {}, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body) });
    return { status: r.status, body: (await r.json()) as any };
  });

let nextShard = 1000;
/** Fresh shard number per scenario so engine-level tests never share R2 prefixes. */
export const freshShard = () => nextShard++ + Math.floor(Math.random() * 1e6) * 10;

/** Engine factory over the REAL emulated R2 binding, wrapped in a fault-injection adapter. */
export function harness(over: Parameters<typeof smallConfig>[0] = {}) {
  const shard = freshShard();
  const r2 = r2Store(E.SLATE_BUCKET);
  const clock = new FakeClock();
  const cfg = smallConfig(over);
  /** Engines live in the calling test's scope (`it.live` provides one). */
  const open = (fs: FaultStore = faultStore(r2), extra: Partial<EngineDeps> = {}) =>
    ShardEngine.open({ store: fs, shard, config: cfg, clock: clock.now, cache: new RangeCache(256 * 1024), ...extra });
  return { shard, r2, clock, cfg, open, faults: () => faultStore(r2) };
}

export const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
export const del = (k: string): Op => ({ kind: "del", key: utf8(k) });
export const str = (b: Uint8Array | null | undefined) => (b ? fromUtf8(b) : null);

export async function listKeys(prefix: string) {
  const out: string[] = [];
  let cursor: string | undefined;
  do {
    const r = await E.SLATE_BUCKET.list({ prefix, cursor });
    out.push(...r.objects.map((o) => o.key));
    cursor = r.truncated ? r.cursor : undefined;
  } while (cursor);
  return out;
}
export const commitKeys = (shard: number) => listKeys(keys.commitPrefix(shard));

/** Repeat `f` every 50 ms until `ok` holds; dies with the last value after `ms`. */
export const until = <T, Er>(f: Effect.Effect<T, Er>, ok: (t: T) => boolean, ms = 15_000): Effect.Effect<T, Er> =>
  Effect.gen(function* () {
    const deadline = Date.now() + ms;
    for (;;) {
      const v = yield* f;
      if (ok(v)) return v;
      if (Date.now() > deadline) return yield* Effect.die(new Error(`condition not reached: ${JSON.stringify(v).slice(0, 500)}`));
      yield* Effect.sleep(50);
    }
  });

/** Effect versions for engine-level tests. */
export const listKeysE = (prefix: string) => Effect.promise(() => listKeys(prefix));
export const commitKeysE = (shard: number) => Effect.promise(() => commitKeys(shard));
/** The failure tag of an effect ("ok" on success). */
export const code = <A, E>(e: Effect.Effect<A, E>) => Effect.exit(e).pipe(Effect.map((x) => (x._tag === "Success" ? "ok" : String(((x.cause.reasons.find((r) => r._tag === "Fail") as { error?: { _tag?: string } } | undefined)?.error?._tag) ?? "defect"))));
