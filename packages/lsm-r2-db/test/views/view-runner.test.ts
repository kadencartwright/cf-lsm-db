/**
 * ViewRunner contract inside workerd: commit-order delivery of overwrites and
 * deletes, exactly-once application (a full replay after dropping the cursor
 * changes nothing), and poke-driven progress.
 */
import { env } from "cloudflare:workers";
import { describe, expect, it } from "@effect/vitest";
import { fromUtf8, shardFor, utf8 } from "../../src/index.ts";
import { Effect } from "effect";
import { type Env, shardClient, shardStub, unwrapRpc, viewInstanceName } from "../../src/cloudflare/index.ts";
import type { SumView } from "../views-worker.ts";

const E = env as unknown as Env & { SUM_VIEW: DurableObjectNamespace<SumView> };
const N = Number(E.SHARD_COUNT);
const groupOn = (shard: number, tag: string) => {
  for (let i = 0; ; i++) if (shardFor(utf8(`s:${tag}${i}/x`), N) === shard) return `s:${tag}${i}`;
};
const write = (shard: number, ops: { kind: "put" | "del"; key: string; value?: string }[]) =>
  shardClient(E, shard).write(ops.map((o) => (o.kind === "put" ? { kind: "put" as const, key: utf8(o.key), value: utf8(o.value!) } : { kind: "del" as const, key: utf8(o.key) })));
const get = (shard: number, key: string) => shardClient(E, shard).get(utf8(key)).pipe(Effect.map((r) => (r.value ? fromUtf8(r.value) : null)));
/** The view runner DO for `shard`; its RPC methods as Effects. */
const view = (shard: number) => {
  const stub = E.SUM_VIEW.getByName(viewInstanceName("sums", shard));
  return {
    drain: (s: number, maxSteps?: number) => Effect.promise(() => stub.drain(s, maxSteps)),
    poke: (s: number) => Effect.promise(() => stub.poke(s)),
    status: () => Effect.promise(() => stub.status()),
  };
};

describe("ViewRunner", () => {
  it.live("applies overwrites and deletes in commit order, exactly once (replay after cursor loss is a no-op)", () =>
    Effect.gen(function* () {
      const S = 1;
      const g = groupOn(S, "a");
      const h = groupOn(S, "b");
      let expected = 0;
      for (let i = 0; i < 30; i++) {
        yield* write(S, [{ kind: "put", key: `${g}/item/${i % 7}`, value: String(i) }, { kind: "put", key: `${h}/item/${i}`, value: "1" }]);
      }
      for (let id = 0; id < 7; id++) expected += [...Array(30).keys()].filter((i) => i % 7 === id).at(-1)!;
      yield* write(S, [{ kind: "del", key: `${g}/item/0` }]);
      expected -= 28; // item 0's last value
      const d = yield* view(S).drain(S);
      expect(d.error).toBeNull();
      expect(d.steps).toBeGreaterThan(2);
      expect(Number(yield* get(S, `${g}/~sum`))).toBe(expected);
      expect(Number(yield* get(S, `${h}/~sum`))).toBe(30);
      // Lose the cursor (as if progress were never recorded): a full replay must not double-apply.
      yield* shardClient(E, S).dropCursor("sums");
      expect((yield* view(S).drain(S)).error).toBeNull();
      expect(Number(yield* get(S, `${g}/~sum`))).toBe(expected);
      expect(Number(yield* get(S, `${h}/~sum`))).toBe(30);
    }),
  );

  it.live("a poke drives progress through the alarm (flushing as needed)", () =>
    Effect.gen(function* () {
      const S = 2;
      const g = groupOn(S, "p");
      yield* write(S, [{ kind: "put", key: `${g}/item/1`, value: "5" }]);
      yield* view(S).poke(S);
      const deadline = Date.now() + 15_000;
      while ((yield* get(S, `${g}/~sum`)) !== "5") {
        if (Date.now() > deadline) throw new Error(`view did not catch up: ${JSON.stringify(yield* view(S).status())}`);
        yield* Effect.sleep(50);
      }
      const st = yield* view(S).status();
      expect(st.lastError).toBeNull();
    }),
  );
});
