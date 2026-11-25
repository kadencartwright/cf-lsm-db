/**
 * Chunked pulls: the engine's internal streaming primitive. A `Pull` is an Effect
 * that yields the next non-empty chunk, or `undefined` when exhausted. Sources
 * (memtables, SST blocks) produce whole chunks, so per-element work (merge, MVCC
 * visibility, retention) runs synchronously over arrays and an Effect runs only
 * when a source needs its next block. `toStream` exposes a pull as an Effect Stream.
 */
import { Effect, Option, Stream } from "effect";

export type Pull<A, E = never> = Effect.Effect<ReadonlyArray<A> | undefined, E>;

export const empty: Pull<never> = Effect.succeed(undefined);

/** Chunks of a synchronous iterator. */
export function fromIterator<A>(it: Iterator<A>, chunk = 1024): Pull<A> {
  let done = false;
  return Effect.sync(() => {
    if (done) return undefined;
    const out: A[] = [];
    while (out.length < chunk) {
      const r = it.next();
      if (r.done) {
        done = true;
        break;
      }
      out.push(r.value);
    }
    return out.length ? out : undefined;
  });
}

/** Pulls produced lazily one after another. */
export function concat<A, E>(parts: ReadonlyArray<() => Pull<A, E>>): Pull<A, E> {
  let i = 0;
  let cur: Pull<A, E> | undefined;
  return Effect.gen(function* () {
    while (i < parts.length) {
      cur ??= parts[i]!();
      const c = yield* cur;
      if (c !== undefined) return c;
      i++;
      cur = undefined;
    }
    return undefined;
  });
}

/** Every element (or the first `max`, reporting whether more existed). */
export const collect = <A, E>(pull: Pull<A, E>, max = Infinity): Effect.Effect<{ items: A[]; more: boolean }, E> =>
  Effect.gen(function* () {
    const items: A[] = [];
    for (;;) {
      const c = yield* pull;
      if (c === undefined) return { items, more: false };
      for (const x of c) {
        if (items.length === max) return { items, more: true };
        items.push(x);
      }
    }
  });

/** Run `f` on each chunk. */
export const forEachChunk = <A, E, E2>(pull: Pull<A, E>, f: (chunk: ReadonlyArray<A>) => Effect.Effect<void, E2>): Effect.Effect<void, E | E2> =>
  Effect.gen(function* () {
    for (;;) {
      const c = yield* pull;
      if (c === undefined) return;
      yield* f(c);
    }
  });

/** The pull as an Effect Stream (public API edges). */
export const toStream = <A, E>(pull: Pull<A, E>): Stream.Stream<A, E> =>
  Stream.paginate(undefined as void, () => pull.pipe(Effect.map((c) => [c ?? [], c === undefined ? Option.none<void>() : Option.some(undefined)] as const)));
