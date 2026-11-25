/**
 * Effect helpers for Durable Objects that run background steps (the ViewRunner,
 * and hosts' own consumers): storage access, single-flight steps and retry
 * backoff. DO RPC methods run these programs with `Effect.runPromise`; step
 * failures are recorded in the object's bookkeeping (lastError) rather than
 * thrown across RPC.
 */
import { Effect, Fiber } from "effect";

/** `ctx.storage` as Effects (storage failures are defects: the object is broken). */
export const doStorage = (ctx: DurableObjectState) => ({
  get: <T>(key: string) => Effect.promise(() => ctx.storage.get<T>(key)),
  put: (key: string, value: unknown) => Effect.promise(() => ctx.storage.put(key, value)),
  delete: (key: string) => Effect.promise(() => ctx.storage.delete(key)),
  getAlarm: Effect.promise(() => ctx.storage.getAlarm()),
  setAlarm: (at: number) => Effect.promise(() => ctx.storage.setAlarm(at)),
});

/** Concurrent callers share one in-flight run (and its result). */
export function singleFlight<A>() {
  let running: Fiber.Fiber<A> | null = null;
  return (run: Effect.Effect<A>): Effect.Effect<A> =>
    Effect.suspend(() => {
      running ??= Effect.runFork(run.pipe(Effect.ensuring(Effect.sync(() => (running = null)))));
      return Fiber.join(running);
    });
}

/** Exponential backoff with jitter for failed steps (250 ms … 60 s). */
export const backoffMs = (attempts: number) => Math.min(60_000, 250 * 2 ** Math.min(attempts, 8)) * (0.75 + Math.random() / 2);

/** A failure as bookkeeping text. */
export const describeCause = (e: unknown) => String((e as { _tag?: string; message?: string; stack?: string })?._tag ? `${(e as { _tag: string })._tag}: ${(e as { message?: string }).message ?? ""}` : ((e as Error)?.stack ?? e)).slice(0, 2000);
