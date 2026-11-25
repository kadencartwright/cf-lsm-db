import { env, exports } from "cloudflare:workers";
import { Effect, Schedule } from "effect";
import type { AnalyticsEnv } from "../../src/worker.ts";
export const E = env as unknown as AnalyticsEnv;
export const SELF = (exports as unknown as { default: Fetcher }).default;
/** One HTTP call to the Worker under test. */
export const call = (method: string, path: string, body?: unknown, token: string | null = "test-admin") =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://slate${path}`, { method, headers: token ? { authorization: `Bearer ${token}`, "content-type": "application/json" } : {}, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: (await r.json().catch(() => null)) as any };
  });

class NotReached {
  constructor(readonly last: unknown) {}
}
/** Repeat `f` every 100 ms until `ok` holds (dies with the last value after `ms`). */
export const until = <T, E>(f: Effect.Effect<T, E>, ok: (t: T) => boolean, ms = 30_000): Effect.Effect<T, E> =>
  f.pipe(
    Effect.flatMap((v) => (ok(v) ? Effect.succeed(v) : Effect.fail(new NotReached(v)))),
    Effect.retry({ while: (e) => e instanceof NotReached, schedule: Schedule.spaced(100), times: Math.ceil(ms / 100) }),
    Effect.catchIf(
      (e): e is NotReached => e instanceof NotReached,
      (e) => Effect.die(new Error(`condition not reached: ${JSON.stringify(e.last).slice(0, 800)}`)),
    ),
  ) as Effect.Effect<T, E>;
