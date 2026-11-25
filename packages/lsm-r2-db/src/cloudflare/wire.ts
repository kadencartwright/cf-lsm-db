/**
 * Durable Object RPC as Effects. A DO method runs an Effect and returns its Exit
 * encoded for the wire: the success value (structured clone) or the failure as
 * an encoded `SlateError`. Callers decode it back into the same tagged error
 * classes, so both sides of the boundary are typed Effects. Defects (bugs) cross
 * as `Unavailable` with the defect's message; nothing crosses as an untyped throw.
 */
import { Cause, Effect, Exit, Schema } from "effect";
import { err, isSlateError, SlateError } from "../core/errors.ts";

export type Wire<A> = { readonly ok: true; readonly value: A } | { readonly ok: false; readonly error: unknown };

const encodeError = Schema.encodeUnknownSync(SlateError);
const decodeError = Schema.decodeUnknownSync(SlateError);

/** Run an Effect and encode its outcome for a DO RPC reply. */
export const runWire = <A>(e: Effect.Effect<A, SlateError>): Promise<Wire<A>> =>
  Effect.runPromise(
    Effect.exit(e).pipe(
      Effect.map((x): Wire<A> => {
        if (Exit.isSuccess(x)) return { ok: true, value: x.value };
        const fail = x.cause.reasons.find((r) => r._tag === "Fail") as { error: unknown } | undefined;
        const error = fail && isSlateError(fail.error) ? fail.error : err.unavailable(`internal: ${String(Cause.squash(x.cause))}`);
        return { ok: false, error: encodeError(error) };
      }),
    ),
  );

/** Turn a DO RPC reply back into an Effect with the original typed error. */
export const fromWire = <A>(call: () => Promise<Wire<A>>): Effect.Effect<A, SlateError> =>
  Effect.tryPromise({ try: call, catch: (x) => err.unavailable(`rpc failed: ${String((x as { message?: string })?.message ?? x)}`) }).pipe(
    Effect.flatMap((w) => {
      if (w.ok) return Effect.succeed(w.value);
      try {
        return Effect.fail(decodeError(w.error));
      } catch {
        return Effect.fail(err.unavailable(`undecodable rpc error: ${JSON.stringify(w.error).slice(0, 300)}`));
      }
    }),
  );
