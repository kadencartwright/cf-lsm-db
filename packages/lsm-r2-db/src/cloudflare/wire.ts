/**
 * Durable Object RPC as Effects. A DO method runs an Effect and returns its Exit
 * encoded for the wire: the success value (structured clone) or the failure
 * encoded with the error schema. Callers decode it back into the same tagged
 * error classes, so both sides of the boundary are typed Effects. Defects (bugs)
 * cross as the schema's "unavailable" error; nothing crosses as an untyped throw.
 *
 * `runWire` / `fromWire` are the DB's instance (errors: `SlateError`); other
 * packages build their own with `wireFor(schema, toError)`.
 */
import { Cause, Effect, Exit, Schema } from "effect";
import { err, isSlateError, SlateError } from "../core/errors.ts";

export type Wire<A> = { readonly ok: true; readonly value: A } | { readonly ok: false; readonly error: unknown };

/**
 * A wire codec for errors described by `schema`. `isError` recognises typed
 * failures; `unexpected(message)` builds the error used for defects, transport
 * failures and undecodable replies.
 */
export function wireFor<E>(schema: Schema.Codec<E, unknown>, isError: (u: unknown) => u is E, unexpected: (message: string) => E) {
  const encode = Schema.encodeUnknownSync(schema as Schema.Codec<E, unknown>);
  const decode = Schema.decodeUnknownSync(schema as Schema.Codec<E, unknown>);
  const run = <A>(e: Effect.Effect<A, E>): Promise<Wire<A>> =>
    Effect.runPromise(
      Effect.exit(e).pipe(
        Effect.map((x): Wire<A> => {
          if (Exit.isSuccess(x)) return { ok: true, value: x.value };
          const fail = x.cause.reasons.find((r) => r._tag === "Fail") as { error: unknown } | undefined;
          const error = fail && isError(fail.error) ? fail.error : unexpected(`internal: ${String(Cause.squash(x.cause))}`);
          return { ok: false, error: encode(error) };
        }),
      ),
    );
  const from = <A>(call: () => Promise<Wire<A>>): Effect.Effect<A, E> =>
    Effect.tryPromise({ try: call, catch: (x) => unexpected(`rpc failed: ${String((x as { message?: string })?.message ?? x)}`) }).pipe(
      Effect.flatMap((w) => {
        if (w.ok) return Effect.succeed(w.value);
        try {
          return Effect.fail(decode(w.error));
        } catch {
          return Effect.fail(unexpected(`undecodable rpc error: ${JSON.stringify(w.error).slice(0, 300)}`));
        }
      }),
    );
  return { run, from };
}

const slateWire = wireFor<SlateError>(SlateError as unknown as Schema.Codec<SlateError, unknown>, isSlateError, (m) => err.unavailable(m));
/** Run an Effect and encode its outcome for a DO RPC reply. */
export const runWire = slateWire.run;
/** Turn a DO RPC reply back into an Effect with the original typed error. */
export const fromWire = slateWire.from;
