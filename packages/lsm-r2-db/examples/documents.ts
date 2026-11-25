/**
 * Non-analytics example: a tiny document store with a secondary index, built
 * only on the public @slate/lsm-r2-db API.
 *
 *   users/<id>              -> JSON document
 *   users/by-email/<email>  -> <id>           (kept in the same atomic batch)
 *
 * The routing segment ("users") keeps a collection on one shard, so the
 * document + index update is one atomic, idempotent batch, and collection scans
 * are ordered and consistent. Run: `pnpm --filter @slate/lsm-r2-db example`.
 */
import { Effect } from "effect";
import { Database, fromUtf8, memStore, type ObjectStoreShape, utf8 } from "../src/index.ts";

interface User {
  id: string;
  email: string;
  name: string;
}

export class Users {
  constructor(private readonly db: Database) {}
  private docKey = (id: string) => utf8(`users/doc/${id}`);
  private emailKey = (email: string) => utf8(`users/by-email/${email}`);

  /** Upsert with index maintenance in one atomic batch; `requestId` makes retries safe. */
  save(u: User, requestId?: string) {
    return Effect.gen({ self: this }, function* () {
      const prev = yield* this.get(u.id);
      const ops = [
        { kind: "put" as const, key: this.docKey(u.id), value: utf8(JSON.stringify(u)) },
        { kind: "put" as const, key: this.emailKey(u.email), value: utf8(u.id) },
        ...(prev && prev.email !== u.email ? [{ kind: "del" as const, key: this.emailKey(prev.email) }] : []),
      ];
      return yield* this.db.write(ops, requestId);
    });
  }
  get(id: string, minSeq?: number) {
    return this.db.get(this.docKey(id), minSeq).pipe(Effect.map((r) => (r.value ? (JSON.parse(fromUtf8(r.value)) as User) : null)));
  }
  byEmail(email: string) {
    return this.db.get(this.emailKey(email)).pipe(Effect.flatMap((r) => (r.value ? this.get(fromUtf8(r.value)) : Effect.succeed(null))));
  }
  remove(id: string) {
    return Effect.gen({ self: this }, function* () {
      const u = yield* this.get(id);
      if (!u) return null;
      return yield* this.db.write([
        { kind: "del", key: this.docKey(id) },
        { kind: "del", key: this.emailKey(u.email) },
      ]);
    });
  }
  /** Ordered, paginated listing. */
  list(limit = 100, after?: string) {
    return this.db.scanPrefix(utf8("users/doc/"), { limit, after: after ? this.docKey(after) : undefined }).pipe(Effect.map((r) => ({ users: r.items.map((x) => JSON.parse(fromUtf8(x.value)) as User), more: r.more })));
  }
  /** Point-in-time listing through a durable snapshot + a leased read session (released with its scope). */
  listAt(snapshotId: string) {
    const shard = this.db.shardOf(utf8("users/"));
    return Effect.scoped(
      Effect.gen({ self: this }, function* () {
        const s = yield* this.db.openRead(shard, { snapshotId });
        const r = yield* s.scan({ start: utf8("users/doc/"), end: utf8("users/doc0"), limit: 1000 });
        return r.items.map((x) => JSON.parse(fromUtf8(x.value)) as User);
      }),
    );
  }
}

export const main = (store: ObjectStoreShape = memStore(), log: (...a: unknown[]) => void = console.log) =>
  Effect.scoped(
    Effect.gen(function* () {
      const db = yield* Database.open({ store, shards: 4, config: { groupDelayMs: 0 } });
      const users = new Users(db);
      const r1 = yield* users.save({ id: "u1", email: "ada@example.test", name: "Ada" }, "create-u1");
      const retry = yield* users.save({ id: "u1", email: "ada@example.test", name: "Ada" }, "create-u1");
      log("idempotent retry returned the original receipt:", retry.deduplicated, retry.seq === r1.seq);
      yield* users.save({ id: "u2", email: "alan@example.test", name: "Alan" });
      yield* users.save({ id: "u3", email: "grace@example.test", name: "Grace" });
      const snap = yield* db.snapshot(db.shardOf(utf8("users/")), 60_000);
      yield* users.save({ id: "u2", email: "turing@example.test", name: "Alan T." });
      yield* users.remove("u3");
      log("by email:", (yield* users.byEmail("turing@example.test"))?.name, "| old email index gone:", (yield* users.byEmail("alan@example.test")) === null);
      const now = (yield* users.list()).users.map((u) => u.name);
      const then = (yield* users.listAt(snap.id)).map((u) => u.name);
      log("now:", now, "| at snapshot:", then);
      yield* db.maintain(); // flush / plan compaction / GC / checkpoint
      yield* db.idle();
      // Recovery from the object store alone (a fresh process with no local state):
      const again = yield* Effect.scoped(
        Effect.gen(function* () {
          const reopened = yield* Database.open({ store, shards: 4 });
          return (yield* new Users(reopened).list()).users.map((u) => u.name);
        }),
      );
      log("after reopen from storage:", again);
      return { now, then, again, retryDeduplicated: retry.deduplicated };
    }),
  );

if (import.meta.url === `file://${process.argv[1]}`) await Effect.runPromise(main());
