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
import { Database, fromUtf8, MemStore, type ObjectStore, utf8 } from "../src/index.ts";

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
  async save(u: User, requestId?: string) {
    const prev = await this.get(u.id);
    const ops = [
      { kind: "put" as const, key: this.docKey(u.id), value: utf8(JSON.stringify(u)) },
      { kind: "put" as const, key: this.emailKey(u.email), value: utf8(u.id) },
      ...(prev && prev.email !== u.email ? [{ kind: "del" as const, key: this.emailKey(prev.email) }] : []),
    ];
    return this.db.write(ops, requestId);
  }
  async get(id: string, minSeq?: number): Promise<User | null> {
    const r = await this.db.get(this.docKey(id), minSeq);
    return r.value ? (JSON.parse(fromUtf8(r.value)) as User) : null;
  }
  async byEmail(email: string) {
    const r = await this.db.get(this.emailKey(email));
    return r.value ? this.get(fromUtf8(r.value)) : null;
  }
  async remove(id: string) {
    const u = await this.get(id);
    if (!u) return null;
    return this.db.write([
      { kind: "del", key: this.docKey(id) },
      { kind: "del", key: this.emailKey(u.email) },
    ]);
  }
  /** Ordered, paginated listing. */
  async list(limit = 100, after?: string) {
    const r = await this.db.scanPrefix(utf8("users/doc/"), { limit, after: after ? this.docKey(after) : undefined });
    return { users: r.items.map((x) => JSON.parse(fromUtf8(x.value)) as User), more: r.more };
  }
  /** Point-in-time listing through a durable snapshot + leased read session. */
  async listAt(snapshotId: string) {
    const shard = this.db.shardOf(utf8("users/"));
    const s = await this.db.openRead(shard, { snapshotId });
    try {
      const r = await s.scan({ start: utf8("users/doc/"), end: utf8("users/doc0"), limit: 1000 });
      return r.items.map((x) => JSON.parse(fromUtf8(x.value)) as User);
    } finally {
      await s.close();
    }
  }
}

export async function main(store: ObjectStore = new MemStore(), log: (...a: unknown[]) => void = console.log) {
  const db = await Database.open({ store, shards: 4, config: { groupDelayMs: 0 } });
  const users = new Users(db);
  const r1 = await users.save({ id: "u1", email: "ada@example.test", name: "Ada" }, "create-u1");
  const retry = await users.save({ id: "u1", email: "ada@example.test", name: "Ada" }, "create-u1");
  log("idempotent retry returned the original receipt:", retry.deduplicated, retry.seq === r1.seq);
  await users.save({ id: "u2", email: "alan@example.test", name: "Alan" });
  await users.save({ id: "u3", email: "grace@example.test", name: "Grace" });
  const snap = await db.snapshot(db.shardOf(utf8("users/")), 60_000);
  await users.save({ id: "u2", email: "turing@example.test", name: "Alan T." });
  await users.remove("u3");
  log("by email:", (await users.byEmail("turing@example.test"))?.name, "| old email index gone:", (await users.byEmail("alan@example.test")) === null);
  const now = (await users.list()).users.map((u) => u.name);
  const then = (await users.listAt(snap.id)).map((u) => u.name);
  log("now:", now, "| at snapshot:", then);
  await db.maintain(); // flush / plan compaction / GC / checkpoint
  // Recovery from the object store alone (a fresh process with no local state):
  const reopened = await Database.open({ store, shards: 4 });
  const again = (await new Users(reopened).list()).users.map((u) => u.name);
  log("after reopen from storage:", again);
  await db.close();
  return { now, then, again, retryDeduplicated: retry.deduplicated };
}

if (import.meta.url === `file://${process.argv[1]}`) await main();
