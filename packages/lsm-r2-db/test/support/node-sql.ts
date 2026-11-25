/**
 * A Node stand-in for Durable Object SQL (`ctx.storage.sql` + `transactionSync`)
 * over node:sqlite, for unit tests and in-process benches of the range tier.
 * `rowsWritten` is SQLite's change count (table rows only); Durable Objects also
 * bill index rows, so billed-row figures must come from workerd.
 */
import { DatabaseSync, type StatementSync } from "node:sqlite";
import type { SqlLike } from "../../src/cloudflare/range-cache.ts";

export interface NodeSql {
  sql: SqlLike;
  transactionSync: <T>(f: () => T) => T;
  db: DatabaseSync;
  /** Make every statement whose SQL contains `pattern` throw (failure drills); null to stop. */
  failOn(pattern: string | null): void;
  close(): void;
}

export function nodeSql(path = ":memory:"): NodeSql {
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL");
  const stmts = new Map<string, StatementSync>();
  let fail: string | null = null;
  const sql: SqlLike = {
    exec(query, ...bindings) {
      if (fail && query.includes(fail)) throw new Error(`injected failure: ${fail}`);
      let st = stmts.get(query);
      if (!st) stmts.set(query, (st = db.prepare(query)));
      const returnsRows = /^\s*(SELECT|PRAGMA)|RETURNING/i.test(query);
      const args = bindings.map((b) => (b instanceof Uint8Array ? b : b)) as never[];
      let rows: Record<string, unknown>[] = [];
      let changes = 0;
      if (returnsRows) {
        rows = st.all(...args) as Record<string, unknown>[];
        if (!/^\s*(SELECT|PRAGMA)/i.test(query)) changes = rows.length;
      } else changes = Number(st.run(...args).changes);
      const out = rows.map((r) => {
        const o: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(r)) o[k] = v instanceof Uint8Array ? v.buffer.slice(v.byteOffset, v.byteOffset + v.byteLength) : v;
        return o;
      });
      let i = 0;
      const cursor = {
        next: () => (i < out.length ? { done: false as const, value: out[i++] as never } : { done: true as const, value: undefined }),
        toArray: () => out.slice(i) as never[],
        rowsRead: rows.length,
        rowsWritten: changes,
        [Symbol.iterator]: () => (out.slice(i) as never[])[Symbol.iterator](),
      };
      return cursor;
    },
    get databaseSize() {
      const pc = db.prepare("PRAGMA page_count").get() as { page_count: number };
      const ps = db.prepare("PRAGMA page_size").get() as { page_size: number };
      return pc.page_count * ps.page_size;
    },
  };
  const transactionSync = <T>(f: () => T): T => {
    db.exec("BEGIN");
    try {
      const r = f();
      db.exec("COMMIT");
      return r;
    } catch (e) {
      db.exec("ROLLBACK");
      throw e;
    }
  };
  return { sql, transactionSync, db, failOn: (p) => void (fail = p), close: () => db.close() };
}
