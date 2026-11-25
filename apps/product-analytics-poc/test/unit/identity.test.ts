/** POC identity layer: idempotent, order-independent link/merge on the DB's public API only. */
import { DuckDBInstance } from "@duckdb/node-api";
import { Database, MemStore } from "@slate/lsm-r2-db";
import { describe, expect, it } from "vitest";
import { Identity, identityKV } from "../../src/identity.ts";

const open = async (store = new MemStore()) => Database.open({ store, shards: 4, config: { groupDelayMs: 0 } });

describe("identity: grow-only link facts, canonical person = smallest distinct_id", () => {
  it("links are idempotent, transitive and team-scoped", async () => {
    const db = await open();
    const id = new Identity(identityKV(db));
    await id.link(1, "anon-b", "user@x");
    await id.link(1, "user@x", "anon-b"); // same fact, other order
    await id.link(1, "anon-c", "anon-b"); // transitive
    await id.link(2, "anon-b", "zed"); // another team
    const m = await id.resolve(1);
    expect(m.get("anon-b")).toBe("person:anon-b");
    expect(m.get("anon-c")).toBe("person:anon-b");
    expect(m.get("user@x")).toBe("person:anon-b");
    expect(await id.personOf(1, "never-linked")).toBe("person:never-linked");
    expect(await id.personOf(2, "zed")).toBe("person:anon-b");
    expect(await id.personOf(2, "anon-c")).toBe("person:anon-c");
    // Exactly 2 facts stored for team 1 despite 3 calls with one duplicate.
    const keys = (await db.scanPrefix(new TextEncoder().encode("pid:1/edge/"))).items.length;
    expect(keys).toBe(2);
  });

  it("concurrent merges in any order converge, and survive reopening from storage", async () => {
    const store = new MemStore();
    const pairs: [string, string][] = [];
    for (let i = 0; i < 60; i++) pairs.push([`d${i}`, `d${(i * 7 + 3) % 60}`]);
    const results: string[] = [];
    for (const order of [pairs, [...pairs].reverse(), [...pairs].sort(() => 0.5 - ((pairs.length * 9301 + 49297) % 233280) / 233280)]) {
      const db = await open(store);
      const id = new Identity(identityKV(db));
      await Promise.all(order.map(([a, b]) => id.link(9, a, b)));
      const m = await id.resolve(9);
      results.push(JSON.stringify([...m.entries()].sort()));
    }
    expect(new Set(results).size).toBe(1);
    const reopened = new Identity(identityKV(await open(store)));
    expect(JSON.stringify([...(await reopened.resolve(9)).entries()].sort())).toBe(results[0]);
  });

  it("maps raw distinct_ids to persons at query time (merges apply retroactively)", async () => {
    const db = await open();
    const id = new Identity(identityKV(db));
    await id.link(3, "a1", "u1");
    await id.link(3, "a2", "u1");
    const map = await id.resolve(3);
    const c = await (await DuckDBInstance.create(":memory:")).connect();
    await c.run("CREATE TABLE ev(distinct_id VARCHAR)");
    await c.run("INSERT INTO ev VALUES ('a1'),('a2'),('u1'),('solo'),('a1')");
    await c.run("CREATE TABLE persons(distinct_id VARCHAR, person VARCHAR)");
    for (const [d, p] of map) await c.run(`INSERT INTO persons VALUES ('${d}', '${p}')`);
    const [users, persons] = ((await c.runAndReadAll("SELECT count(DISTINCT ev.distinct_id), count(DISTINCT coalesce(p.person, 'person:' || ev.distinct_id)) FROM ev LEFT JOIN persons p USING (distinct_id)")).getRows() as [bigint, bigint][])[0]!;
    expect(Number(users)).toBe(4);
    expect(Number(persons)).toBe(2);
  });
});
