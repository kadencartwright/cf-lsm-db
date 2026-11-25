/**
 * The warehouse-sources pipeline inside workerd: fake SaaS → SyncRunner DOs →
 * shard-owner DOs (system of record) → projection ViewRunner → Iceberg via the
 * catalog DOs. The second phase makes no manual calls: continuous sync and the
 * poked projection must converge on their own.
 */
import { exports } from "cloudflare:workers";
import { describe, expect, it } from "@effect/vitest";
import { Effect, Schedule } from "effect";

const SELF = (exports as unknown as { default: Fetcher }).default;
const FAKE = (exports as unknown as { FakeSaasApi: Fetcher }).FakeSaasApi;
const call = (method: string, path: string, body?: unknown, token = "test-admin") =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://slate${path}`, { method, headers: { authorization: `Bearer ${token}`, "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: (await r.json()) as any };
  });
const fake = (path: string, body?: unknown) => Effect.promise(async () => (await FAKE.fetch(`http://saas${path}`, body === undefined ? undefined : { method: "POST", body: JSON.stringify(body) })).json() as Promise<any>);
const source = fake("/__control/snapshot") as Effect.Effect<{ customers: { id: string }[]; invoices: { id: string }[] }>;
const status = call("GET", "/warehouse/v1/status", undefined, "test-reader").pipe(Effect.map((r) => r.body));

/** Iceberg record counts equal the source's object counts for both tables. */
const converged = Effect.gen(function* () {
  const [s, st] = [yield* source, yield* status];
  const records = Object.fromEntries(st.tables.map((t: any) => [t.table, t.iceberg?.records ?? -1]));
  return records["wh:saas.customers"] === s.customers.length && records["wh:saas.invoices"] === s.invoices.length ? st : yield* Effect.fail(records);
});

describe("warehouse sources in workerd", () => {
  it.live("sync + projection: DB and Iceberg match the source; then continuous sync converges by itself", () =>
    Effect.gen(function* () {
      yield* fake("/__control/faults", { rateLimitEvery: 3, errorEvery: 5 });
      yield* fake("/__control/mutate", { n: 300 });
      for (const t of ["saas.customers", "saas.invoices"]) {
        const r = yield* call("POST", `/warehouse/v1/sync/${t}`);
        expect(r.status).toBe(200);
        expect(r.body.error).toBeNull();
      }
      const p = yield* call("POST", "/warehouse/v1/project");
      expect(Object.values(p.body).every((x: any) => x.error === null)).toBe(true);
      const st = yield* converged;
      const snap = yield* source;
      // The DB holds exactly the source's rows (scan each table's domain through the engine API).
      for (const [table, rows] of [["saas.customers", snap.customers], ["saas.invoices", snap.invoices]] as const) {
        const ids: string[] = [];
        let after: string | undefined;
        for (;;) {
          const page = (yield* call("GET", `/v1/scan?prefix=${encodeURIComponent(`wh:${table}/b`)}&limit=1000${after ? `&after=${encodeURIComponent(after)}` : ""}`)).body;
          ids.push(...page.items.map((i: any) => i.key.split("/").pop()));
          if (!page.more) break;
          after = page.nextAfter;
        }
        expect(ids.sort()).toEqual(rows.map((o) => o.id).sort());
      }
      expect(st.tables.every((t: any) => t.sync.lastError === null && t.checkpoint.cursor !== null)).toBe(true);
      expect((yield* fake("/__control/stats")).rateLimited).toBeGreaterThan(0);

      // Phase 2: only the source changes. Alarms do the rest.
      yield* fake("/__control/mutate", { n: 200 }); // creates, updates, deletes
      const st2 = yield* converged.pipe(Effect.retry({ schedule: Schedule.spaced(250), times: 160 }));
      expect(st2.tables.every((t: any) => t.iceberg.asOfSeq > 0 && t.iceberg.files <= 16)).toBe(true);
    }),
  );

  it.live("auth: status needs a token; sync and project need admin", () =>
    Effect.gen(function* () {
      expect((yield* call("GET", "/warehouse/v1/status", undefined, "nope")).status).toBe(401);
      expect((yield* call("POST", "/warehouse/v1/sync/saas.customers", undefined, "test-reader")).status).toBe(403);
      expect((yield* call("POST", "/warehouse/v1/project", undefined, "test-reader")).status).toBe(403);
      expect((yield* call("POST", "/warehouse/v1/sync/saas.nope")).status).toBe(404);
    }),
  );
});
