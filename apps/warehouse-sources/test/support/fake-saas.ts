/**
 * A deterministic fake SaaS API (Stripe-like), used as the external system in
 * tests and demos — nothing here talks to a real service.
 *
 *   GET  /v1/<resource>?updated_since=<ms>&starting_after=<cursor>&limit=<n>
 *        objects ordered by (updated, id); cursor = "<updated>:<id>" (exclusive)
 *        → {data, has_more, next_cursor}
 *   GET  /v1/events/deleted?since_seq=<n>&limit=<n>   → {data: [{seq, resource, id}], has_more}
 *   POST /__control/mutate {n}     random creates / updates / deletes (seeded)
 *   GET  /__control/snapshot       full current state (verification)
 *   POST /__control/faults {rateLimitEvery, errorEvery}
 *
 * Auth: `Authorization: Bearer <apiKey>`. Rate limiting: every Nth request is a
 * 429 with Retry-After; every Mth a 500. Updates share timestamps on purpose
 * (ties), so connectors must page by (updated, id), not by time alone.
 */
export type Resource = "customers" | "invoices";
export interface FakeObject {
  id: string;
  updated: number;
  [k: string]: unknown;
}

function rng(seed: number) {
  let x = seed >>> 0 || 1;
  return () => ((x = (x * 1664525 + 1013904223) >>> 0) / 2 ** 32);
}

export class FakeSaas {
  readonly objects: Record<Resource, Map<string, FakeObject>> = { customers: new Map(), invoices: new Map() };
  readonly deleted: { seq: number; resource: Resource; id: string }[] = [];
  private clock = 1_790_000_000_000;
  private nextId = 1;
  private r: () => number;
  private requests = 0;
  faults = { rateLimitEvery: 0, errorEvery: 0 };
  stats = { requests: 0, rateLimited: 0, errors: 0 };

  constructor(
    readonly apiKey = "sk_test_local",
    seed = 7,
  ) {
    this.r = rng(seed);
  }

  /** Advance the clock by 0 or 1 ms: many writes share a timestamp (ties). */
  private tick() {
    if (this.r() < 0.5) this.clock += 1;
    return this.clock;
  }

  mutate(n: number) {
    for (let i = 0; i < n; i++) {
      const x = this.r();
      const customers = [...this.objects.customers.keys()];
      if (x < 0.35 || customers.length < 3) {
        const id = `cus_${String(this.nextId++).padStart(6, "0")}`;
        this.objects.customers.set(id, { id, email: `user${id.slice(4)}@example.test`, name: `Customer ${id.slice(4)}`, plan: ["free", "pro", "team"][Math.floor(this.r() * 3)], created: this.tick(), updated: this.clock, metadata: { region: ["eu", "us", "ap"][Math.floor(this.r() * 3)] } });
      } else if (x < 0.65) {
        const customer = customers[Math.floor(this.r() * customers.length)]!;
        const id = `in_${String(this.nextId++).padStart(6, "0")}`;
        this.objects.invoices.set(id, { id, customer, amount_cents: 100 + Math.floor(this.r() * 100_000), currency: this.r() < 0.8 ? "usd" : "eur", status: "open", created: this.tick(), updated: this.clock });
      } else if (x < 0.9) {
        const res: Resource = this.r() < 0.5 ? "customers" : "invoices";
        const ids = [...this.objects[res].keys()];
        if (!ids.length) continue;
        const o = this.objects[res].get(ids[Math.floor(this.r() * ids.length)]!)!;
        if (res === "customers") o.plan = ["free", "pro", "team"][Math.floor(this.r() * 3)];
        else o.status = ["open", "paid", "void"][Math.floor(this.r() * 3)];
        o.updated = this.tick();
      } else {
        const res: Resource = this.r() < 0.5 ? "customers" : "invoices";
        const ids = [...this.objects[res].keys()];
        if (!ids.length) continue;
        const id = ids[Math.floor(this.r() * ids.length)]!;
        this.objects[res].delete(id);
        this.deleted.push({ seq: this.deleted.length + 1, resource: res, id });
        this.tick();
      }
    }
  }

  snapshot() {
    return { customers: [...this.objects.customers.values()].sort((a, b) => (a.id < b.id ? -1 : 1)), invoices: [...this.objects.invoices.values()].sort((a, b) => (a.id < b.id ? -1 : 1)) };
  }

  /** The HTTP surface (usable as a fetch implementation). */
  fetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const req = input instanceof Request ? input : new Request(input, init);
    const u = new URL(req.url);
    const json = (v: unknown, status = 200, headers: Record<string, string> = {}) => new Response(JSON.stringify(v), { status, headers: { "content-type": "application/json", ...headers } });
    if (u.pathname === "/__control/mutate" && req.method === "POST") {
      const b = (await req.json()) as { n: number };
      this.mutate(b.n);
      return json({ ok: true, counts: { customers: this.objects.customers.size, invoices: this.objects.invoices.size, deleted: this.deleted.length } });
    }
    if (u.pathname === "/__control/snapshot") return json(this.snapshot());
    if (u.pathname === "/__control/faults" && req.method === "POST") {
      Object.assign(this.faults, await req.json());
      return json(this.faults);
    }
    if (u.pathname === "/__control/stats") return json(this.stats);
    this.stats.requests++;
    if (req.headers.get("authorization") !== `Bearer ${this.apiKey}`) return json({ error: { type: "authentication_error" } }, 401);
    this.requests++;
    if (this.faults.rateLimitEvery && this.requests % this.faults.rateLimitEvery === 0) {
      this.stats.rateLimited++;
      return json({ error: { type: "rate_limit" } }, 429, { "retry-after": "0" });
    }
    if (this.faults.errorEvery && this.requests % this.faults.errorEvery === 0) {
      this.stats.errors++;
      return json({ error: { type: "api_error" } }, 500);
    }
    const limit = Math.min(100, Number(u.searchParams.get("limit") ?? 50));
    if (u.pathname === "/v1/events/deleted") {
      const since = Number(u.searchParams.get("since_seq") ?? 0);
      const data = this.deleted.filter((d) => d.seq > since).slice(0, limit);
      return json({ data, has_more: this.deleted.filter((d) => d.seq > since).length > data.length });
    }
    const m = u.pathname.match(/^\/v1\/(customers|invoices)$/);
    if (!m) return json({ error: { type: "invalid_request_error" } }, 404);
    const res = m[1] as Resource;
    const since = Number(u.searchParams.get("updated_since") ?? 0);
    const after = u.searchParams.get("starting_after");
    const [au, aid] = after ? [Number(after.split(":")[0]), after.split(":").slice(1).join(":")] : [since - 1, "￿"];
    const all = [...this.objects[res].values()]
      .filter((o) => o.updated >= since)
      .sort((a, b) => a.updated - b.updated || (a.id < b.id ? -1 : 1))
      .filter((o) => o.updated > au || (o.updated === au && o.id > aid));
    const data = all.slice(0, limit);
    const last = data[data.length - 1];
    return json({ data, has_more: all.length > data.length, next_cursor: last ? `${last.updated}:${last.id}` : after });
  };
}
