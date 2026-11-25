/**
 * Minimal typed HTTP client for the API Worker. Writes with a requestId are
 * safe to retry on network errors / 5xx: the shard returns the original
 * receipt within the dedupe window.
 */
export interface Receipt {
  shard: number;
  seq: number;
  gen: number;
  epoch: number;
  requestId: string | null;
  deduplicated: boolean;
}
export type BatchOp = { op: "put"; key: string; value: string } | { op: "delete"; key: string };

export class SlateHttpError extends Error {
  constructor(
    readonly status: number,
    readonly body: { error?: string; message?: string },
  ) {
    super(`${status} ${body.error ?? ""}: ${body.message ?? ""}`);
  }
}

export class SlateClient {
  constructor(
    readonly baseUrl: string,
    private readonly retries = 5,
    /** Bearer token (the API refuses unauthenticated calls). */
    private readonly token?: string,
  ) {}

  private async req<T>(method: string, path: string, body?: unknown, okStatuses = [200]): Promise<{ status: number; body: T }> {
    const r = await fetch(this.baseUrl + path, { method, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body), headers: { ...(this.token ? { authorization: `Bearer ${this.token}` } : {}), ...(body === undefined || typeof body === "string" ? {} : { "content-type": "application/json" }) } });
    const b = (await r.json()) as T;
    if (!okStatuses.includes(r.status)) throw new SlateHttpError(r.status, b as never);
    return { status: r.status, body: b };
  }

  /** Atomic single-shard batch; retried with the same requestId on ambiguous failures. */
  async batch(ops: BatchOp[], requestId?: string): Promise<Receipt> {
    for (let i = 0; ; i++) {
      try {
        return (await this.req<Receipt>("POST", "/v1/batch", { ops, requestId })).body;
      } catch (x) {
        const retryable = !(x instanceof SlateHttpError) || x.status >= 500;
        if (!retryable || !requestId || i >= this.retries) throw x;
        await new Promise((r) => setTimeout(r, 20 * 2 ** i));
      }
    }
  }
  put(key: string, value: string, requestId?: string) {
    return this.batch([{ op: "put", key, value }], requestId);
  }
  delete(key: string, requestId?: string) {
    return this.batch([{ op: "delete", key }], requestId);
  }
  async get(key: string, opts: { minSeq?: number } = {}) {
    const q = opts.minSeq !== undefined ? `?minSeq=${opts.minSeq}` : "";
    return (await this.req<{ shard: number; seq: number; found: boolean; value: string | null }>("GET", `/v1/kv/${encodeURIComponent(key)}${q}`, undefined, [200, 404])).body;
  }
  async scan(prefix: string, opts: { limit?: number; after?: string; minSeq?: number } = {}) {
    const p = new URLSearchParams({ prefix, limit: String(opts.limit ?? 100) });
    if (opts.after) p.set("after", opts.after);
    if (opts.minSeq !== undefined) p.set("minSeq", String(opts.minSeq));
    return (await this.req<{ shard: number; seq: number; items: { key: string; value: string }[]; more: boolean; nextAfter: string | null }>("GET", `/v1/scan?${p}`)).body;
  }
  async snapshot(shard: number, ttlMs?: number) {
    return (await this.req<{ shard: number; id: string; seq: number; expiresAt: number }>("POST", "/v1/snapshots", { shard, ttlMs })).body;
  }
  async snapshotGet(shard: number, id: string, key: string) {
    return (await this.req<{ found: boolean; value: string | null; seq: number }>("GET", `/v1/snapshots/${shard}/${id}/kv/${encodeURIComponent(key)}`, undefined, [200, 404])).body;
  }
  async snapshotScan(shard: number, id: string, prefix: string, limit = 100) {
    return (await this.req<{ items: { key: string; value: string }[]; more: boolean; seq: number }>("GET", `/v1/snapshots/${shard}/${id}/scan?prefix=${encodeURIComponent(prefix)}&limit=${limit}`)).body;
  }
  async releaseSnapshot(shard: number, id: string) {
    return (await this.req<{ released: boolean }>("DELETE", `/v1/snapshots/${shard}/${id}`)).body;
  }
  async route(key: string) {
    return (await this.req<{ shard: number }>("GET", `/v1/route?key=${encodeURIComponent(key)}`)).body.shard;
  }
  async admin<T = any>(shard: number, op: "status" | "flush" | "compact" | "gc" | "checkpoint" | "maintain" | "reset-counters") {
    return (await this.req<T>(op === "status" ? "GET" : "POST", `/admin/${shard}/${op}`)).body;
  }
  async readerMetrics() {
    return (await this.req<any>("GET", "/admin/reader")).body;
  }
  async resetReader() {
    return (await this.req<any>("DELETE", "/admin/reader")).body;
  }
  async test<T = any>(method: string, path: string, body?: unknown) {
    return (await this.req<T>(method, `/test/${path}`, body)).body;
  }
}
