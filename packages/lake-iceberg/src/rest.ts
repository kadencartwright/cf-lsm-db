/** Iceberg REST catalog client (fetch only; works in Node and Workers) with OAuth2 client credentials. */
export class RestCatalogClient {
  private token: { value: string; exp: number } | null = null;
  constructor(
    readonly uri: string,
    private readonly credential?: { clientId: string; clientSecret: string },
    private readonly fetcher: typeof fetch = fetch,
  ) {}
  private async auth(): Promise<Record<string, string>> {
    if (!this.credential) return {};
    if (!this.token || this.token.exp < Date.now() + 30_000) {
      const r = await this.fetcher(`${this.uri}/v1/oauth/tokens`, {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams({ grant_type: "client_credentials", client_id: this.credential.clientId, client_secret: this.credential.clientSecret, scope: "catalog" }),
      });
      const j = (await r.json()) as { access_token?: string; expires_in?: number; error?: string };
      if (!r.ok || !j.access_token) throw new Error(`catalog auth failed: ${j.error ?? r.status}`);
      this.token = { value: j.access_token, exp: Date.now() + (j.expires_in ?? 3600) * 1000 };
    }
    return { authorization: `Bearer ${this.token.value}` };
  }
  async request(method: string, path: string, body?: unknown): Promise<{ status: number; json: any }> {
    const r = await this.fetcher(`${this.uri}/v1${path}`, { method, headers: { "content-type": "application/json", ...(await this.auth()) }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await r.text();
    return { status: r.status, json: text ? JSON.parse(text) : null };
  }
  async ensureNamespace(ns: string) {
    const r = await this.request("POST", "/namespaces", { namespace: [ns], properties: {} });
    if (r.status !== 200 && r.status !== 409) throw new Error(`create namespace: ${r.status} ${JSON.stringify(r.json)}`);
  }
  async loadTable(ns: string, table: string) {
    const r = await this.request("GET", `/namespaces/${encodeURIComponent(ns)}/tables/${encodeURIComponent(table)}`);
    if (r.status === 404) return null;
    if (r.status !== 200) throw new Error(`load table: ${r.status} ${JSON.stringify(r.json)}`);
    return r.json as { "metadata-location": string; metadata: any };
  }
  async createTable(ns: string, req: unknown) {
    const r = await this.request("POST", `/namespaces/${encodeURIComponent(ns)}/tables`, req);
    if (r.status !== 200 && r.status !== 409) throw new Error(`create table: ${r.status} ${JSON.stringify(r.json)}`);
    return r;
  }
  commitTable(ns: string, table: string, body: unknown) {
    return this.request("POST", `/namespaces/${encodeURIComponent(ns)}/tables/${encodeURIComponent(table)}`, body);
  }
}
