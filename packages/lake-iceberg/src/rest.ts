/**
 * Iceberg REST catalog client on `effect/http` (works in Node and Workers), with
 * OAuth2 client credentials. Build with `RestCatalogClient.make(...)` under any
 * `HttpClient` layer.
 */
import { Clock, Effect } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";
import { CatalogClientError } from "./errors.ts";

export class RestCatalogClient {
  private token: { value: string; exp: number } | null = null;
  private constructor(
    readonly uri: string,
    private readonly credential: { clientId: string; clientSecret: string } | undefined,
    private readonly http: HttpClient.HttpClient,
  ) {}

  static make(uri: string, credential?: { clientId: string; clientSecret: string }): Effect.Effect<RestCatalogClient, never, HttpClient.HttpClient> {
    return Effect.gen(function* () {
      return new RestCatalogClient(uri, credential, yield* HttpClient.HttpClient);
    });
  }

  private send(req: HttpClientRequest.HttpClientRequest) {
    return this.http.execute(req).pipe(
      Effect.flatMap((r) => Effect.map(r.text, (text) => ({ status: r.status, json: text ? (JSON.parse(text) as any) : null }))),
      Effect.mapError((e) => new CatalogClientError({ status: -1, message: e.message })),
    );
  }

  private auth(): Effect.Effect<Record<string, string>, CatalogClientError> {
    return Effect.gen({ self: this }, function* () {
      if (!this.credential) return {} as Record<string, string>;
      const now = yield* Clock.currentTimeMillis;
      if (!this.token || this.token.exp < now + 30_000) {
        const body = new URLSearchParams({ grant_type: "client_credentials", client_id: this.credential.clientId, client_secret: this.credential.clientSecret, scope: "catalog" });
        const r = yield* this.send(HttpClientRequest.post(`${this.uri}/v1/oauth/tokens`, { body: HttpBody.text(body.toString(), "application/x-www-form-urlencoded") }));
        const j = (r.json ?? {}) as { access_token?: string; expires_in?: number; error?: string };
        if (r.status !== 200 || !j.access_token) return yield* new CatalogClientError({ status: r.status, message: `catalog auth failed: ${j.error ?? r.status}` });
        this.token = { value: j.access_token, exp: now + (j.expires_in ?? 3600) * 1000 };
      }
      return { authorization: `Bearer ${this.token.value}` } as Record<string, string>;
    });
  }

  request(method: "GET" | "POST" | "DELETE" | "HEAD", path: string, body?: unknown): Effect.Effect<{ status: number; json: any }, CatalogClientError> {
    return Effect.gen({ self: this }, function* () {
      const headers = yield* this.auth();
      return yield* this.send(HttpClientRequest.make(method)(`${this.uri}/v1${path}`, { headers, ...(body === undefined ? {} : { body: HttpBody.text(JSON.stringify(body), "application/json") }) }));
    });
  }

  private expect<A>(what: string, r: { status: number; json: any }, ok: number[], f: () => A) {
    return ok.includes(r.status) ? Effect.succeed(f()) : Effect.fail(new CatalogClientError({ status: r.status, message: `${what}: ${r.status} ${JSON.stringify(r.json)}` }));
  }

  ensureNamespace(ns: string) {
    return this.request("POST", "/namespaces", { namespace: [ns], properties: {} }).pipe(Effect.flatMap((r) => this.expect("create namespace", r, [200, 409], () => undefined)));
  }
  loadTable(ns: string, table: string): Effect.Effect<{ "metadata-location": string; metadata: any } | null, CatalogClientError> {
    return this.request("GET", `/namespaces/${encodeURIComponent(ns)}/tables/${encodeURIComponent(table)}`).pipe(
      Effect.flatMap((r) => (r.status === 404 ? Effect.succeed(null) : this.expect("load table", r, [200], () => r.json as { "metadata-location": string; metadata: any }))),
    );
  }
  createTable(ns: string, req: unknown) {
    return this.request("POST", `/namespaces/${encodeURIComponent(ns)}/tables`, req).pipe(Effect.flatMap((r) => this.expect("create table", r, [200, 409], () => r)));
  }
  /** Raw commit response: callers distinguish 200 / 409 conflict / other. */
  commitTable(ns: string, table: string, body: unknown) {
    return this.request("POST", `/namespaces/${encodeURIComponent(ns)}/tables/${encodeURIComponent(table)}`, body);
  }
}
