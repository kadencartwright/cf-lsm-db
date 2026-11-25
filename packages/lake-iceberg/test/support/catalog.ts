/** An in-process Iceberg REST catalog for tests: RestCatalogClient → handleCatalogRequest, no network. */
import { Effect } from "effect";
import { FetchHttpClient } from "effect/http";
import { type HandlerOptions, handleCatalogRequest, type IcebergCatalog } from "../../src/catalog/core.ts";
import { RestCatalogClient } from "../../src/rest.ts";

/** A `fetch` served by the catalog's handler. */
export const catalogFetch = (cat: IcebergCatalog, opts?: HandlerOptions) =>
  ((url: string | URL | Request, init?: RequestInit) => Effect.runPromise(handleCatalogRequest(cat, new Request(url, init), opts))) as typeof fetch;

/** Provide an HttpClient whose fetch is `f`. */
export const withFetch = (f: typeof fetch) => <A, E, R>(e: Effect.Effect<A, E, R>) => e.pipe(Effect.provide(FetchHttpClient.layer), Effect.provideService(FetchHttpClient.Fetch, f));

export const catalogClient = (cat: IcebergCatalog, credential?: { clientId: string; clientSecret: string }, opts?: HandlerOptions) =>
  RestCatalogClient.make("http://cat", credential).pipe(withFetch(catalogFetch(cat, opts)));
