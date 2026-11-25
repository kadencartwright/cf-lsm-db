/**
 * Test Worker: the app's Worker plus the fake SaaS API as a loopback entrypoint
 * (`FakeSaasApi`). The SyncRunner reaches the source through it instead of the
 * network; tests drive the source through its /__control routes.
 */
import { exports, WorkerEntrypoint } from "cloudflare:workers";
import handler, { SyncRunner as AppSyncRunner } from "../src/worker.ts";
import { FakeSaas } from "./support/fake-saas.ts";

const fake = new FakeSaas("sk_test_local", 5);

export class FakeSaasApi extends WorkerEntrypoint {
  override fetch(req: Request) {
    return fake.fetch(req);
  }
}

const fakeApi = () => (exports as unknown as { FakeSaasApi: Fetcher }).FakeSaasApi;

export class SyncRunner extends AppSyncRunner {
  protected override sourceFetch(): typeof fetch {
    return ((u: string | URL | Request, i?: RequestInit) => fakeApi().fetch(new Request(u, i))) as typeof fetch;
  }
}

export { IcebergCatalogDO, ShardOwner, WarehouseProjection } from "../src/worker.ts";
export default handler;
