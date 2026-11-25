import { env, exports } from "cloudflare:workers";
import type { CatalogEnv } from "../../src/catalog/worker.ts";
export const E = env as unknown as CatalogEnv;
export const SELF = (exports as unknown as { default: Fetcher }).default;
