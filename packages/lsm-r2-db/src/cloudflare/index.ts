/**
 * Cloudflare host for @slate/lsm-r2-db: the generic shard-owner Durable Object,
 * the engine HTTP API (composable with host routes), auth, and the compaction
 * queue consumer. Applications compose these in their own Worker entry.
 */
export { createSlateHandler, errorResponse, ownerLeasePort, type HostRoute, type SlateHandlerOptions } from "./api.ts";
export { authenticate, tokenEntry, type Role, type TokenEntry } from "./auth.ts";
export {
  compactionCounters,
  configFromEnv,
  consumeCompactions,
  type Env,
  type RpcError,
  type RpcResult,
  ShardOwner,
  shardStub,
  unwrapRpc,
  type WireFaultRule,
} from "./shard-owner.ts";
export { ViewRunner, viewInstanceName, viewMarkerKey, type ViewDefinition, type ViewReader, type ViewStatus } from "./view-runner.ts";
