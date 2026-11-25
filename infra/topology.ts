/**
 * Single source of truth for bindings. Consumed by alchemy.run.ts (dev/emulated
 * stack) and vitest.config.ts (Miniflare options for the Workers test pool).
 */
export const topology = {
  stack: "CloudflareSlate",
  worker: "slate-api",
  main: "./src/worker.ts",
  compatibilityDate: "2026-10-01",
  bucket: { binding: "SLATE_BUCKET", name: "slate-local-data" },
  queue: { binding: "COMPACTION_QUEUE", name: "slate-compaction" },
  durable: { binding: "SHARD", className: "ShardOwner" },
  catalog: { binding: "ICEBERG_CATALOG", className: "IcebergCatalogDO" },
  /** Static routing: shard count is part of the deployment contract. */
  shardCount: 4,
} as const;
