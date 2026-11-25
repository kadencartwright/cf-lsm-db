/** Shop stack: the API Worker (with its engine bindings) and the Foldkit storefront Worker. */
export const topology = {
  stack: "SlateShop",
  api: { worker: "slate-shop-api", main: "./src/worker.ts" },
  web: { worker: "slate-shop-web", rootDir: "../shop-web" },
  compatibilityDate: "2026-10-01",
  bucket: { binding: "SLATE_BUCKET", name: "slate-shop-data" },
  queue: { binding: "COMPACTION_QUEUE", name: "slate-shop-compaction" },
  durable: { binding: "SHARD", className: "ShardOwner" },
  shardCount: 4,
} as const;
