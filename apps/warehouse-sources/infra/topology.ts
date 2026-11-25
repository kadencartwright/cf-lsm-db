/** Warehouse-sources host: the engine's bindings + catalog objects + sync runners + the projection view. */
export const topology = {
  stack: "SlateWarehouseSources",
  worker: "slate-warehouse",
  main: "./src/worker.ts",
  compatibilityDate: "2026-10-01",
  bucket: { binding: "SLATE_BUCKET", name: "slate-warehouse-data" },
  queue: { binding: "COMPACTION_QUEUE", name: "slate-warehouse-compaction" },
  durable: { binding: "SHARD", className: "ShardOwner" },
  catalog: { binding: "ICEBERG_CATALOG", className: "IcebergCatalogDO" },
  sync: { binding: "SYNC", className: "SyncRunner" },
  projection: { binding: "PROJECTION", className: "WarehouseProjection" },
  shardCount: 4,
} as const;
