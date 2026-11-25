/** Analytics POC host: the engine's bindings + the catalog and export coordinator objects. */
export const topology = {
  stack: "SlateAnalyticsPoc",
  worker: "slate-analytics",
  main: "./src/worker.ts",
  compatibilityDate: "2026-10-01",
  bucket: { binding: "SLATE_BUCKET", name: "slate-analytics-data" },
  queue: { binding: "COMPACTION_QUEUE", name: "slate-analytics-compaction" },
  durable: { binding: "SHARD", className: "ShardOwner" },
  catalog: { binding: "ICEBERG_CATALOG", className: "IcebergCatalogDO" },
  exporter: { binding: "EXPORTER", className: "ExportCoordinator" },
  compactor: { binding: "COMPACTOR", className: "LayoutCompactor" },
  identity: { binding: "IDENTITY", className: "IdentityMaterializer" },
  shardCount: 4,
} as const;
