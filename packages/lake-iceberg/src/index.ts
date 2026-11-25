/**
 * @slate/lake-iceberg — generic Apache Iceberg facilities on top of
 * @slate/lsm-r2-db's object-store abstraction and change cursors. No
 * application semantics: schemas, partitioning and row mapping are supplied by
 * the caller (e.g. apps/product-analytics-poc).
 */
export { IcebergAppender, type AppendOptions, type AppendResult } from "./iceberg.ts";
export { RestCatalogClient } from "./rest.ts";
export { writeParquet, setGzip, columnStats, type CellValue, type ColumnSpec, type ColumnType, type ParquetWriterFn } from "./parquet.ts";
export { readAvroFile, writeAvroFile } from "./avro.ts";
export { exportOnce, shardWatermark, type CursorPort, type ExportOptions, type ExportResult } from "./export.ts";
export { ComputeError, LakeComputeClient, type ComputeDataFile, type LakeCompute, type QueryResponse, type QuerySource, type RewriteRequest } from "./compute.ts";
export { compactTable, planCompaction, type CompactionOptions, type CompactionRun } from "./compaction.ts";
export { AvroError, CatalogClientError, LakeError, type LakeIoError, ParquetError } from "./errors.ts";
