/**
 * Warehouse-sources layout (application-owned; the DB and lake know nothing of it).
 *
 * DB (system of record for synced tables; routing segment = one table):
 *   wh:<source>.<table>/b<NN>/<pk>   current row (JSON); deleted rows are DB deletes
 *   wh:<source>.<table>/~ckpt        sync checkpoint, written in the same batch as the page it covers
 * Iceberg (derived projection): <namespace>.<source>_<table>, partitioned by
 * identity(_bucket); each bucket's files are replaced as a unit from the DB rows.
 */
export const NAMESPACE = "warehouse";
export const BUCKETS = 16;

export interface Column {
  name: string;
  type: "string" | "long" | "int" | "timestamptz";
  required?: boolean;
  /** How to read the column from the source object (default: same name). */
  from?: (o: Record<string, unknown>) => unknown;
}
export interface TableDef {
  source: string;
  table: string;
  /** Source resource (connector-specific). */
  resource: string;
  pk: string;
  columns: Column[];
}

export const domain = (t: { source: string; table: string }) => `wh:${t.source}.${t.table}`;
export function bucketOf(pk: string) {
  let h = 0x811c9dc5;
  for (let i = 0; i < pk.length; i++) h = Math.imul(h ^ pk.charCodeAt(i), 0x01000193) >>> 0;
  return h % BUCKETS;
}
export const bucketPrefix = (t: TableDef, b: number) => `${domain(t)}/b${String(b).padStart(2, "0")}/`;
export const rowKey = (t: TableDef, pk: string) => `${bucketPrefix(t, bucketOf(pk))}${pk}`;
export const checkpointKey = (t: TableDef) => `${domain(t)}/~ckpt`;
export const icebergTable = (t: TableDef) => `${t.source}_${t.table}`;

/** Parse a row key back to its table domain and bucket. */
export function parseRowKey(key: string): { domain: string; bucket: number; pk: string } | null {
  const m = key.match(/^(wh:[^/]+)\/b(\d\d)\/(.+)$/s);
  return m ? { domain: m[1]!, bucket: Number(m[2]), pk: m[3]! } : null;
}

const ICE: Record<Column["type"], string> = { string: "string", long: "long", int: "int", timestamptz: "timestamptz" };
/** Iceberg schema: the table's columns + bookkeeping (_bucket partition column, _synced_seq). */
export function icebergSchema(t: TableDef) {
  const fields = [
    ...t.columns.map((c, i) => ({ id: i + 1, name: c.name, required: Boolean(c.required), type: ICE[c.type] })),
    { id: t.columns.length + 1, name: "_bucket", required: true, type: "int" },
    { id: t.columns.length + 2, name: "_synced_seq", required: true, type: "long" },
  ];
  return { type: "struct", "schema-id": 0, fields };
}
export const icebergSpec = (t: TableDef) => ({ "spec-id": 0, fields: [{ "source-id": t.columns.length + 1, "field-id": 1000, transform: "identity", name: "_bucket" }] });

/** Row values for the Iceberg columns (timestamps in µs). */
export function toColumns(t: TableDef, rows: { row: Record<string, unknown>; seq: number; bucket: number }[]) {
  const out: Record<string, (string | number | null)[]> = {};
  for (const c of t.columns) out[c.name] = rows.map(({ row }) => {
    const v = row[c.name];
    if (v === undefined || v === null) return null;
    if (c.type === "timestamptz") return Number(v) * 1000;
    if (c.type === "string") return typeof v === "string" ? v : JSON.stringify(v);
    return Number(v);
  });
  out._bucket = rows.map((r) => r.bucket);
  out._synced_seq = rows.map((r) => r.seq);
  return out;
}

/** The fake SaaS source's tables (a real deployment would declare these per connector). */
export const SAAS_TABLES: TableDef[] = [
  {
    source: "saas",
    table: "customers",
    resource: "customers",
    pk: "id",
    columns: [
      { name: "id", type: "string", required: true },
      { name: "email", type: "string" },
      { name: "name", type: "string" },
      { name: "plan", type: "string" },
      { name: "metadata", type: "string" },
      { name: "created", type: "timestamptz" },
      { name: "updated", type: "timestamptz", required: true },
    ],
  },
  {
    source: "saas",
    table: "invoices",
    resource: "invoices",
    pk: "id",
    columns: [
      { name: "id", type: "string", required: true },
      { name: "customer", type: "string" },
      { name: "amount_cents", type: "long" },
      { name: "currency", type: "string" },
      { name: "status", type: "string" },
      { name: "created", type: "timestamptz" },
      { name: "updated", type: "timestamptz", required: true },
    ],
  },
];

/** Table definitions by ordering domain (`wh:<source>.<table>`). */
export const tablesByDomain = (defs: readonly TableDef[]) => new Map(defs.map((t) => [domain(t), t] as const));
