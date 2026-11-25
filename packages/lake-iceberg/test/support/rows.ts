/** Generic synthetic rows for lake tests (no application semantics). */
export const METRICS_SCHEMA = {
  type: "struct",
  "schema-id": 0,
  fields: [
    { id: 1, name: "id", required: true, type: "string" },
    { id: 2, name: "tenant", required: true, type: "int" },
    { id: 3, name: "ts", required: true, type: "timestamptz" },
    { id: 4, name: "value", required: false, type: "long" },
    { id: 5, name: "tag", required: false, type: "string" },
    { id: 6, name: "_shard", required: true, type: "int" },
    { id: 7, name: "_seq", required: true, type: "long" },
  ],
};
export const METRICS_SPEC = { "spec-id": 0, fields: [{ "source-id": 3, "field-id": 1000, transform: "day", name: "day" }] };
export const START_MS = 1_790_000_000_000;

export interface MetricRow {
  id: string;
  tenant: number;
  ts: number;
  value: number | null;
  tag: string | null;
}

export function* metrics(n: number, seed: number, days = 30): Generator<MetricRow> {
  let s = seed >>> 0 || 1;
  const r = () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return s / 2 ** 32;
  };
  for (let i = 0; i < n; i++)
    yield { id: `${seed}-${i}`, tenant: 1 + Math.floor(r() * r() * 50), ts: START_MS + Math.floor(r() * days * 86_400_000), value: r() < 0.1 ? null : Math.floor(r() * 1e6), tag: r() < 0.2 ? null : ["a", "b", "c", "d"][Math.floor(r() * 4)]! };
}

export function metricColumns(rows: (MetricRow & { _shard: number; _seq: number })[]) {
  return {
    id: rows.map((x) => x.id),
    tenant: rows.map((x) => x.tenant),
    ts: rows.map((x) => x.ts * 1000),
    value: rows.map((x) => x.value),
    tag: rows.map((x) => x.tag),
    _shard: rows.map((x) => x._shard),
    _seq: rows.map((x) => x._seq),
  };
}
