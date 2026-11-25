/** Test-only Worker: the engine host plus a toy view (per-group sums over mutable keys). */
import { fromUtf8, type Op, utf8, type Version } from "../src/index.ts";
import { ShardOwner, ViewRunner, type ViewDefinition, type ViewReader } from "../src/cloudflare/index.ts";
import worker from "../src/cloudflare/worker.ts";
export { ShardOwner };

/** Items `s:<group>/item/<id>` = integer; the view keeps `s:<group>/~sum` and a per-item copy to handle overwrites/deletes. */
export class SumView extends ViewRunner {
  protected override idleMs = 50;
  protected view(): ViewDefinition {
    return {
      name: "sums",
      prefix: utf8("s:"),
      maxSeqs: 7, // small batches: several steps per drain
      async apply(batch: Version[], read: ViewReader): Promise<Op[]> {
        const pending = new Map<string, string | null>();
        const get = async (k: string) => (pending.has(k) ? pending.get(k)! : ((v) => (v ? fromUtf8(v) : null))(await read.get(utf8(k))));
        for (const v of batch) {
          const key = fromUtf8(v.key);
          const m = key.match(/^(s:[^/]+)\/item\/(.+)$/);
          if (!m) continue;
          const [, group, id] = m;
          const prev = Number((await get(`${group}/~seen/${id}`)) ?? 0);
          const next = v.value ? Number(fromUtf8(v.value)) : 0;
          const sum = Number((await get(`${group}/~sum`)) ?? 0) + next - prev;
          pending.set(`${group}/~sum`, String(sum));
          pending.set(`${group}/~seen/${id}`, v.value ? String(next) : null);
        }
        return [...pending].map(([k, val]) => (val === null ? { kind: "del" as const, key: utf8(k) } : { kind: "put" as const, key: utf8(k), value: utf8(val) }));
      },
    };
  }
}
export default worker;
