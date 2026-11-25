/**
 * Minimal person/identity layer for the analytics POC (entirely application-owned;
 * it uses only the DB's public batch + scan APIs).
 *
 * Semantics
 *  - A distinct_id with no links is its own person.
 *  - link(team, a, b) records that a and b are the same person (PostHog's
 *    identify/alias/merge). Links are an undirected, grow-only set of facts:
 *    `pid:<team>/edge/<min>\0<max>`. Writing a fact twice is a no-op, and the
 *    request id is derived from the fact, so retries are idempotent.
 *  - The person of a distinct_id is its connected component; its canonical id is
 *    `person:` + the smallest distinct_id in the component. Because the facts are
 *    a set and the canonical choice is order-free, concurrent links from many
 *    writers converge to the same answer with no read-modify-write and no locks.
 *  - Merges are permanent (no unmerge), transitive, and apply retroactively to
 *    all events at query time (events keep their raw distinct_id; queries map it).
 *  - Scope is per team: all of a team's identity facts live in one routing
 *    segment (one shard), so a resolve is one ordered prefix scan.
 */
export interface IdentityKV {
  put(key: Uint8Array, value: Uint8Array, requestId: string): Promise<unknown>;
  /** All (key) under a prefix in order (paging is the implementation's concern). */
  scanKeys(prefix: Uint8Array): AsyncIterable<Uint8Array>;
}

const te = new TextEncoder();
const td = new TextDecoder();
export const identityPrefix = (team: number) => `pid:${team}/edge/`;

function check(d: string) {
  if (!d || d.length > 200 || d.includes("\0")) throw new Error(`invalid distinct_id ${JSON.stringify(d)}`);
}

export class Identity {
  constructor(private readonly kv: IdentityKV) {}

  async link(team: number, a: string, b: string) {
    check(a);
    check(b);
    if (a === b) return { linked: false };
    const [x, y] = a < b ? [a, b] : [b, a];
    await this.kv.put(te.encode(`${identityPrefix(team)}${x}\0${y}`), te.encode("1"), `pid:${team}:${x}:${y}`.slice(0, 128));
    return { linked: true };
  }

  /** distinct_id → canonical person id for every linked distinct_id of the team. */
  async resolve(team: number): Promise<Map<string, string>> {
    const parent = new Map<string, string>();
    const find = (x: string): string => {
      let r = x;
      while (parent.get(r) !== r) r = parent.get(r)!;
      while (parent.get(x) !== r) {
        const n = parent.get(x)!;
        parent.set(x, r);
        x = n;
      }
      return r;
    };
    const add = (x: string) => parent.has(x) || parent.set(x, x);
    const p = identityPrefix(team);
    for await (const k of this.kv.scanKeys(te.encode(p))) {
      const [a, b] = td.decode(k).slice(p.length).split("\0") as [string, string];
      add(a);
      add(b);
      const ra = find(a);
      const rb = find(b);
      if (ra !== rb) ra < rb ? parent.set(rb, ra) : parent.set(ra, rb); // root = smallest id
    }
    const out = new Map<string, string>();
    for (const x of parent.keys()) out.set(x, `person:${find(x)}`);
    return out;
  }

  async personOf(team: number, distinctId: string) {
    return (await this.resolve(team)).get(distinctId) ?? `person:${distinctId}`;
  }
}

/** IdentityKV over anything with the DB's batch + prefix-scan shape (Database, or an HTTP client). */
export function identityKV(db: {
  write(ops: { kind: "put"; key: Uint8Array; value: Uint8Array }[], requestId?: string): Promise<unknown>;
  scanPrefix(prefix: Uint8Array, o?: { limit?: number; after?: Uint8Array }): Promise<{ items: { key: Uint8Array }[]; more: boolean }>;
}): IdentityKV {
  return {
    put: (key, value, requestId) => db.write([{ kind: "put", key, value }], requestId),
    async *scanKeys(prefix) {
      let after: Uint8Array | undefined;
      for (;;) {
        const page = await db.scanPrefix(prefix, { limit: 1000, after });
        for (const it of page.items) yield it.key;
        if (!page.more || !page.items.length) return;
        after = page.items[page.items.length - 1]!.key;
      }
    },
  };
}
