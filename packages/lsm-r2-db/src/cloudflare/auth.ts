/**
 * Bearer-token authentication for the engine's HTTP API.
 *
 * `SLATE_API_TOKENS` is a JSON array of `{ name, sha256, role }`; only token
 * hashes are configured. Roles nest: read < write < admin.
 *   read  — current/snapshot/published reads, change reads, snapshot + reader leases
 *   write — read + batches/puts/deletes
 *   admin — write + maintenance, consumer cursors, retention policies, status
 * With no tokens configured every authenticated route is refused (fail closed).
 * `/health` is unauthenticated and reveals nothing but liveness. Test hooks need
 * admin AND TEST_HOOKS=1, which only the local launcher and test configs set.
 */
import { Effect } from "effect";
import { sha256Hex, utf8 } from "../core/bytes.ts";
import { Forbidden, Unauthorized } from "../core/errors.ts";

export type Role = "read" | "write" | "admin";
const rank: Record<Role, number> = { read: 1, write: 2, admin: 3 };

export interface TokenEntry {
  name: string;
  sha256: string;
  role: Role;
}

let parsed: { raw: string; entries: TokenEntry[] } | null = null;
function entries(raw: string | undefined): TokenEntry[] {
  if (!raw) return [];
  if (parsed?.raw === raw) return parsed.entries;
  const list = JSON.parse(raw) as TokenEntry[];
  for (const e of list) if (!/^[0-9a-f]{64}$/.test(e.sha256) || !(e.role in rank)) throw new Error(`invalid SLATE_API_TOKENS entry ${e.name}`);
  parsed = { raw, entries: list };
  return list;
}

function eq(a: string, b: string) {
  if (a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return d === 0;
}

/** The caller's identity from an `Authorization: Bearer` header, or Unauthorized / Forbidden. */
export const authenticate = (authorization: string | null | undefined, tokens: string | undefined, need: Role): Effect.Effect<{ name: string; role: Role }, Unauthorized | Forbidden> =>
  Effect.gen(function* () {
    const m = /^Bearer\s+(\S+)$/i.exec(authorization ?? "");
    const list = yield* Effect.try({ try: () => entries(tokens), catch: (e) => new Unauthorized({ message: `token configuration rejected: ${String(e)}` }) });
    if (!m || !list.length) return yield* new Unauthorized({ message: list.length ? "missing bearer token" : "API tokens are not configured (fail closed)" });
    const hash = yield* sha256Hex(utf8(m[1]!));
    let hit: TokenEntry | undefined;
    for (const e of list) if (eq(e.sha256, hash)) hit = e;
    if (!hit) return yield* new Unauthorized({ message: "unknown token" });
    if (rank[hit.role] < rank[need]) return yield* new Forbidden({ message: `role ${hit.role} cannot perform a ${need} operation` });
    return { name: hit.name, role: hit.role };
  });

/** Helper for launchers/tests: the config entry for a raw token. */
export const tokenEntry = (name: string, token: string, role: Role): Effect.Effect<TokenEntry> => sha256Hex(utf8(token)).pipe(Effect.map((sha256) => ({ name, sha256, role })));
