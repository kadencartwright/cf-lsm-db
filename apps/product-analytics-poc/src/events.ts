/**
 * Deterministic synthetic PostHog-style events (TypeScript port of the former
 * Python generator): 100 teams with Zipf-like sizes, users per team
 * proportional, 30 days, an event mix with a signup funnel, realistic random
 * property payloads. Columnar output matches EVENTS_SCHEMA.
 */
const EVENTS = ["$pageview", "$pageleave", "$autocapture", "button_clicked", "search", "signup_started", "signup_completed", "purchase", "feature_used", "$identify"];
const EVENT_P = [0.4, 0.15, 0.2, 0.08, 0.06, 0.03, 0.02, 0.01, 0.04, 0.01];
const BROWSERS = ["Chrome", "Safari", "Firefox", "Edge", "Mobile Safari", "Chrome iOS"];
const OSES = ["Windows", "Mac OS X", "iOS", "Android", "Linux"];
const COUNTRIES = ["US", "GB", "DE", "FR", "IN", "BR", "CA", "AU", "JP", "NL"];
const PATHS = ["/", "/pricing", "/docs", "/blog", "/signup", "/app", "/app/settings", "/app/insights", "/checkout", "/about"];
const VOCAB = Array.from({ length: 1000 }, (_, i) => `${["campaign", "feature_flag", "variant", "plan", "ref", "utm_source", "button", "form", "page", "query"][i % 10]}${i}`);
export const TEAMS = 100;
export const DAY_US = 86_400_000_000;
export const START_US = 1_790_000_000_000_000;
export const DAYS = 30;

export function rng(seed: number) {
  let s = BigInt(seed) || 1n;
  return () => {
    // xorshift64*
    s ^= s >> 12n;
    s ^= (s << 25n) & 0xffffffffffffffffn;
    s ^= s >> 27n;
    return Number(((s * 2685821657736338717n) & 0xffffffffffffffffn) >> 11n) / 2 ** 53;
  };
}
const weights = (() => {
  const w = Array.from({ length: TEAMS }, (_, i) => 1 / (i + 1) ** 1.1);
  const t = w.reduce((a, b) => a + b, 0);
  return w.map((x) => x / t);
})();
const cdf = (p: number[]) => p.reduce<number[]>((a, x) => (a.push((a.at(-1) ?? 0) + x), a), []);
const TEAM_CDF = cdf(weights);
const EVENT_CDF = cdf(EVENT_P);
const pickCdf = (c: number[], r: number) => {
  let lo = 0;
  let hi = c.length - 1;
  while (lo < hi) {
    const m = (lo + hi) >> 1;
    if (c[m]! < r) lo = m + 1;
    else hi = m;
  }
  return lo;
};

export interface EventRow {
  uuid: string;
  team_id: number;
  event: string;
  distinct_id: string;
  /** milliseconds */
  timestamp: number;
  session_id: string;
  browser: string;
  os: string;
  country: string;
  current_url: string;
  properties: string;
}

export function* events(n: number, seed: number): Generator<EventRow> {
  const r = rng(seed);
  for (let i = 0; i < n; i++) {
    const team = pickCdf(TEAM_CDF, r()) + 1;
    const users = Math.floor(200_000 * weights[team - 1]!) + 50;
    const user = Math.floor(r() * users);
    const tsUs = START_US + Math.floor(r() * DAYS * DAY_US);
    const tok = () => VOCAB[Math.floor(r() * VOCAB.length)]!;
    const hex = () => Math.floor(r() * 2 ** 52).toString(16);
    yield {
      uuid: `${seed.toString(16)}-${i.toString(16).padStart(10, "0")}`,
      team_id: team,
      event: EVENTS[pickCdf(EVENT_CDF, r())]!,
      distinct_id: `u${user}`,
      timestamp: Math.floor(tsUs / 1000),
      session_id: `s${user * 31 + Math.floor(tsUs / 1_800_000_000)}`,
      browser: BROWSERS[Math.floor(r() * BROWSERS.length)]!,
      os: OSES[Math.floor(r() * OSES.length)]!,
      country: COUNTRIES[Math.floor(r() * COUNTRIES.length)]!,
      current_url: `https://app.example.com${PATHS[Math.floor(r() * PATHS.length)]}`,
      properties: JSON.stringify({ $lib: "web", $lib_version: "1.180.0", $screen_width: Math.floor(r() * 3000), $referrer: `https://ref.example/${tok()}/${hex()}`, flags: [tok(), tok(), tok()], query: `${tok()} ${tok()}`, value: Math.floor(r() * 1e9), $insert_id: hex(), duration_ms: Math.floor(r() * 60000) }),
    };
  }
}

/** Export mapping: DB versions (event JSON) → event rows with lineage. Tombstones are skipped. */
export function versionsToRows(versions: { key: Uint8Array; value: Uint8Array | null; seq: number }[], shard: number) {
  const td = new TextDecoder();
  const rows: (EventRow & { _shard: number; _seq: number })[] = [];
  for (const v of versions) {
    // Only event keys ("ev:"); identity facts and other keys on the shard are not events.
    if (v.value === null || v.key[0] !== 0x65 || v.key[1] !== 0x76 || v.key[2] !== 0x3a) continue;
    rows.push({ ...(JSON.parse(td.decode(v.value)) as EventRow), _shard: shard, _seq: v.seq });
  }
  return rows;
}

/** Convert event rows (+ lineage) to the columnar shape IcebergAppender.append expects. */
export function toColumns(rows: (EventRow & { _shard: number; _seq: number })[]) {
  const c: Record<string, (string | number | bigint | null)[]> = {};
  for (const k of ["uuid", "team_id", "event", "distinct_id", "timestamp", "session_id", "browser", "os", "country", "current_url", "properties", "_shard", "_seq"]) c[k] = new Array(rows.length);
  rows.forEach((e, i) => {
    c.uuid![i] = e.uuid;
    c.team_id![i] = e.team_id;
    c.event![i] = e.event;
    c.distinct_id![i] = e.distinct_id;
    c.timestamp![i] = e.timestamp * 1000; // ms → µs (exact: < 2^53)
    c.session_id![i] = e.session_id;
    c.browser![i] = e.browser;
    c.os![i] = e.os;
    c.country![i] = e.country;
    c.current_url![i] = e.current_url;
    c.properties![i] = e.properties;
    c._shard![i] = e._shard;
    c._seq![i] = e._seq;
  });
  return c;
}
