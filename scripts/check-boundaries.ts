/**
 * Module-boundary check (run by `pnpm test` / `pnpm check:boundaries`).
 *
 * Dependency direction:  apps/product-analytics-poc → packages/lake-iceberg → packages/lsm-r2-db
 *                        hosts/rivet → packages/lsm-r2-db
 * Rules:
 *  1. lsm-r2-db imports nothing outside itself (no lake, app, host, DuckDB, wasm),
 *     and its code mentions no analytics/table-format identifiers.
 *  2. lake-iceberg imports the DB only through its public entry points, never the app.
 *  3. The app and hosts import the DB / lake only through public entry points.
 *  4. Package manifests agree (the DB declares no dependency on the lake/app/DuckDB).
 */
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";

export interface Violation {
  file: string;
  rule: string;
  detail: string;
}

const pkgs = {
  db: "packages/lsm-r2-db",
  lake: "packages/lake-iceberg",
  app: "apps/product-analytics-poc",
  rivet: "hosts/rivet",
} as const;

/** Public entry points per package (anything else is a deep import). */
const publicEntries: Record<string, string[]> = {
  "@slate/lsm-r2-db": ["", "/cloudflare", "/cloudflare/worker", "/testing", "/dev-tools", "/adapters/s3", "/adapters/r2", "/adapters/memory"],
  "@slate/lake-iceberg": ["", "/catalog", "/catalog/worker", "/catalog/server", "/parquet-wasm", "/parquet.wasm", "/export", "/compute", "/compute/container"],
};

function* walk(dir: string): Generator<string> {
  let names: string[];
  try {
    names = readdirSync(dir);
  } catch {
    return;
  }
  for (const n of names) {
    if (n === "node_modules" || n.startsWith(".") || n === "target") continue;
    const p = join(dir, n);
    if (statSync(p).isDirectory()) yield* walk(p);
    else if (/\.(ts|mts|mjs|js)$/.test(n) && !n.endsWith(".d.ts")) yield p;
  }
}

const importRe = /(?:import|export)\s+(?:type\s+)?(?:[^'"]*?\sfrom\s+)?["']([^"']+)["']|import\(\s*["']([^"']+)["']\s*\)/g;
const stripComments = (s: string) => s.replace(/\/\*[\s\S]*?\*\//g, "").replace(/(^|[^:"'`])\/\/.*$/gm, "$1");

export function checkBoundaries(root: string): Violation[] {
  const out: Violation[] = [];
  const abs = (p: string) => resolve(root, p);
  const owner = (file: string) => (Object.entries(pkgs).find(([, d]) => file.startsWith(abs(d) + "/")) ?? [null])[0];
  for (const [name, dir] of Object.entries(pkgs)) {
    for (const file of walk(abs(dir))) {
      const rel = relative(root, file);
      const text = readFileSync(file, "utf8");
      const code = stripComments(text);
      for (const m of code.matchAll(importRe)) {
        const spec = (m[1] ?? m[2])!;
        if (spec.startsWith(".")) {
          const target = resolve(dirname(file), spec);
          const t = owner(target);
          if (t !== name) out.push({ file: rel, rule: "relative-import-escapes-package", detail: `${spec} → ${relative(root, target)}` });
          continue;
        }
        const pkg = /^(@[^/]+\/[^/]+|[^/]+)/.exec(spec)![1]!;
        const sub = spec.slice(pkg.length);
        if (publicEntries[pkg] && !publicEntries[pkg]!.includes(sub)) out.push({ file: rel, rule: "deep-import", detail: spec });
        if (name === "db") {
          if (pkg.startsWith("@slate/")) out.push({ file: rel, rule: "db-imports-upper-layer", detail: spec });
          if (/duckdb|parquet|iceberg|avro|arrow/i.test(spec) || spec.endsWith(".wasm")) out.push({ file: rel, rule: "db-imports-analytics-dependency", detail: spec });
        }
        if (name === "lake" && (pkg === "@slate/product-analytics-poc" || pkg === "@slate/lsm-r2-db-rivet-host")) out.push({ file: rel, rule: "lake-imports-app", detail: spec });
        if (name === "rivet" && (pkg === "@slate/lake-iceberg" || pkg === "@slate/product-analytics-poc")) out.push({ file: rel, rule: "host-imports-app", detail: spec });
      }
      if (name === "db") {
        const hit = /\b(Iceberg\w*|Parquet\w*|DuckDB\w*|duckdb|team_id|distinct_id|person_id|EVENTS_\w+|exportIceberg)\b/.exec(code);
        if (hit) out.push({ file: rel, rule: "db-mentions-analytics-identifier", detail: hit[0] });
      }
    }
  }
  const dbPkg = JSON.parse(readFileSync(abs(`${pkgs.db}/package.json`), "utf8")) as Record<string, Record<string, string> | undefined>;
  for (const field of ["dependencies", "devDependencies", "peerDependencies", "optionalDependencies"])
    for (const dep of Object.keys(dbPkg[field] ?? {}))
      if (/^@slate\/|duckdb|parquet|iceberg|apache-arrow/.test(dep)) out.push({ file: `${pkgs.db}/package.json`, rule: "db-depends-on-upper-layer", detail: dep });
  return out;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const root = resolve(import.meta.dirname, "..");
  const v = checkBoundaries(root);
  for (const x of v) console.error(`✗ ${x.rule}: ${x.file} (${x.detail})`);
  if (v.length) process.exit(1);
  console.log(`module boundaries OK (${Object.values(pkgs).join(", ")})`);
}
