import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { NodeServices } from "@effect/platform-node";
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { checkBoundaries } from "./check-boundaries.ts";

const check = (root: string) => checkBoundaries(root).pipe(Effect.provide(NodeServices.layer));

function fixture(files: Record<string, string>) {
  const root = mkdtempSync(join(tmpdir(), "bounds-"));
  const all = { "packages/lsm-r2-db/package.json": JSON.stringify({ name: "@slate/lsm-r2-db" }), ...files };
  for (const [p, c] of Object.entries(all)) {
    mkdirSync(dirname(join(root, p)), { recursive: true });
    writeFileSync(join(root, p), c);
  }
  return root;
}

describe("module boundary check", () => {
  it.effect("passes on this repository", () =>
    Effect.gen(function* () {
      expect(yield* check(resolve(import.meta.dirname, ".."))).toEqual([]);
    }),
  );
  it.effect("catches the DB importing the lake / analytics code, deep imports and analytics deps", () =>
    Effect.gen(function* () {
    const root = fixture({
      "packages/lsm-r2-db/src/a.ts": `import { IcebergAppender } from "@slate/lake-iceberg";\nimport x from "../../lake-iceberg/src/parquet.wasm";\nexport const team_id = 1;`,
      "packages/lsm-r2-db/src/b.ts": `import { DuckDBInstance } from "@duckdb/node-api";`,
      "apps/product-analytics-poc/src/c.ts": `import { ShardEngine } from "@slate/lsm-r2-db/src/core/engine.ts";`,
      "packages/lake-iceberg/src/d.ts": `import { x } from "@slate/product-analytics-poc";`,
      "packages/lsm-r2-db/package.json": JSON.stringify({ name: "@slate/lsm-r2-db", dependencies: { "@slate/lake-iceberg": "workspace:*" } }),
    });
    const rules = (yield* check(root)).map((v) => v.rule).sort();
    expect(rules).toEqual(
      ["db-depends-on-upper-layer", "db-imports-analytics-dependency", "db-imports-analytics-dependency", "db-imports-upper-layer", "db-mentions-analytics-identifier", "db-mentions-analytics-identifier", "deep-import", "lake-imports-app", "relative-import-escapes-package"].sort(),
    );
  }),
  );
});
