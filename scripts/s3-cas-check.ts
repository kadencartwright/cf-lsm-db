/**
 * Verify that a local RustFS provides the S3 semantics the engine relies on,
 * through the engine's own S3Store adapter, then run the randomized engine
 * model against it. Starts and removes its own container (local only).
 *
 *   pnpm s3-check
 */
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { utf8, fromUtf8 } from "../src/core/bytes.ts";
import { S3Store } from "../src/core/s3store.ts";
import { runModel } from "../test/support/model.ts";
import { freePort, root } from "./local.ts";

export const RUSTFS_IMAGE = "rustfs/rustfs:1.0.6";
const name = `slate-rustfs-check-${process.pid}`;
const port = await freePort();
const assert = (c: unknown, m: string) => {
  if (!c) throw new Error(`ASSERTION FAILED: ${m}`);
};
const docker = (...a: string[]) => execFileSync("docker", a, { encoding: "utf8" }).trim();
docker("run", "-d", "--rm", "--name", name, "-p", `127.0.0.1:${port}:9000`, "--tmpfs", "/data:uid=10001,gid=10001,mode=0700", "--tmpfs", "/logs:uid=10001,gid=10001", "-e", "RUSTFS_ACCESS_KEY=slatelocal", "-e", "RUSTFS_SECRET_KEY=slatelocalsecret", RUSTFS_IMAGE);
const s3 = (bucket: string) => new S3Store({ endpoint: `http://127.0.0.1:${port}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
const out: Record<string, unknown> = { image: RUSTFS_IMAGE, image_id: docker("image", "inspect", RUSTFS_IMAGE, "--format", "{{.Id}}") };
try {
  const st = s3("cas");
  for (let i = 0; ; i++) {
    try {
      await st.ensureBucket();
      break;
    } catch (x) {
      if (i > 60) throw x;
      await new Promise((r) => setTimeout(r, 250));
    }
  }
  // 1. create-if-absent races: exactly one winner, winner's bytes stored
  let violations = 0;
  const keys = 500;
  const racers = 64;
  for (let k = 0; k < keys; k++) {
    const key = `race/${k}`;
    const rs = await Promise.all(Array.from({ length: racers }, (_, i) => st.putIfAbsent(key, utf8(`w${i}`)).then((ok) => (ok ? i : -1))));
    const winners = rs.filter((i) => i >= 0);
    const got = await st.get(key);
    if (winners.length !== 1 || fromUtf8(got!) !== `w${winners[0]}`) violations++;
  }
  out.casRace = { keys, racersPerKey: racers, violations };
  assert(violations === 0, "exactly one conditional create wins per key");
  // 2. ranged + suffix reads
  await st.put("r", utf8("0123456789"));
  assert(fromUtf8((await st.get("r", { offset: 2, length: 3 }))!) === "234", "ranged GET");
  assert(fromUtf8((await st.get("r", { suffix: 4 }))!) === "6789", "suffix GET");
  assert((await st.get("missing")) === null && (await st.head("missing")) === null, "404 → null");
  assert((await st.head("r"))!.size === 10, "HEAD size");
  // 3. listing with start-after and pagination
  for (let i = 0; i < 25; i++) await st.put(`l/${String(i).padStart(3, "0")}`, utf8("x"));
  const seen: string[] = [];
  let cursor: string | undefined;
  do {
    const p = await st.list("l/", cursor ? { cursor, limit: 7 } : { startAfter: "l/004", limit: 7 });
    seen.push(...p.objects.map((o) => o.key));
    cursor = p.cursor;
  } while (cursor);
  assert(seen.length === 20 && seen[0] === "l/005" && seen.at(-1) === "l/024", `list start-after + pagination (${seen.length})`);
  // 4. batch delete (missing keys are fine)
  await st.delete(["l/005", "l/006", "never-existed"]);
  assert((await st.head("l/005")) === null, "batch delete");
  out.semantics = "PASS";
  // 5. the randomized engine model, storage = RustFS
  const model = [];
  for (const seed of [101, 202, 303]) {
    const b = s3(`model-${seed}`);
    await b.ensureBucket();
    model.push({ seed, ...(await runModel({ seed, steps: 200, store: b })) });
  }
  out.model = model;
  out.result = "PASS";
  console.log(JSON.stringify(out, null, 2));
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(join(root, "results", "rustfs-check.json"), JSON.stringify(out, null, 2));
} finally {
  try {
    docker("rm", "-f", name);
  } catch {}
}
