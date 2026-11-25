/**
 * Verify that a local RustFS provides the S3 semantics the engine relies on,
 * through the engine's own S3 adapter, then run the randomized engine model
 * against it. Starts and removes its own container (local only).
 *
 *   pnpm s3-check
 */
import { join } from "node:path";
import { Console, Effect, FileSystem, Schedule, Stream } from "effect";
import { ChildProcess } from "effect/process";
import { s3Store } from "../src/adapters/s3.ts";
import { fromUtf8, utf8 } from "../src/core/bytes.ts";
import { runModel } from "../test/support/model.ts";
import { freePort, root, runLocal } from "./local.ts";

export const RUSTFS_IMAGE = "rustfs/rustfs:1.0.6";
const assert = (c: unknown, m: string) => (c ? Effect.void : Effect.fail(`ASSERTION FAILED: ${m}`));
/** Run `docker ...args` to completion; its trimmed stdout. */
const docker = (...args: string[]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const h = yield* ChildProcess.make("docker", args, { stdin: "ignore" });
      const [stdout, code] = yield* Effect.all([h.stdout.pipe(Stream.decodeText(), Stream.mkString), h.exitCode], { concurrency: 2 });
      if (code !== 0) return yield* Effect.fail(`docker ${args[0]} exited ${code}`);
      return stdout.trim();
    }),
  );

runLocal(
  Effect.gen(function* () {
    const name = `slate-rustfs-check-${process.pid}`;
    const port = yield* freePort;
    yield* Effect.acquireRelease(
      docker("run", "-d", "--rm", "--name", name, "-p", `127.0.0.1:${port}:9000`, "--tmpfs", "/data:uid=10001,gid=10001,mode=0700", "--tmpfs", "/logs:uid=10001,gid=10001", "-e", "RUSTFS_ACCESS_KEY=slatelocal", "-e", "RUSTFS_SECRET_KEY=slatelocalsecret", RUSTFS_IMAGE),
      () => docker("rm", "-f", name).pipe(Effect.ignore),
    );
    const s3 = (bucket: string) => s3Store({ endpoint: `http://127.0.0.1:${port}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
    const out: Record<string, unknown> = { image: RUSTFS_IMAGE, image_id: yield* docker("image", "inspect", RUSTFS_IMAGE, "--format", "{{.Id}}") };
    const st = yield* s3("cas");
    yield* st.ensureBucket().pipe(Effect.retry({ times: 60, schedule: Schedule.spaced(250) }));
    // 1. create-if-absent races: exactly one winner, winner's bytes stored
    let violations = 0;
    const keyCount = 500;
    const racers = 64;
    for (let k = 0; k < keyCount; k++) {
      const key = `race/${k}`;
      const rs = yield* Effect.forEach(Array.from({ length: racers }, (_, i) => i), (i) => st.putIfAbsent(key, utf8(`w${i}`)).pipe(Effect.map((ok) => (ok ? i : -1))), { concurrency: "unbounded" });
      const winners = rs.filter((i) => i >= 0);
      const got = yield* st.get(key);
      if (winners.length !== 1 || fromUtf8(got!) !== `w${winners[0]}`) violations++;
    }
    out.casRace = { keys: keyCount, racersPerKey: racers, violations };
    yield* assert(violations === 0, "exactly one conditional create wins per key");
    // 2. ranged + suffix reads
    yield* st.put("r", utf8("0123456789"));
    yield* assert(fromUtf8((yield* st.get("r", { offset: 2, length: 3 }))!) === "234", "ranged GET");
    yield* assert(fromUtf8((yield* st.get("r", { suffix: 4 }))!) === "6789", "suffix GET");
    yield* assert((yield* st.get("missing")) === null && (yield* st.head("missing")) === null, "404 → null");
    yield* assert((yield* st.head("r"))!.size === 10, "HEAD size");
    // 3. listing with start-after and pagination
    for (let i = 0; i < 25; i++) yield* st.put(`l/${String(i).padStart(3, "0")}`, utf8("x"));
    const seen: string[] = [];
    let cursor: string | undefined;
    do {
      const p = yield* st.list("l/", cursor ? { cursor, limit: 7 } : { startAfter: "l/004", limit: 7 });
      seen.push(...p.objects.map((o) => o.key));
      cursor = p.cursor;
    } while (cursor);
    yield* assert(seen.length === 20 && seen[0] === "l/005" && seen.at(-1) === "l/024", `list start-after + pagination (${seen.length})`);
    // 4. batch delete (missing keys are fine)
    yield* st.delete(["l/005", "l/006", "never-existed"]);
    yield* assert((yield* st.head("l/005")) === null, "batch delete");
    out.semantics = "PASS";
    // 5. the randomized engine model, storage = RustFS
    const model = [];
    for (const seed of [101, 202, 303]) {
      const b = yield* s3(`model-${seed}`);
      yield* b.ensureBucket();
      model.push({ seed, ...(yield* runModel({ seed, steps: 200, store: b })) });
    }
    out.model = model;
    out.result = "PASS";
    yield* Console.log(JSON.stringify(out, null, 2));
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(join(root, "results"), { recursive: true });
    yield* fs.writeFileString(join(root, "results", "rustfs-check.json"), JSON.stringify(out, null, 2));
  }),
);
