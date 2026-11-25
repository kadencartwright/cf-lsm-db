/**
 * Launch `alchemy dev` for an isolated local fixture, as an Effect resource.
 *
 * Safety: the child gets a scrubbed environment (PATH only), an isolated HOME and
 * XDG config (so no stored Alchemy/Wrangler profiles or credentials are visible),
 * CI=true (Alchemy then uses its fixed local account id), and an empty env file.
 * Every resource in this stack has a local provider, so nothing is created
 * remotely; the launcher additionally refuses to continue if Alchemy reports a
 * resource without "(local)".
 *
 * Node orchestration only (process control, local files): this module never runs
 * in a Worker. Scripts run their program with `runLocal`, which provides the Node
 * platform services and a fetch HTTP client.
 */
import { createHash, randomBytes } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { createServer } from "node:net";
import { join, resolve } from "node:path";
import { NodeRuntime, NodeServices } from "@effect/platform-node";
import { Duration, Effect, FileSystem, Layer, Schema, Scope, Stream } from "effect";
import { FetchHttpClient, HttpClient } from "effect/http";
import { ChildProcess } from "effect/process";
import type { ChildProcessSpawner } from "effect/process/ChildProcessSpawner";

/** This package (the engine-only stack). Other stacks pass their own `cwd`. */
export const root = resolve(import.meta.dirname, "..");
const localDir = join(root, ".local");

export class FixtureError extends Schema.TaggedError<FixtureError>()("FixtureError", { message: Schema.String }) {}

export interface Fixture {
  instance: string;
  stage: string;
  port: number;
  url: string;
  pid: number;
  /** Everything the process printed so far. */
  output: () => string;
  /** Directory holding this fixture's Durable Object SQLite files. */
  doDir: string;
  /** Per-fixture dev admin token (only its hash is given to the Worker). */
  token: string;
  /** Whether `alchemy dev` is still running. */
  running: Effect.Effect<boolean>;
  /** Resolves with the exit code when the process exits. */
  exited: Effect.Effect<number>;
  /** Stop the whole process tree; `hard` = SIGKILL (simulated machine/runtime crash). Idempotent. */
  stop: (hard?: boolean) => Effect.Effect<void>;
}

export interface FixtureOptions {
  instance: string;
  port?: number | undefined;
  config?: Record<string, unknown>;
  testHooks?: boolean;
  /** Directory containing the stack's alchemy.run.ts and node_modules (default: this package). */
  cwd?: string;
  /** Worker name prefix used for the DO SQLite directory (default slate-api). */
  workerName?: string;
  /** Extra non-secret env passed to the stack. */
  env?: Record<string, string>;
  /** Admin token to configure (default: random per fixture). */
  token?: string | undefined;
  /** Additional tokens (name → {token, role}). */
  tokens?: Record<string, { token: string; role: "read" | "write" | "admin" }>;
  /** Also write the process output to this process's stdout (e.g. `pnpm dev`). */
  echo?: boolean;
}

export type LocalServices = FileSystem.FileSystem | ChildProcessSpawner | HttpClient.HttpClient;
/** Node platform services + fetch HTTP client for local orchestration scripts. */
export const localLayer: Layer.Layer<LocalServices> = Layer.mergeAll(NodeServices.layer, FetchHttpClient.layer);
/** Run a script's program with local services; exits non-zero on failure. */
export const runLocal = <A, E>(program: Effect.Effect<A, E, LocalServices | Scope.Scope>) => NodeRuntime.runMain(Effect.scoped(program).pipe(Effect.provide(localLayer)));

export const freePort: Effect.Effect<number, FixtureError> = Effect.callback<number, FixtureError>((resume) => {
  const s = createServer();
  s.once("error", (e) => resume(Effect.fail(new FixtureError({ message: `free port: ${e.message}` }))));
  s.listen(0, "127.0.0.1", () => {
    const p = (s.address() as { port: number }).port;
    s.close(() => resume(Effect.succeed(p)));
  });
});

const fsError = (e: { message: string }) => new FixtureError({ message: e.message });
const sha = (t: string) => createHash("sha256").update(t).digest("hex");

const refuseCredentials = (dir: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    for (const name of yield* fs.readDirectory(dir).pipe(Effect.mapError(fsError)))
      if (name.startsWith(".env") || name.startsWith(".dev.vars")) return yield* new FixtureError({ message: `refusing to run with ${name} present (no credentials allowed)` });
  });

/**
 * All descendant pids of `pid` (Linux /proc). Alchemy's sidecar starts workerd in
 * its own process group. Synchronous on purpose: a hard stop must signal the tree
 * at once (the crash test kills while requests are in flight).
 */
const descendants = (pid: number) =>
  Effect.sync(() => {
    const kids = new Map<number, { pid: number; pgid: number }[]>();
    let entries: string[] = [];
    try {
      entries = readdirSync("/proc");
    } catch {
      return []; // non-Linux: the process group only
    }
    for (const d of entries) {
      if (!/^\d+$/.test(d)) continue;
      let stat: string;
      try {
        stat = readFileSync(`/proc/${d}/stat`, "utf8");
      } catch {
        continue;
      }
      const f = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      const ppid = Number(f[1]);
      if (!kids.has(ppid)) kids.set(ppid, []);
      kids.get(ppid)!.push({ pid: Number(d), pgid: Number(f[2]) });
    }
    const out: { pid: number; pgid: number }[] = [];
    const walk = (p: number) => {
      for (const k of kids.get(p) ?? []) {
        out.push(k);
        walk(k.pid);
      }
    };
    walk(pid);
    return out;
  });

const signal = (pid: number, sig: NodeJS.Signals) =>
  Effect.sync(() => {
    try {
      process.kill(pid, sig);
    } catch {}
  });

/**
 * Start `alchemy dev` and wait until the Worker reports LOCAL-EMULATED health.
 * The fixture is stopped when the enclosing scope closes (and may be stopped earlier).
 */
export const fixture = (o: FixtureOptions): Effect.Effect<Fixture, FixtureError, Scope.Scope | FileSystem.FileSystem | ChildProcessSpawner | HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const http = yield* HttpClient.HttpClient;
    const cwd = o.cwd ?? root;
    yield* refuseCredentials(cwd);
    const token = o.token ?? `dev-${randomBytes(12).toString("hex")}`;
    const tokens = [{ name: "dev-admin", sha256: sha(token), role: "admin" }, ...Object.entries(o.tokens ?? {}).map(([name, t]) => ({ name, sha256: sha(t.token), role: t.role }))];
    const port = o.port ?? (yield* freePort);
    const home = join(localDir, "home");
    yield* fs.makeDirectory(join(localDir, "xdg"), { recursive: true }).pipe(Effect.mapError(fsError));
    yield* fs.makeDirectory(home, { recursive: true }).pipe(Effect.mapError(fsError));
    const envFile = join(localDir, "empty.env");
    yield* fs.writeFileString(envFile, "").pipe(Effect.mapError(fsError));
    const stage = `local-${o.instance}`;
    const cmd = ChildProcess.make(process.execPath, [join(cwd, "node_modules/alchemy/bin/cli.js"), "dev", "--no-input", "--stage", stage, "--env-file", envFile, "alchemy.run.ts"], {
      cwd,
      detached: true,
      stdin: "ignore",
      forceKillAfter: Duration.seconds(10),
      env: {
        PATH: process.env.PATH ?? "/usr/bin:/bin",
        HOME: home,
        XDG_CONFIG_HOME: join(localDir, "xdg"),
        CI: "true",
        DO_NOT_TRACK: "1",
        ALCHEMY_TELEMETRY_DISABLED: "1",
        WRANGLER_SEND_METRICS: "false",
        SLATE_LOCAL_ONLY: "1",
        SLATE_INSTANCE: o.instance,
        SLATE_PORT: String(port),
        SLATE_CONFIG: JSON.stringify(o.config ?? {}),
        SLATE_TEST_HOOKS: o.testHooks ? "1" : "0",
        SLATE_API_TOKENS: JSON.stringify(tokens),
        ...(o.env ?? {}),
      },
    });
    const handle = yield* cmd.pipe(Effect.mapError((e) => new FixtureError({ message: `spawn alchemy dev: ${e.message}` })));
    const pid = handle.pid as number;
    let out = "";
    const decoder = new TextDecoder();
    yield* handle.all.pipe(
      Stream.runForEach((b) =>
        Effect.sync(() => {
          const s = decoder.decode(b, { stream: true });
          out += s;
          if (o.echo) process.stdout.write(s);
        }),
      ),
      Effect.ignore,
      Effect.forkScoped,
    );
    const running = handle.isRunning.pipe(Effect.orElseSucceed(() => false));
    const exited = handle.exitCode.pipe(
      Effect.map((c) => c as number),
      Effect.orElseSucceed(() => -1),
    );
    let stopped = false;
    const stop = (hard = false) =>
      Effect.gen(function* () {
        if (stopped) return;
        stopped = true;
        const tree = yield* descendants(pid);
        const sig = hard ? "SIGKILL" : "SIGTERM";
        yield* signal(-pid, sig);
        for (const pgid of new Set(tree.map((t) => t.pgid))) if (pgid !== pid) yield* signal(-pgid, sig);
        for (const t of tree) yield* signal(t.pid, sig);
        const done = yield* exited.pipe(Effect.timeoutOption(Duration.seconds(10)));
        if (done._tag === "None") {
          yield* signal(-pid, "SIGKILL");
          yield* exited;
        }
        for (const t of tree) yield* signal(t.pid, "SIGKILL");
        // workerd grandchildren share the group; give the OS a moment to release ports/files.
        yield* Effect.sleep(300);
      });
    yield* Effect.addFinalizer(() => stop());
    const url = `http://127.0.0.1:${port}`;
    const f: Fixture = { instance: o.instance, stage, port, url, pid, output: () => out, doDir: join(cwd, ".alchemy", "local", `${o.workerName ?? "slate-api"}-${o.instance}-ShardOwner`), token, running, exited, stop };
    const healthy = http.get(`${url}/health`).pipe(
      Effect.flatMap((r) => (r.status === 200 ? r.json : Effect.succeed(null))),
      Effect.map((b) => (b as { mode?: string } | null)?.mode === "LOCAL-EMULATED"),
      Effect.orElseSucceed(() => false),
    );
    for (let i = 0; i < 300; i++) {
      if (!(yield* running)) return yield* new FixtureError({ message: `alchemy dev exited (${yield* exited}):\n${out}` });
      if (/\] (create|update|replace) \((?!local)/.test(out) || /creating \((?!local)/.test(out)) {
        yield* stop();
        return yield* new FixtureError({ message: `refusing: a non-local resource operation appeared:\n${out}` });
      }
      // Wait for the whole plan (the consumer attaches after the worker starts and reloads it).
      if (/Done: \d+ succeeded/.test(out) && (yield* healthy)) return f;
      yield* Effect.sleep(100);
    }
    yield* stop();
    return yield* new FixtureError({ message: `alchemy dev did not become ready:\n${out}` });
  });

/** A fixture whose start is retried once (port races, slow first boot). */
export const fixtureWithRetry = (o: FixtureOptions) => fixture(o).pipe(Effect.retry({ times: 1 }));

/** Remove a fixture's local emulator state (DO SQLite files); R2 data is kept. */
export const eraseDoState = (f: Pick<Fixture, "doDir">, doId?: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    if (!(yield* fs.exists(f.doDir).pipe(Effect.orElseSucceed(() => false)))) return [] as string[];
    const names = yield* fs.readDirectory(f.doDir).pipe(Effect.mapError(fsError));
    const removed = names.filter((n) => (doId ? n.startsWith(doId) : n.endsWith(".sqlite") || n.includes(".sqlite-")));
    for (const n of removed) yield* fs.remove(join(f.doDir, n), { force: true }).pipe(Effect.mapError(fsError));
    return removed;
  });

/** Every file under the emulated R2 directory. */
export const r2Files = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const dir = join(root, ".alchemy", "local", "r2");
  if (!(yield* fs.exists(dir).pipe(Effect.orElseSucceed(() => false)))) return [] as string[];
  const all = yield* fs.readDirectory(dir, { recursive: true }).pipe(Effect.mapError(fsError));
  const out: string[] = [];
  for (const rel of all) {
    const p = join(dir, rel);
    const st = yield* fs.stat(p).pipe(Effect.mapError(fsError));
    if (st.type === "File") out.push(p);
  }
  return out;
});

/** A command exited with an unexpected code. */
export class CommandError extends Schema.TaggedError<CommandError>()("CommandError", { command: Schema.String, exitCode: Schema.Number, stderr: Schema.String }) {}

/**
 * Run `command args…` to completion and return its trimmed stdout. `stdin` is
 * written to the process; `okCodes` (default [0]) are successful exit codes;
 * `inherit` streams the child's output to this process instead of capturing it.
 */
export const exec = (command: string, args: readonly string[], o: { stdin?: string; okCodes?: readonly number[]; inherit?: boolean; cwd?: string; env?: Record<string, string> } = {}) =>
  Effect.scoped(
    Effect.gen(function* () {
      const h = yield* ChildProcess.make(command, args, {
        stdin: o.stdin === undefined ? "ignore" : Stream.make(new TextEncoder().encode(o.stdin)),
        ...(o.inherit ? { stdout: "inherit" as const, stderr: "inherit" as const } : {}),
        ...(o.cwd ? { cwd: o.cwd } : {}),
        ...(o.env ? { env: o.env } : {}),
      }).pipe(Effect.mapError((e) => new CommandError({ command: `${command} ${args[0] ?? ""}`, exitCode: -1, stderr: e.message })));
      const text = (s: Stream.Stream<Uint8Array, unknown>) => s.pipe(Stream.decodeText(), Stream.mkString, Effect.orElseSucceed(() => ""));
      const [stdout, stderr, code] = yield* Effect.all([o.inherit ? Effect.succeed("") : text(h.stdout), o.inherit ? Effect.succeed("") : text(h.stderr), h.exitCode.pipe(Effect.orElseSucceed(() => -1))], { concurrency: 3 });
      if (!(o.okCodes ?? [0]).includes(code as number)) return yield* new CommandError({ command: `${command} ${args[0] ?? ""}`, exitCode: code as number, stderr: stderr.slice(-2000) });
      return stdout.trim();
    }),
  );

/** Each stdout line of a long-running command, as it arrives (the process ends with the stream's scope). */
export const execLines = (command: string, args: readonly string[]) =>
  Stream.unwrap(
    ChildProcess.make(command, args, { stdin: "ignore" }).pipe(
      Effect.map((h) => h.stdout.pipe(Stream.decodeText(), Stream.splitLines)),
      Effect.mapError((e) => new CommandError({ command: `${command} ${args[0] ?? ""}`, exitCode: -1, stderr: e.message })),
    ),
  );
