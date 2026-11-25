/**
 * Launch `alchemy dev` for an isolated local fixture, as an Effect resource.
 *
 * Safety: the child gets a scrubbed environment (PATH only), an isolated HOME and
 * XDG config (so no stored Alchemy/Wrangler profiles or credentials are visible),
 * CI=true (Alchemy then uses its fixed local account id), and an empty env file.
 * Every resource in this stack has a local provider, so nothing is created
 * remotely; the launcher additionally refuses to continue if Alchemy reports a
 * resource without "(local)".
 */
import { type ChildProcess, spawn } from "node:child_process";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createHash, randomBytes } from "node:crypto";
import { createServer } from "node:net";
import { join, resolve } from "node:path";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

/** This package (the engine-only stack). Other stacks pass their own `cwd`. */
export const root = resolve(import.meta.dirname, "..");
const localDir = join(root, ".local");

export interface Fixture {
  instance: string;
  stage: string;
  port: number;
  url: string;
  child: ChildProcess;
  output: () => string;
  /** Directory holding this fixture's Durable Object SQLite files. */
  doDir: string;
  /** Per-fixture dev admin token (only its hash is given to the Worker). */
  token: string;
}

export interface FixtureOptions {
  instance: string;
  port?: number;
  config?: Record<string, unknown>;
  testHooks?: boolean;
  /** Directory containing the stack's alchemy.run.ts and node_modules (default: this package). */
  cwd?: string;
  /** Worker name prefix used for the DO SQLite directory (default slate-api). */
  workerName?: string;
  /** Extra non-secret env passed to the stack. */
  env?: Record<string, string>;
  /** Admin token to configure (default: random per fixture). */
  token?: string;
  /** Additional tokens (name → {token, role}). */
  tokens?: Record<string, { token: string; role: "read" | "write" | "admin" }>;
}

export async function freePort(): Promise<number> {
  const s = createServer();
  await new Promise<void>((r, j) => s.once("error", j).listen(0, "127.0.0.1", () => r()));
  const p = (s.address() as { port: number }).port;
  await new Promise<void>((r) => s.close(() => r()));
  return p;
}

function refuseCredentials(dir: string) {
  for (const name of readdirSync(dir)) if (name.startsWith(".env") || name.startsWith(".dev.vars")) throw new Error(`refusing to run with ${name} present (no credentials allowed)`);
}

const sha = (t: string) => createHash("sha256").update(t).digest("hex");

export async function startFixture(o: FixtureOptions): Promise<Fixture> {
  refuseCredentials(o.cwd ?? root);
  const cwd = o.cwd ?? root;
  const token = o.token ?? `dev-${randomBytes(12).toString("hex")}`;
  const tokens = [{ name: "dev-admin", sha256: sha(token), role: "admin" }, ...Object.entries(o.tokens ?? {}).map(([name, t]) => ({ name, sha256: sha(t.token), role: t.role }))];
  const port = o.port ?? (await freePort());
  const home = join(localDir, "home");
  mkdirSync(join(localDir, "xdg"), { recursive: true });
  mkdirSync(home, { recursive: true });
  const envFile = join(localDir, "empty.env");
  writeFileSync(envFile, "");
  const stage = `local-${o.instance}`;
  const child = spawn(process.execPath, [join(cwd, "node_modules/alchemy/bin/cli.js"), "dev", "--no-input", "--stage", stage, "--env-file", envFile, "alchemy.run.ts"], {
    cwd,
    detached: true,
    stdio: ["ignore", "pipe", "pipe"],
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
  let out = "";
  child.stdout!.on("data", (b) => (out += b));
  child.stderr!.on("data", (b) => (out += b));
  const url = `http://127.0.0.1:${port}`;
  const f: Fixture = { instance: o.instance, stage, port, url, child, output: () => out, doDir: join(cwd, ".alchemy", "local", `${o.workerName ?? "slate-api"}-${o.instance}-ShardOwner`), token };
  for (let i = 0; i < 300; i++) {
    if (child.exitCode !== null) throw new Error(`alchemy dev exited (${child.exitCode}):\n${out}`);
    if (/\] (create|update|replace) \((?!local)/.test(out) || /creating \((?!local)/.test(out)) {
      await stopFixture(f);
      throw new Error(`refusing: a non-local resource operation appeared:\n${out}`);
    }
    // Wait for the whole plan (the consumer attaches after the worker starts and reloads it).
    if (!/Done: \d+ succeeded/.test(out)) {
      await new Promise((r) => setTimeout(r, 100));
      continue;
    }
    try {
      const r = await fetch(`${url}/health`);
      if (r.ok && ((await r.json()) as { mode?: string }).mode === "LOCAL-EMULATED") return f;
    } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }
  await stopFixture(f);
  throw new Error(`alchemy dev did not become ready:\n${out}`);
}

/** All descendant pids of `pid` (Linux /proc). Alchemy's sidecar starts workerd in its own process group. */
function descendants(pid: number): { pid: number; pgid: number }[] {
  const kids = new Map<number, { pid: number; pgid: number }[]>();
  try {
    for (const d of readdirSync("/proc")) {
      if (!/^\d+$/.test(d)) continue;
      try {
        const stat = readFileSync(`/proc/${d}/stat`, "utf8");
        const f = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
        const ppid = Number(f[1]);
        const pgid = Number(f[2]);
        if (!kids.has(ppid)) kids.set(ppid, []);
        kids.get(ppid)!.push({ pid: Number(d), pgid });
      } catch {}
    }
  } catch {
    return []; // non-Linux: fall back to the process group only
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
}

/** Stop the fixture's whole process tree. `hard` = SIGKILL (simulated machine/runtime crash). */
export async function stopFixture(f: Fixture, hard = false) {
  if (f.child.exitCode !== null || f.child.signalCode !== null) return;
  const done = new Promise<void>((r) => f.child.once("exit", () => r()));
  const tree = descendants(f.child.pid!);
  const sig = hard ? "SIGKILL" : "SIGTERM";
  try {
    process.kill(-f.child.pid!, sig);
  } catch {}
  for (const pgid of new Set(tree.map((t) => t.pgid)))
    if (pgid !== f.child.pid)
      try {
        process.kill(-pgid, sig);
      } catch {}
  for (const t of tree)
    try {
      process.kill(t.pid, sig);
    } catch {}
  const t = setTimeout(() => {
    try {
      process.kill(-f.child.pid!, "SIGKILL");
    } catch {}
  }, 10_000);
  await done;
  clearTimeout(t);
  for (const t2 of tree)
    try {
      process.kill(t2.pid, "SIGKILL");
    } catch {}
  // workerd grandchildren share the group; give the OS a moment to release ports/files.
  await new Promise((r) => setTimeout(r, 300));
}

/** Effect resource: the fixture is always stopped when the scope closes. */
export const fixture = (o: FixtureOptions) =>
  Effect.acquireRelease(
    Effect.tryPromise(() => startFixture(o)).pipe(Effect.retry(Schedule.recurs(1))),
    (f) => Effect.promise(() => stopFixture(f)),
  );

/** Remove a fixture's local emulator state (DO SQLite dir) — R2 data is kept unless `all`. */
export function eraseDoState(f: Pick<Fixture, "doDir">, doId?: string) {
  if (!existsSync(f.doDir)) return [];
  const removed = readdirSync(f.doDir).filter((n) => (doId ? n.startsWith(doId) : n.endsWith(".sqlite") || n.includes(".sqlite-")));
  for (const n of removed) rmSync(join(f.doDir, n), { force: true });
  return removed;
}

export function r2Files(): string[] {
  const dir = join(root, ".alchemy", "local", "r2");
  if (!existsSync(dir)) return [];
  const out: string[] = [];
  const walk = (d: string) => {
    for (const e of readdirSync(d, { withFileTypes: true })) e.isDirectory() ? walk(join(d, e.name)) : out.push(join(d, e.name));
  };
  walk(dir);
  return out;
}
