/** Persistent local fixture: `pnpm dev`. State persists in .alchemy/local (instance "dev"). Ctrl-C to stop. */
import { startFixture, stopFixture } from "./local.ts";

const port = Number(process.env.PORT ?? 1337);
const f = await startFixture({ instance: "dev", port, testHooks: process.env.SLATE_TEST_HOOKS === "1" });
console.log(`LOCAL ONLY — cloudflare-slate (alchemy dev, stage ${f.stage}) at ${f.url}`);
console.log(`persistent emulator state: .alchemy/local (DO SQLite: ${f.doDir}); try: pnpm demo -- ${f.url}`);
f.child.stdout!.pipe(process.stdout);
f.child.stderr!.pipe(process.stderr);
for (const sig of ["SIGINT", "SIGTERM"] as const)
  process.on(sig, () => {
    void stopFixture(f).then(() => process.exit(0));
  });
f.child.once("exit", (code) => process.exit(code ?? 0));
