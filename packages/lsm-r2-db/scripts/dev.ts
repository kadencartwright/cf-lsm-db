/** Persistent local fixture: `pnpm dev`. State persists in .alchemy/local (instance "dev"). Ctrl-C to stop. */
import { Console, Effect } from "effect";
import { fixture, runLocal } from "./local.ts";

runLocal(
  Effect.gen(function* () {
    const port = Number(process.env.PORT ?? 1337);
    const f = yield* fixture({ instance: "dev", port, testHooks: process.env.SLATE_TEST_HOOKS === "1", token: process.env.SLATE_TOKEN, echo: true });
    yield* Console.log(`LOCAL ONLY — lsm-r2-db engine (alchemy dev, stage ${f.stage}) at ${f.url}`);
    yield* Console.log(`persistent emulator state: .alchemy/local (DO SQLite: ${f.doDir})`);
    yield* Console.log(`dev admin token (local only): ${f.token}\ntry: SLATE_TOKEN=${f.token} pnpm demo -- ${f.url}`);
    // Ctrl-C interrupts the program; the scope then stops the fixture.
    const code = yield* f.exited;
    if (code !== 0) return yield* Effect.fail(`alchemy dev exited with ${code}`);
  }),
);
