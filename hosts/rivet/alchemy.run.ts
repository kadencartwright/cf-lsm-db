/**
 * Rivet variant: Rivet control plane + node pool + RustFS + API service, all as
 * services on this machine's Docker swarm. No cloud providers are configured.
 * Deploy with `pnpm rivet:up` (scripts/rivet.ts), tear down with `pnpm rivet:down`.
 */
import * as Docker from "@alchemy.run/docker";
import * as Rivet from "@alchemy.run/rivet";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import SlateRivetApi from "./src/api.ts";
import { LoadGen, RustFS } from "./src/storage.ts";

if (process.env.SLATE_LOCAL_ONLY !== "1") throw new Error("local-only: use pnpm rivet:up");

export default Alchemy.Stack(
  "SlateRivet",
  { providers: Layer.mergeAll(Docker.providers(), Rivet.providers()), state: Alchemy.localState() },
  Effect.gen(function* () {
    const s3 = yield* RustFS;
    const api = yield* SlateRivetApi;
    const lg = yield* LoadGen;
    return { api: api.name, rustfs: s3.name, loadgen: lg.name };
  }),
);
