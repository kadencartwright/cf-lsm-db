/** Local Rivet control plane + node pool on this machine's Docker swarm (no cloud). */
import * as RivetDocker from "@alchemy.run/rivet/Docker";
import * as Layer from "effect/Layer";

// Read at deploy time only (the node bundle never evaluates these defaults meaningfully).
const nodes = Number(globalThis.process?.env?.SLATE_RIVET_NODES ?? 4);

export const Cluster = RivetDocker.SwarmControlPlane("SlateRivet", { port: 16420 });
export const Nodes = RivetDocker.SwarmPool("SlateNodes", { replicas: nodes }).pipe(Layer.provide(Cluster));
