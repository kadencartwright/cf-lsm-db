/** Test utilities: fault injection over any ObjectStore. Never used on a production path. */
export { CrashFault, FaultStore, gate, InjectedFault, type FaultContext, type FaultRule, type StoreOp } from "./core/store.ts";
