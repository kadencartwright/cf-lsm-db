/** Test utilities: fault injection over any object store. Never used on a production path. */
export { type FaultContext, type FaultRule, type FaultStore, faultStore, gate, type StoreOp } from "./core/store.ts";
export { CrashFault, InjectedFault } from "./core/errors.ts";
