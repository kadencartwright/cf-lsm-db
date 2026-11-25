/** Engine-only Worker entry: the generic API + shard owners. No application layer. */
import { createSlateHandler } from "./api.ts";
export { ShardOwner } from "./shard-owner.ts";
export type { Env } from "./shard-owner.ts";

export default createSlateHandler();
