import { resolve } from "node:path";
/** Repository root (results/ and .local/ live there). */
export const repo = resolve(import.meta.dirname, "../..");
