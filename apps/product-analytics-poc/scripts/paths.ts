import { resolve } from "node:path";
/** This app's directory and the repository root (results/, .local/). */
export const appDir = resolve(import.meta.dirname, "..");
export const repo = resolve(import.meta.dirname, "../../..");
