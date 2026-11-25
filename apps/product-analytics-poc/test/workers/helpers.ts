import { env, exports } from "cloudflare:workers";
import type { AnalyticsEnv } from "../../src/worker.ts";
export const E = env as unknown as AnalyticsEnv;
export const SELF = (exports as unknown as { default: Fetcher }).default;
export const call = async (method: string, path: string, body?: unknown, token: string | null = "test-admin") => {
  const r = await SELF.fetch(`http://slate${path}`, { method, headers: token ? { authorization: `Bearer ${token}`, "content-type": "application/json" } : {}, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: r.status, body: (await r.json().catch(() => null)) as any };
};
export async function until<T>(f: () => Promise<T>, ok: (t: T) => boolean, ms = 30_000): Promise<T> {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await f();
    if (ok(v)) return v;
    if (Date.now() > deadline) throw new Error(`condition not reached: ${JSON.stringify(v).slice(0, 800)}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}
