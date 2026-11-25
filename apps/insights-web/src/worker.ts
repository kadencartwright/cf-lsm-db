/**
 * The BI app's Worker: the Foldkit client build, plus /api/* forwarded to the
 * analytics stack's insights API over a service binding. The browser holds no
 * token: the Worker adds the team and the read token (reads) or write token
 * (saves, deletes) from its own environment.
 *
 *   GET    /api/schema           → GET    /analytics/v1/insights/schema?team=
 *   POST   /api/run {insight}    → POST   /analytics/v1/insights/run {team, insight}
 *   GET    /api/saved            → GET    /analytics/v1/insights/saved?team=
 *   PUT    /api/saved/<id>       → PUT    /analytics/v1/insights/saved/<id> {team, ...}
 *   DELETE /api/saved/<id>       → DELETE /analytics/v1/insights/saved/<id>?team=
 *   PUT    /api/dashboards/<id>  → PUT    /analytics/v1/dashboards/<id> {team, ...}
 *   DELETE /api/dashboards/<id>  → DELETE /analytics/v1/dashboards/<id>?team=
 */
interface Fetcher {
  fetch(request: Request): Promise<Response>;
}
interface Env {
  readonly ASSETS: Fetcher;
  readonly ANALYTICS: Fetcher;
  readonly BI_TEAM: string;
  readonly BI_READ_TOKEN: string;
  readonly BI_WRITE_TOKEN: string;
}

const ROUTES: Record<string, { target: (rest: string) => string; write: boolean }> = {
  "GET schema": { target: () => "/analytics/v1/insights/schema", write: false },
  "POST run": { target: () => "/analytics/v1/insights/run", write: false },
  "GET saved": { target: () => "/analytics/v1/insights/saved", write: false },
  "PUT saved": { target: (id) => `/analytics/v1/insights/saved/${id}`, write: true },
  "DELETE saved": { target: (id) => `/analytics/v1/insights/saved/${id}`, write: true },
  "PUT dashboards": { target: (id) => `/analytics/v1/dashboards/${id}`, write: true },
  "DELETE dashboards": { target: (id) => `/analytics/v1/dashboards/${id}`, write: true },
};

export async function forward(request: Request, env: Env): Promise<Response> {
  const url = new URL(request.url);
  const [, , resource = "", id = ""] = url.pathname.split("/");
  const route = ROUTES[`${request.method} ${resource}`];
  if (!route || (route.write && !/^[A-Za-z0-9_-]{1,64}$/.test(id))) return Response.json({ error: "NotFound" }, { status: 404 });
  const team = Number(env.BI_TEAM);
  const target = new URL(route.target(id), "http://analytics");
  let body: string | undefined;
  if (request.method === "GET" || request.method === "DELETE") target.searchParams.set("team", String(team));
  else body = JSON.stringify({ ...((await request.json().catch(() => ({}))) as object), team });
  return env.ANALYTICS.fetch(
    new Request(target, { method: request.method, body, headers: { "content-type": "application/json", authorization: `Bearer ${route.write ? env.BI_WRITE_TOKEN : env.BI_READ_TOKEN}` } }),
  );
}

export default {
  fetch(request: Request, env: Env) {
    const { pathname } = new URL(request.url);
    return pathname.startsWith("/api/") ? forward(request, env) : env.ASSETS.fetch(request);
  },
};
