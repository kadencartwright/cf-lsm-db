/**
 * The storefront Worker: the Foldkit client build, plus `/api` forwarded to the
 * shop API Worker over a service binding (one origin for both, so the browser
 * never makes a cross-origin call).
 */
interface Fetcher {
  fetch(request: Request): Promise<Response>;
}

export default {
  fetch(request: Request, env: { readonly ASSETS: Fetcher; readonly SHOP_API: Fetcher }) {
    const { pathname } = new URL(request.url);
    return pathname === "/api" || pathname.startsWith("/api/") ? env.SHOP_API.fetch(request) : env.ASSETS.fetch(request);
  },
};
