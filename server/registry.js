// The HTTP route registry the route modules already speak: route modules
// call `api.registerHttpRoute({ path, auth, match, handler })` where
// handler(req, res) ends the response and returns true — the same method
// the gateway supplies, so `manifold serve` mounts identical handlers.
// `auth` names the bearer secret the request must carry and is enforced
// here, before the handler; an unsupported value fails registration, so a
// typo can never leave a route public. Host/Origin is checked first, once,
// ahead of the route table — the bearer check cannot see a rebinding
// attempt that never reaches it (see local-request.js).

import { authorizeBearerRequest, sendUnauthorized } from "../routes/bearer-auth.js";
import { isLocalRequest } from "./local-request.js";

// One route secret: the operator bearer, which authorizeBearerRequest reads
// per request (so a rotated secret applies without a restart) and fails closed
// on when unset. `auth` is the field the gateway's registry reads too, so it
// stays in the spec — but core accepts only "plugin" and rejects anything else
// at registration, so a typo can never leave a route public.
const SUPPORTED_AUTH = "plugin";

export function createRouteRegistry({ logger = console, boundHost = null } = {}) {
  const routes = [];

  function registerHttpRoute(spec) {
    if (!spec?.path || typeof spec.handler !== "function") {
      throw new Error("registerHttpRoute: path and handler are required");
    }
    const route = { auth: "plugin", match: "exact", ...spec };
    if (route.auth !== SUPPORTED_AUTH) {
      throw new Error(`registerHttpRoute: unsupported auth "${route.auth}" for ${route.path}`);
    }
    routes.push(route);
  }

  function find(pathname) {
    for (const route of routes) {
      if (route.match === "prefix" ? pathname.startsWith(route.path) : pathname === route.path) {
        return route;
      }
    }
    return null;
  }

  async function handle(req, res) {
    if (!isLocalRequest(req, { boundHost })) {
      res.statusCode = 403;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ error: "forbidden", reason: "non-local host or origin" }));
      return;
    }
    const url = new URL(req.url, `http://${req.headers.host ?? "127.0.0.1"}`);
    const route = find(url.pathname);
    if (!route) {
      res.statusCode = 404;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ error: "not found", path: url.pathname }));
      return;
    }
    try {
      const authz = authorizeBearerRequest(req, { logger });
      if (!authz.ok) { sendUnauthorized(res, authz.reason); return; }
      const handled = await route.handler(req, res);
      if (handled !== true && !res.writableEnded) res.end();
    } catch (err) {
      logger?.warn?.(`manifold api: handler error on ${url.pathname}: ${err?.message ?? err}`);
      if (!res.writableEnded) {
        res.statusCode = 500;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ error: "internal", message: err?.message ?? String(err) }));
      }
    }
  }

  return { registerHttpRoute, routes, find, handle };
}
