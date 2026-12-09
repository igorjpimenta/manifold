// `manifold serve`: the core application as its own process. Harness-specific
// wiring arrives via env: turns to MANIFOLD_TURN_URL, dispatch session ids to
// MANIFOLD_SESSION_URL (the adapter mints them; core cannot know a harness's
// id format), discuss ids minted locally. Loopback only by default;
// MANIFOLD_BEARER required.

import http from "node:http";
import { createRouteRegistry } from "./registry.js";
import { createManifoldApp, DEFAULT_DASHBOARD_HOST, DEFAULT_DASHBOARD_PORT } from "./app.js";
import { createPipelineDirsStore } from "../state/pipeline-dirs.js";
import { resolveStorePaths } from "../state/paths.js";

export const DEFAULT_API_PORT = 44301;
export const DEFAULT_API_HOST = "127.0.0.1";

function createLogger(prefix) {
  const line = (level, msg) => {
    const text = `[${prefix}] ${msg}`;
    if (level === "info") console.log(text);
    else console.error(text);
  };
  return {
    info: (msg) => line("info", msg),
    warn: (msg) => line("warn", msg),
    error: (msg) => line("error", msg),
    debug: (msg) => line("debug", msg),
  };
}

// Deterministic discuss thread ids — same flow/gate/item always maps to
// the same thread.
export function localSessions() {
  return {
    newDiscussSessionId({ agentId, flowId, gateNodeId, itemId }) {
      return `manifold:discuss:${flowId}:${gateNodeId ?? "flow"}:${itemId ?? "0"}:${agentId ?? "agent"}`;
    },
    // No harness model table: the caller's modelOverride wins, else default.
    async resolveDiscussModel({ modelOverride } = {}) {
      return { primarySpec: modelOverride ?? "", chain: [] };
    },
    async resolveAgentEffectiveModelPrimary() { return null; },
    isProviderCooldown() { return false; },
  };
}

export function createHostSessions({ sessionUrl = null, modelUrl = null, token = null, fetchImpl } = {}) {
  const sessions = localSessions();
  if (sessionUrl) sessions.newNodeSessionId = createHttpSessionId({ url: sessionUrl, token, fetchImpl });
  if (modelUrl) sessions.resolveDiscussModel = createHttpDiscussModel({ url: modelUrl, token, fetchImpl });
  return sessions;
}

export function createHttpRunTurn({ url, token, timeoutMs = 600_000, logger, fetchImpl = globalThis.fetch }) {
  return async (args) => {
    if (!url) {
      throw new Error("manifold: agent turn requested but MANIFOLD_TURN_URL is unset (agent nodes need a harness)");
    }
    const res = await fetchImpl(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify(args),
      signal: AbortSignal.timeout(timeoutMs),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok || payload?.ok === false) {
      const detail = payload?.error ?? `HTTP ${res.status}`;
      logger?.warn?.(`manifold: agent turn failed: ${detail}`);
      throw new Error(`manifold: agent turn failed: ${detail}`);
    }
    return { text: payload.text ?? "", runId: payload.runId ?? null, usage: payload.usage ?? null, toolResult: payload.toolResult ?? null };
  };
}

// POST to the adapter's model bridge (same per-boot token as the turn and
// session bridges) and pass its answer through verbatim. Harness model and
// cooldown state cross the process boundary here, never in-process.
export function createHttpDiscussModel({ url, token, timeoutMs = 5_000, fetchImpl = globalThis.fetch } = {}) {
  return async function resolveDiscussModel({ agentId, modelOverride } = {}) {
    const res = await fetchImpl(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({ agentId, modelOverride: modelOverride ?? null }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok || payload?.ok === false) {
      const detail = payload?.error ?? `HTTP ${res.status}`;
      throw new Error(`manifold: harness model bridge failed for agent "${agentId}": ${detail}`);
    }
    return {
      primarySpec: payload.primarySpec ?? "",
      chain: Array.isArray(payload.chain) ? payload.chain : [],
      cooldownProviders: Array.isArray(payload.cooldownProviders) ? payload.cooldownProviders : [],
    };
  };
}

// POST to the adapter's bridge (same per-boot token as the turn bridge) and
// pass its answer through verbatim. A bridge that answers nothing is an
// error, not a cue to fall back on an id this process would have to invent.
export function createHttpSessionId({ url, token, timeoutMs = 5_000, fetchImpl = globalThis.fetch } = {}) {
  return async function newNodeSessionId({ agentId, flowId, nodeId }) {
    const res = await fetchImpl(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({ agentId, flowId, nodeId }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok || typeof payload?.session !== "string" || !payload.session) {
      const detail = payload?.error ?? `HTTP ${res.status}`;
      throw new Error(`manifold: harness session bridge gave no session for node "${nodeId}": ${detail}`);
    }
    return payload.session;
  };
}

export function resolveServeConfig({ env = process.env } = {}) {
  const storePaths = resolveStorePaths({ env });
  const pipelineDirsStore = createPipelineDirsStore({ dbPath: storePaths.runtimeDb, logger: createLogger("manifold") });
  let pipelinesDir = env.MANIFOLD_PIPELINES_DIR ?? null;
  if (!pipelinesDir) {
    pipelinesDir = pipelineDirsStore.resolveDir({
      harness: env.MANIFOLD_HARNESS ?? null,
      env,
      dataDir: storePaths.dataDir,
      configDir: null,
    }).dir;
  }
  return {
    storePaths,
    config: {
      pipelinesDir,
      ownerSessionKey: env.MANIFOLD_OWNER_SESSION_KEY || undefined,
      dashboardEnabled: env.MANIFOLD_DASHBOARD_ENABLED !== "false",
      dashboardPort: Number(env.MANIFOLD_DASHBOARD_PORT) || DEFAULT_DASHBOARD_PORT,
      dashboardHost: env.MANIFOLD_DASHBOARD_HOST || DEFAULT_DASHBOARD_HOST,
      globalConcurrency: Number(env.MANIFOLD_GLOBAL_CONCURRENCY) || undefined,
    },
    apiPort: Number(env.MANIFOLD_API_PORT) || DEFAULT_API_PORT,
    apiHost: env.MANIFOLD_API_HOST || DEFAULT_API_HOST,
    turnUrl: env.MANIFOLD_TURN_URL || null,
    sessionUrl: env.MANIFOLD_SESSION_URL || null,
    modelUrl: env.MANIFOLD_MODEL_URL || null,
    turnToken: env.MANIFOLD_TURN_TOKEN || null,
    bearer: env.MANIFOLD_BEARER || null,
  };
}

export async function serve({ env = process.env, logger: injectedLogger = null } = {}) {
  const cfg = resolveServeConfig({ env });
  const logger = injectedLogger ?? createLogger("manifold");

  // Refuse at boot: every operator route fails closed on an unset bearer, so
  // serving without one yields a listener that rejects everything —
  // indistinguishable from a bad client token, and silent about the real
  // cause.
  if (!cfg.bearer) {
    throw new Error("manifold serve: MANIFOLD_BEARER is required — operator routes fail closed without it");
  }

  const registry = createRouteRegistry({ logger, boundHost: cfg.apiHost });
  const host = {
    logger,
    registerHttpRoute: registry.registerHttpRoute,
    runTurn: createHttpRunTurn({ url: cfg.turnUrl, token: cfg.turnToken, logger }),
    // A harness that advertises a session bridge mints dispatch ids; without
    // one, agent nodes must declare their own session or the dispatch refuses.
    sessions: createHostSessions({ sessionUrl: cfg.sessionUrl, modelUrl: cfg.modelUrl, token: cfg.turnToken }),
    getBroadcast: () => null,
  };

  const app = createManifoldApp({ host, config: cfg.config });
  const server = http.createServer((req, res) => registry.handle(req, res));

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(cfg.apiPort, cfg.apiHost, resolve);
  });
  logger.info(`manifold serve: api on http://${cfg.apiHost}:${cfg.apiPort} (${registry.routes.length} route(s))`);

  await app.start({ logger });
  logger.info("manifold serve: ready");

  let stopping = false;
  const shutdown = async (signal) => {
    if (stopping) return;
    stopping = true;
    logger.info(`manifold serve: ${signal}, stopping`);
    await app.stop({ logger }).catch(() => {});
    await new Promise((resolve) => server.close(resolve));
    process.exit(0);
  };
  process.once("SIGINT", () => { shutdown("SIGINT"); });
  process.once("SIGTERM", () => { shutdown("SIGTERM"); });

  return { app, registry, server, cfg, shutdown };
}
