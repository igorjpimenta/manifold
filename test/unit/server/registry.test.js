import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { createRouteRegistry } from "../../../server/registry.js";

const TEST_BEARER = "test-bearer-registry";
const TEST_INGEST = "test-ingest-registry";
const SAVED_BEARER = process.env.MANIFOLD_BEARER;
const SAVED_INGEST = process.env.MANIFOLD_INGEST_TOKEN;
process.env.MANIFOLD_BEARER = TEST_BEARER;
process.env.MANIFOLD_INGEST_TOKEN = TEST_INGEST;
after(() => {
  if (SAVED_BEARER === undefined) delete process.env.MANIFOLD_BEARER;
  else process.env.MANIFOLD_BEARER = SAVED_BEARER;
  if (SAVED_INGEST === undefined) delete process.env.MANIFOLD_INGEST_TOKEN;
  else process.env.MANIFOLD_INGEST_TOKEN = SAVED_INGEST;
});

// Every request carries the shared bearer unless a test opts out with
// `authorization: undefined` — auth runs before the handler, so a test that
// never mentions auth would otherwise stop at 401.
function fakeReq(url, method = "GET", headers = {}) {
  return {
    url,
    method,
    headers: { host: "127.0.0.1:44301", authorization: `Bearer ${TEST_BEARER}`, ...headers },
  };
}

function fakeRes() {
  return {
    statusCode: 200,
    headers: {},
    body: "",
    writableEnded: false,
    setHeader(k, v) { this.headers[k] = v; },
    end(body = "") { this.body = body; this.writableEnded = true; },
  };
}

describe("createRouteRegistry", () => {
  it("registers routes with exact matching by default", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/manifold/health", handler: async (req, res) => { res.end("ok"); return true; } });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/health"), res);
    assert.equal(res.body, "ok");
  });

  it("does not match an exact route on a prefix", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/manifold/runs", handler: async (req, res) => { res.end("runs"); return true; } });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/runs/abc"), res);
    assert.equal(res.statusCode, 404);
  });

  it("matches prefix routes", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({
      path: "/manifold/runs/", match: "prefix",
      handler: async (req, res) => { res.end(req.url); return true; },
    });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/runs/abc"), res);
    assert.equal(res.body, "/manifold/runs/abc");
  });

  it("answers 404 JSON when nothing matches", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    const res = fakeRes();
    await registry.handle(fakeReq("/nope"), res);
    assert.equal(res.statusCode, 404);
    assert.match(res.body, /not found/);
  });

  it("turns a throwing handler into a 500 instead of a dead socket", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/boom", handler: async () => { throw new Error("kaput"); } });
    const res = fakeRes();
    await registry.handle(fakeReq("/boom"), res);
    assert.equal(res.statusCode, 500);
    assert.match(res.body, /kaput/);
  });

  it("ends the response when a handler returns without ending it", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/empty", handler: async () => undefined });
    const res = fakeRes();
    await registry.handle(fakeReq("/empty"), res);
    assert.equal(res.writableEnded, true);
  });

  it("refuses a non-local Host before the route table (DNS rebinding)", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/manifold/start", handler: async (req, res) => { res.end("started"); return true; } });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/start", "POST", { host: "attacker.example:44301" }), res);
    assert.equal(res.statusCode, 403);
    assert.match(res.body, /non-local/);
    assert.equal(res.body.includes("started"), false);
  });

  it("refuses a missing Host", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    const res = fakeRes();
    await registry.handle({ url: "/manifold/health", method: "GET", headers: {} }, res);
    assert.equal(res.statusCode, 403);
  });

  it("refuses a local Host with a foreign Origin", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/manifold/start", handler: async (req, res) => { res.end("started"); return true; } });
    const res = fakeRes();
    await registry.handle(
      fakeReq("/manifold/start", "POST", { host: "127.0.0.1:44301", origin: "http://attacker.example" }),
      res,
    );
    assert.equal(res.statusCode, 403);
  });

  it("accepts a local Origin alongside a local Host", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path: "/manifold/health", handler: async (req, res) => { res.end("ok"); return true; } });
    const res = fakeRes();
    await registry.handle(
      fakeReq("/manifold/health", "GET", { host: "127.0.0.1:44301", origin: "http://localhost:44300" }),
      res,
    );
    assert.equal(res.body, "ok");
  });

  it("accepts the bound host when it is an explicit LAN address", async () => {
    const registry = createRouteRegistry({ logger: { warn() {} }, boundHost: "192.168.1.10" });
    registry.registerHttpRoute({ path: "/manifold/health", handler: async (req, res) => { res.end("ok"); return true; } });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/health", "GET", { host: "192.168.1.10:44301" }), res);
    assert.equal(res.body, "ok");
  });
});

describe("createRouteRegistry — auth", () => {
  function registryWith(path, handler, auth) {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    registry.registerHttpRoute({ path, ...(auth ? { auth } : {}), handler });
    return registry;
  }

  it("refuses a request without the bearer before the handler runs", async () => {
    let ran = false;
    const registry = registryWith("/manifold/thing", async (req, res) => { ran = true; res.end("ok"); return true; });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/thing", "POST", { authorization: undefined }), res);
    assert.equal(res.statusCode, 401);
    assert.deepEqual(JSON.parse(res.body), { error: "unauthorized", reason: "no-bearer" });
    assert.equal(ran, false, "the handler must not run for an unauthenticated request");
  });

  it("refuses a wrong bearer", async () => {
    const registry = registryWith("/manifold/thing", async (req, res) => { res.end("ok"); return true; });
    const res = fakeRes();
    await registry.handle(fakeReq("/manifold/thing", "GET", { authorization: "Bearer not-the-secret" }), res);
    assert.equal(res.statusCode, 401);
    assert.equal(JSON.parse(res.body).reason, "no-match");
  });

  it("auth: \"ingest\" is checked against MANIFOLD_INGEST_TOKEN, not the shared bearer", async () => {
    const registry = registryWith("/manifold/telemetry/event", async (req, res) => { res.end("ingested"); return true; }, "ingest");
    const denied = fakeRes();
    await registry.handle(fakeReq("/manifold/telemetry/event", "POST"), denied);
    assert.equal(denied.statusCode, 401);
    assert.equal(denied.body.includes("ingested"), false);

    const allowed = fakeRes();
    await registry.handle(
      fakeReq("/manifold/telemetry/event", "POST", { authorization: `Bearer ${TEST_INGEST}` }), allowed);
    assert.equal(allowed.body, "ingested");
  });

  it("fails closed when the route's secret is unset", async () => {
    const saved = process.env.MANIFOLD_INGEST_TOKEN;
    delete process.env.MANIFOLD_INGEST_TOKEN;
    try {
      const registry = registryWith("/manifold/telemetry/event", async (req, res) => { res.end("ingested"); return true; }, "ingest");
      const res = fakeRes();
      await registry.handle(fakeReq("/manifold/telemetry/event", "POST", { authorization: `Bearer ${TEST_INGEST}` }), res);
      assert.equal(res.statusCode, 401);
      assert.equal(JSON.parse(res.body).reason, "no-secret");
    } finally {
      if (saved === undefined) delete process.env.MANIFOLD_INGEST_TOKEN;
      else process.env.MANIFOLD_INGEST_TOKEN = saved;
    }
  });

  it("refuses an unsupported auth value at registration, so a typo cannot leave a route public", () => {
    const registry = createRouteRegistry({ logger: { warn() {} } });
    for (const auth of ["gateway", "publik", ""]) {
      assert.throws(
        () => registry.registerHttpRoute({ path: "/manifold/x", auth, handler: async () => true }),
        new RegExp(`unsupported auth "${auth === "" ? "" : auth}"`),
        `auth "${auth}" must be rejected`,
      );
    }
    assert.equal(registry.routes.length, 0);
  });
});
