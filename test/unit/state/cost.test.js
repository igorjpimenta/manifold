import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import os from "node:os";
import { randomUUID } from "node:crypto";
import { mkdirSync } from "node:fs";
import { createClient } from "@libsql/client";


const TEST_HOME = path.join(os.tmpdir(), `gf-cost-${randomUUID()}`);
const TEST_OPS_DIR = path.join(TEST_HOME, ".openclaw");
const LINEAGE_DB_PATH = path.join(TEST_OPS_DIR, "ops.sqlite");

mkdirSync(TEST_OPS_DIR, { recursive: true });

import { mock } from "node:test";
await mock.module("node:os", {
  exports: {
    default: { ...os, homedir: () => TEST_HOME },
    homedir: () => TEST_HOME,
    tmpdir: os.tmpdir.bind(os),
    platform: os.platform.bind(os),
    EOL: os.EOL,
  },
});

const { costForAllPipelines } = await import("../../../state/cost.js");


describe("DB absent — graceful empty returns", () => {
  test("costForAllPipelines returns zero-spend pipeline entry when DB file is missing", async () => {
    const flowId = randomUUID();
    const runs = [makeRunRaw({ flowId, pipelineId: "all_absent" })];
    const r = await costForAllPipelines(runs);
    const p = r.pipelines.find((x) => x.pipelineId === "all_absent");
    assert.ok(p, "pipeline entry should exist even when DB is absent");
    assert.equal(p.total, 0);
    assert.equal(r.total.spend, 0);
  });
});


const SCHEMA = `
  CREATE TABLE IF NOT EXISTS cost_by_call (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id         TEXT,
    model              TEXT,
    agent_id           TEXT,
    node_id            TEXT,
    item_key           TEXT,
    input_tokens       INTEGER DEFAULT 0,
    output_tokens      INTEGER DEFAULT 0,
    cache_read_tokens  INTEGER DEFAULT 0,
    cache_write_tokens INTEGER DEFAULT 0,
    cost_total         REAL    DEFAULT 0,
    ts                 INTEGER NOT NULL,
    flow_id            TEXT
  );
  CREATE INDEX IF NOT EXISTS idx_cbc_flow ON cost_by_call (flow_id);
  CREATE INDEX IF NOT EXISTS idx_cbc_ts   ON cost_by_call (ts);
`;

let _client = null;
function getClient() {
  if (!_client) {
    _client = createClient({ url: `file:${LINEAGE_DB_PATH}` });
  }
  return _client;
}

before(async () => {
  const c = getClient();
  await c.execute(SCHEMA);
});

after(() => {
  _client?.close();
  _client = null;
});


async function insertRow({
  flowId = randomUUID(),
  sessionId = randomUUID(),
  model = "claude-haiku-4-5",
  agentId = "agent-1",
  nodeId = "node-1",
  itemKey = null,
  inputTokens = 100,
  outputTokens = 50,
  cacheReadTokens = 0,
  cacheWriteTokens = 0,
  costTotal = 0.001,
  tsOffset = 0,
} = {}) {
  await getClient().execute({
    sql: `
      INSERT INTO cost_by_call
        (session_id, model, agent_id, node_id, item_key,
         input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
         cost_total, ts, flow_id)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `,
    args: [
      sessionId, model, agentId, nodeId, itemKey,
      inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens,
      costTotal, Date.now() + tsOffset, flowId,
    ],
  });
  return flowId;
}

function makeRunRaw({
  flowId = randomUUID(),
  pipelineId = "test_pipeline",
  status = "succeeded",
  createdAt = Date.now() - 3_600_000,
  updatedAt = Date.now() - 1_800_000,
} = {}) {
  return {
    flowId,
    controllerId: `manifold:${pipelineId}`,
    status,
    createdAt,
    updatedAt,
    stateJson: { pipelineId },
  };
}

const DB = { _dbPath: LINEAGE_DB_PATH };


describe("costForAllPipelines — empty / null input", () => {
  test("returns empty struct when runs is null", async () => {
    const r = await costForAllPipelines(null);
    assert.deepEqual(r.pipelines, []);
    assert.equal(r.total.spend,    0);
    assert.equal(r.total.runs,     0);
    assert.equal(r.total.succeeded, 0);
    assert.equal(r.total.costPerSuccess, null);
  });

  test("returns empty struct when runs is []", async () => {
    const r = await costForAllPipelines([]);
    assert.deepEqual(r.pipelines, []);
  });

  test("returns empty when no runs have a resolvable pipelineId", async () => {
    const runs = [{ flowId: randomUUID(), controllerId: null, stateJson: {} }];
    const r = await costForAllPipelines(runs, DB);
    assert.deepEqual(r.pipelines, []);
  });

  test("skips runs with no flowId", async () => {
    const runs = [{ controllerId: "manifold:x", stateJson: { pipelineId: "x" } }];
    const r = await costForAllPipelines(runs, DB);
    assert.deepEqual(r.pipelines, []);
  });
});

describe("costForAllPipelines — aggregation", () => {
  test("groups runs by pipeline and sums their cost", async () => {
    const [fA, fB, fC] = [randomUUID(), randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 1.0 });
    await insertRow({ flowId: fB, costTotal: 2.0 });
    await insertRow({ flowId: fC, costTotal: 3.0 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_grp_x" }),
      makeRunRaw({ flowId: fB, pipelineId: "all_grp_x" }),
      makeRunRaw({ flowId: fC, pipelineId: "all_grp_y" }),
    ];
    const r = await costForAllPipelines(runs, DB);
    const px = r.pipelines.find((p) => p.pipelineId === "all_grp_x");
    const py = r.pipelines.find((p) => p.pipelineId === "all_grp_y");
    assert.ok(px, "all_grp_x missing");
    assert.ok(py, "all_grp_y missing");
    assert.ok(Math.abs(px.total - 3.0) < 1e-9);
    assert.ok(Math.abs(py.total - 3.0) < 1e-9);
    assert.equal(px.runCount, 2);
    assert.equal(py.runCount, 1);
  });

  test("pipelines are sorted by total descending", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 1.0 });
    await insertRow({ flowId: fB, costTotal: 5.0 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_sort_low" }),
      makeRunRaw({ flowId: fB, pipelineId: "all_sort_high" }),
    ];
    const r = await costForAllPipelines(runs, DB);
    const idxHigh = r.pipelines.findIndex((p) => p.pipelineId === "all_sort_high");
    const idxLow  = r.pipelines.findIndex((p) => p.pipelineId === "all_sort_low");
    assert.ok(idxHigh < idxLow, "high-cost pipeline should come before low-cost");
  });
});

describe("costForAllPipelines — total aggregate fields", () => {
  test("total.succeeded counts only succeeded runs", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 0.1 });
    await insertRow({ flowId: fB, costTotal: 0.1 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_succ", status: "succeeded" }),
      makeRunRaw({ flowId: fB, pipelineId: "all_succ", status: "failed" }),
    ];
    const r = await costForAllPipelines(runs, DB);
    assert.equal(r.total.succeeded, 1);
  });

  test("total.costPerSuccess = spend / succeeded", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 4.0 });
    await insertRow({ flowId: fB, costTotal: 6.0 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_cps", status: "succeeded" }),
      makeRunRaw({ flowId: fB, pipelineId: "all_cps", status: "succeeded" }),
    ];
    const r = await costForAllPipelines(runs, DB);
    assert.ok(Math.abs(r.total.costPerSuccess - 5.0) < 1e-9);
  });

  test("total.costPerSuccess is null when succeeded = 0", async () => {
    const flowId = randomUUID();
    await insertRow({ flowId, costTotal: 1.0 });
    const r = await costForAllPipelines([makeRunRaw({ flowId, pipelineId: "all_cps_null", status: "failed" })], DB);
    assert.equal(r.total.costPerSuccess, null);
  });
});

describe("costForAllPipelines — succeededToday / failedToday / costToday", () => {
  const todayStart = (() => {
    const d = new Date();
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  })();

  test("succeededToday counts succeeded runs with updatedAt >= today UTC midnight", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 0.1 });
    await insertRow({ flowId: fB, costTotal: 0.1 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_succ_today", status: "succeeded", updatedAt: todayStart + 1_000 }),
      makeRunRaw({ flowId: fB, pipelineId: "all_succ_today", status: "succeeded", updatedAt: todayStart - 1_000 }),
    ];
    const p = (await costForAllPipelines(runs, DB)).pipelines.find((x) => x.pipelineId === "all_succ_today");
    assert.equal(p.succeededToday, 1);
  });

  test("failedToday counts failed runs with updatedAt >= today UTC midnight", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 0.1 });
    await insertRow({ flowId: fB, costTotal: 0.1 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_fail_today", status: "failed", updatedAt: todayStart + 1_000 }),
      makeRunRaw({ flowId: fB, pipelineId: "all_fail_today", status: "failed", updatedAt: todayStart - 1_000 }),
    ];
    const p = (await costForAllPipelines(runs, DB)).pipelines.find((x) => x.pipelineId === "all_fail_today");
    assert.equal(p.failedToday, 1);
  });

  test("costToday sums cost for runs with updatedAt >= today UTC midnight", async () => {
    const [fA, fB] = [randomUUID(), randomUUID()];
    await insertRow({ flowId: fA, costTotal: 3.0 });
    await insertRow({ flowId: fB, costTotal: 5.0 });
    const runs = [
      makeRunRaw({ flowId: fA, pipelineId: "all_cost_today", updatedAt: todayStart + 1_000 }),
      makeRunRaw({ flowId: fB, pipelineId: "all_cost_today", updatedAt: todayStart - 1_000 }),
    ];
    const p = (await costForAllPipelines(runs, DB)).pipelines.find((x) => x.pipelineId === "all_cost_today");
    assert.ok(Math.abs(p.costToday - 3.0) < 1e-9, `expected 3.0, got ${p.costToday}`);
  });
});

describe("costForAllPipelines — active-in-window gate (sinceMs)", () => {
  test("without sinceMs all runs are included regardless of createdAt", async () => {
    const flowId = randomUUID();
    const runs = [makeRunRaw({ flowId, pipelineId: "all_gate_none" })];
    const p = (await costForAllPipelines(runs, DB)).pipelines.find((x) => x.pipelineId === "all_gate_none");
    assert.ok(p, "run should be included when sinceMs is null");
  });

  test("with sinceMs: excludes runs created before window with no DB cost", async () => {
    const flowId = randomUUID();
    const sinceMs = Date.now() - 5_000;
    const runs = [makeRunRaw({ flowId, pipelineId: "all_gate_out", createdAt: sinceMs - 60_000 })];
    const p = (await costForAllPipelines(runs, { sinceMs, _dbPath: LINEAGE_DB_PATH })).pipelines.find((x) => x.pipelineId === "all_gate_out");
    assert.equal(p, undefined, "run outside window with no DB cost should be excluded");
  });

  test("with sinceMs: includes a run created before window if it has DB cost in window", async () => {
    const flowId = randomUUID();
    await insertRow({ flowId, costTotal: 2.0, tsOffset: -1_000 });
    const sinceMs = Date.now() - 10_000;
    const runs = [makeRunRaw({ flowId, pipelineId: "all_gate_in", createdAt: sinceMs - 60_000 })];
    const p = (await costForAllPipelines(runs, { sinceMs, _dbPath: LINEAGE_DB_PATH })).pipelines.find((x) => x.pipelineId === "all_gate_in");
    assert.ok(p, "run with DB cost in window should be included even if createdAt < sinceMs");
    assert.ok(Math.abs(p.total - 2.0) < 1e-9);
  });

  test("with sinceMs: includes a run created inside window even with no DB cost", async () => {
    const flowId = randomUUID();
    const sinceMs = Date.now() - 60_000;
    const runs = [makeRunRaw({ flowId, pipelineId: "all_gate_created", createdAt: sinceMs + 1_000 })];
    const p = (await costForAllPipelines(runs, { sinceMs, _dbPath: LINEAGE_DB_PATH })).pipelines.find((x) => x.pipelineId === "all_gate_created");
    assert.ok(p, "run created in window should be included even with zero DB cost");
  });
});
