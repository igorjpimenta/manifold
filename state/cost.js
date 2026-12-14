// Cost aggregation over runtime.sqlite::cost_by_call (one row per LLM call).
// The path mirrors telemetry/store.js's DEFAULT_DB_PATH — if telemetry moves
// its file, update both.

import { existsSync } from "node:fs";
import { getSharedDb, resolveStorePaths } from "./db.js";

function defaultDbPath() {
  return resolveStorePaths().runtimeDb;
}

function getClient(dbPath) {
  return getSharedDb(dbPath, { readonly: true });
}

export async function costForAllPipelines(runs, { sinceMs = null, _dbPath = null } = {}) {
  const untilMs = sinceMs ? Date.now() : null;

  const empty = { sinceMs, untilMs, pipelines: [], total: { spend: 0, runs: 0, succeeded: 0, costPerSuccess: null } };
  if (!runs || runs.length === 0) return empty;

  const flowToPipeline = new Map();
  for (const r of runs) {
    if (!r.flowId) continue;
    const pid = r.pipelineId ?? r.stateJson?.pipelineId ?? "";
    if (!pid) continue;
    flowToPipeline.set(r.flowId, pid);
  }

  const flowIds = [...flowToPipeline.keys()];
  if (flowIds.length === 0) return empty;

  const dbPath = _dbPath ?? defaultDbPath();
  if (!existsSync(dbPath)) {
    // DB absent: entries still come from the run list, all zero cost.
    return _aggregateFromRunsOnly(runs, flowToPipeline, sinceMs, untilMs);
  }

  const { client } = await getClient(dbPath);
  const placeholders = flowIds.map(() => "?").join(",");
  const conditions = [`flow_id IN (${placeholders})`];
  const args = [...flowIds];
  if (sinceMs != null) { conditions.push("ts >= ?"); args.push(sinceMs); }
  if (untilMs != null) { conditions.push("ts <= ?"); args.push(untilMs); }
  const where = conditions.join(" AND ");

  const { rows } = await client.execute({
    sql: `
      SELECT flow_id, SUM(cost_total) AS flow_total
      FROM cost_by_call
      WHERE ${where}
      GROUP BY flow_id
    `,
    args,
  });

  const dbFlowCost = new Map();
  for (const row of rows) {
    dbFlowCost.set(row.flow_id, row.flow_total ?? 0);
  }

  return _buildPipelineResult(runs, flowToPipeline, dbFlowCost, sinceMs, untilMs);
}

// DB had no cost rows: every entry still appears, with zero cost.
function _aggregateFromRunsOnly(runs, flowToPipeline, sinceMs, untilMs) {
  const dbFlowCost = new Map();
  return _buildPipelineResult(runs, flowToPipeline, dbFlowCost, sinceMs, untilMs);
}

function _buildPipelineResult(runs, flowToPipeline, dbFlowCost, sinceMs, untilMs) {
  const todayStart = (() => {
    const d = new Date();
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  })();

  const byPipeline = new Map();

  for (const r of runs) {
    if (!r.flowId) continue;
    const pid = flowToPipeline.get(r.flowId);
    if (!pid) continue;

    const startedInWindow = sinceMs == null || (r.createdAt ?? 0) >= sinceMs;
    const workedInWindow = (dbFlowCost.get(r.flowId) ?? 0) > 0;
    if (sinceMs != null && !startedInWindow && !workedInWindow) continue;

    const runCost = dbFlowCost.get(r.flowId) ?? 0;
    const isToday = (r.updatedAt ?? 0) >= todayStart;

    const acc = byPipeline.get(pid) ?? {
      pipelineId: pid, total: 0, runCount: 0,
      succeeded: 0, succeededToday: 0, failedToday: 0, costToday: 0,
    };
    acc.total    += runCost;
    acc.runCount += 1;
    if (r.status === "succeeded") {
      acc.succeeded++;
      if (isToday) acc.succeededToday++;
    }
    if (r.status === "failed" && isToday) acc.failedToday++;
    if (isToday) acc.costToday += runCost;
    byPipeline.set(pid, acc);
  }

  const pipelines = Array.from(byPipeline.values()).map((acc) => ({
    pipelineId: acc.pipelineId,
    total: acc.total,
    runCount: acc.runCount,
    succeededToday: acc.succeededToday,
    failedToday: acc.failedToday,
    costToday: acc.costToday,
  }));
  pipelines.sort((a, b) => b.total - a.total);

  const totalSpend = pipelines.reduce((s, p) => s + p.total, 0);
  const totalRuns = pipelines.reduce((s, p) => s + p.runCount, 0);
  let allSucceeded = 0;
  for (const acc of byPipeline.values()) allSucceeded += acc.succeeded;

  return {
    sinceMs,
    untilMs,
    pipelines,
    total: {
      spend: totalSpend,
      runs: totalRuns,
      succeeded: allSucceeded,
      costPerSuccess: allSucceeded > 0 ? totalSpend / allSucceeded : null,
    },
  };
}
