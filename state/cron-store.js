// cron-store.js — native schedule declarations + per-window tick ledger
// (runtime.sqlite). A job is (pipeline, name); the tick ledger's
// UNIQUE(job_id, scheduled_at) is the double-fire guard — claiming a window
// is one INSERT OR IGNORE, so the winner is whoever's row lands first and
// every later claim for that window is a no-op, crash or no crash.

import { mkdirSync } from "node:fs";
import { eq, and, lte, desc } from "drizzle-orm";
import { getSharedDb, withSharedWrite, resolveStorePaths } from "./db.js";
import { cronJobs, cronTicks, pipelines } from "./schema.js";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { migrateDatabase, RUNTIME_MIGRATIONS_FOLDER } from "./migrate.js";

function defaultDbPath() {
  return resolveStorePaths().runtimeDb;
}

const VALID_CATCHUP = new Set(["skip", "once"]);

export async function createCronStore({ dbPath = defaultDbPath(), logger } = {}) {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  let db, client;
  try {
    await migrateDatabase({ dbPath, migrationsFolder: RUNTIME_MIGRATIONS_FOLDER });
    ({ db, client } = await getSharedDb(dbPath));
  } catch (err) {
    logger?.warn?.(`manifold cron-store: failed to open DB: ${err?.message ?? err}`);
    // No-op shim so callers don't need to null-check.
    return {
      async upsertJob() { return null; },
      async getJob() { return null; },
      async listJobs() { return []; },
      async listDue() { return []; },
      async setEnabled() { return null; },
      async setNextRun() {},
      async deleteJob() {},
      async claimTick() { return false; },
      async markTick() {},
      async listTicks() { return []; },
      close() {},
    };
  }

  function toRow(r) {
    if (!r) return null;
    let args = {};
    try { args = JSON.parse(r.argsJson ?? "{}") ?? {}; } catch { args = {}; }
    return {
      id: r.id, pipelineId: r.pipelineId, name: r.name,
      cronExpr: r.cronExpr, timezone: r.timezone,
      enabled: r.enabled === 1, args,
      catchupPolicy: r.catchupPolicy, missGraceS: r.missGraceS,
      nextRunAt: r.nextRunAt ?? null,
      lastTickAt: r.lastTickAt ?? null, lastStatus: r.lastStatus ?? null,
      createdAt: r.createdAt, updatedAt: r.updatedAt,
    };
  }

  // Insert-or-update on (pipeline_id, name): re-declaring a job updates
  // its expression in place and keeps its id, so in-flight ticks and
  // lineage stay joined to the same row.
  async function upsertJob({ pipelineId, name, cronExpr, timezone = "UTC", enabled = true, args = {}, catchupPolicy = "skip", missGraceS = 300 } = {}) {
    if (!pipelineId || !name || !cronExpr) return null;
    if (!VALID_CATCHUP.has(catchupPolicy)) return null;
    const now = Date.now();
    const values = {
      pipelineId, name, cronExpr, timezone,
      enabled: enabled ? 1 : 0,
      argsJson: JSON.stringify(args ?? {}),
      catchupPolicy, missGraceS, updatedAt: now,
    };
    try {
      return await withSharedWrite(dbPath, async () => {
        // Parent row first: pipelines is registry-owned, so a stub keeps
        // the FK honest without claiming registry semantics (run-store
        // does the same for flow_runs).
        await db.insert(pipelines).values({
          id: pipelineId, name: pipelineId, createdAt: now, updatedAt: now,
        }).onConflictDoNothing();
        const existing = await db.select().from(cronJobs)
          .where(and(eq(cronJobs.pipelineId, pipelineId), eq(cronJobs.name, name)))
          .limit(1);
        if (existing.length) {
          await db.update(cronJobs).set(values).where(eq(cronJobs.id, existing[0].id));
          const [row] = await db.select().from(cronJobs).where(eq(cronJobs.id, existing[0].id)).limit(1);
          return toRow(row);
        }
        const id = randomUUID();
        await db.insert(cronJobs).values({ id, ...values, nextRunAt: null, lastTickAt: null, lastStatus: null, createdAt: now });
        const [row] = await db.select().from(cronJobs).where(eq(cronJobs.id, id)).limit(1);
        return toRow(row);
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: upsertJob failed: ${err?.message ?? err}`);
      return null;
    }
  }

  async function getJob(id) {
    if (!id) return null;
    try {
      const [row] = await db.select().from(cronJobs).where(eq(cronJobs.id, id)).limit(1);
      return toRow(row ?? null);
    } catch {
      return null;
    }
  }

  async function listJobs({ enabledOnly = false } = {}) {
    try {
      const rows = enabledOnly
        ? await db.select().from(cronJobs).where(eq(cronJobs.enabled, 1))
        : await db.select().from(cronJobs);
      return rows.map(toRow);
    } catch {
      return [];
    }
  }

  // Jobs the tick loop must look at: enabled with a computed next run at
  // or before now. Jobs with no nextRunAt yet are due immediately so the
  // loop computes their first window instead of stranding them.
  async function listDue(now = Date.now()) {
    try {
      const rows = await db.select().from(cronJobs).where(eq(cronJobs.enabled, 1));
      return rows
        .filter((r) => r.nextRunAt == null || r.nextRunAt <= now)
        .map(toRow);
    } catch {
      return [];
    }
  }

  async function setEnabled(id, enabled) {
    if (!id) return null;
    try {
      return await withSharedWrite(dbPath, async () => {
        await db.update(cronJobs)
          .set({ enabled: enabled ? 1 : 0, updatedAt: Date.now() })
          .where(eq(cronJobs.id, id));
        const [row] = await db.select().from(cronJobs).where(eq(cronJobs.id, id)).limit(1);
        return toRow(row ?? null);
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: setEnabled failed: ${err?.message ?? err}`);
      return null;
    }
  }

  async function setNextRun(id, nextRunAt) {
    if (!id) return;
    try {
      await withSharedWrite(dbPath, async () => {
        await db.update(cronJobs)
          .set({ nextRunAt: nextRunAt ?? null, updatedAt: Date.now() })
          .where(eq(cronJobs.id, id));
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: setNextRun failed: ${err?.message ?? err}`);
    }
  }

  async function deleteJob(id) {
    if (!id) return;
    try {
      await withSharedWrite(dbPath, async () => {
        await db.delete(cronJobs).where(eq(cronJobs.id, id));
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: deleteJob failed: ${err?.message ?? err}`);
    }
  }

  // Claim a window: true when this call's row landed, false when the
  // window was already claimed (earlier tick, restarted loop, second
  // gateway). One statement — the UNIQUE(job_id, scheduled_at) index,
  // not application locking, decides the winner.
  async function claimTick({ jobId, scheduledAt } = {}) {
    if (!jobId || scheduledAt == null) return false;
    try {
      return await withSharedWrite(dbPath, async () => {
        const inserted = await db.insert(cronTicks).values({
          id: randomUUID(), jobId, scheduledAt,
          status: "claimed", decidedAt: Date.now(),
        }).onConflictDoNothing().returning({ id: cronTicks.id });
        return inserted.length > 0;
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: claimTick failed: ${err?.message ?? err}`);
      return false;
    }
  }

  async function markTick({ jobId, scheduledAt, status, flowId = null, reason = null } = {}) {
    if (!jobId || scheduledAt == null || !status) return;
    try {
      await withSharedWrite(dbPath, async () => {
        await db.update(cronTicks)
          .set({ status, flowId, reason, decidedAt: Date.now() })
          .where(and(eq(cronTicks.jobId, jobId), eq(cronTicks.scheduledAt, scheduledAt)));
        await db.update(cronJobs)
          .set({ lastTickAt: Date.now(), lastStatus: status, updatedAt: Date.now() })
          .where(eq(cronJobs.id, jobId));
      });
    } catch (err) {
      logger?.warn?.(`manifold cron-store: markTick failed: ${err?.message ?? err}`);
    }
  }

  async function listTicks(jobId, { limit = 50 } = {}) {
    if (!jobId) return [];
    try {
      return await db.select().from(cronTicks)
        .where(eq(cronTicks.jobId, jobId))
        .orderBy(desc(cronTicks.scheduledAt))
        .limit(limit);
    } catch {
      return [];
    }
  }

  return {
    upsertJob, getJob, listJobs, listDue, setEnabled, setNextRun,
    deleteJob, claimTick, markTick, listTicks,
    close() { client?.close?.(); },
  };
}
