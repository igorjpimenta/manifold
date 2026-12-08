// cron-store.test.js — native schedule declarations + the per-window claim
// ledger. Every test opens an isolated DB file, never the shared store.
import { describe, it, beforeEach, afterEach } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createClient } from "@libsql/client";
import { createCronStore } from "../../../state/cron-store.js";

let dir, dbPath, store;
beforeEach(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "manifold-cron-store-test-"));
  dbPath = path.join(dir, "runtime.sqlite");
  store = await createCronStore({ dbPath });
});
afterEach(() => {
  try { store?.close?.(); } catch {}
  try { rmSync(dir, { recursive: true, force: true }); } catch {}
});

const job = (overrides = {}) => ({
  pipelineId: "p1", name: "morning", cronExpr: "0 9 * * *", ...overrides,
});

describe("upsertJob", () => {
  it("inserts and reads back a job with defaults", async () => {
    const row = await store.upsertJob(job());
    assert.ok(row.id);
    assert.equal(row.timezone, "UTC");
    assert.equal(row.enabled, true);
    assert.deepEqual(row.args, {});
    assert.equal(row.catchupPolicy, "skip");
    assert.equal(row.missGraceS, 300);
    assert.equal(row.nextRunAt, null);
  });

  it("re-declaring keeps the id and updates the expression", async () => {
    const a = await store.upsertJob(job());
    const b = await store.upsertJob(job({ cronExpr: "0 10 * * *" }));
    assert.equal(a.id, b.id);
    assert.equal(b.cronExpr, "0 10 * * *");
  });

  it("same name on another pipeline is a separate job", async () => {
    const a = await store.upsertJob(job());
    const b = await store.upsertJob(job({ pipelineId: "p2" }));
    assert.notEqual(a.id, b.id);
  });

  it("refuses missing fields and unknown catchup policy", async () => {
    assert.equal(await store.upsertJob({ name: "x" }), null);
    assert.equal(await store.upsertJob(job({ catchupPolicy: "always" })), null);
  });
});

describe("listing", () => {
  it("listJobs and enabledOnly filter", async () => {
    await store.upsertJob(job());
    await store.upsertJob(job({ pipelineId: "p2", name: "off", enabled: false }));
    assert.equal((await store.listJobs()).length, 2);
    assert.equal((await store.listJobs({ enabledOnly: true })).length, 1);
  });

  it("listDue returns enabled jobs with nextRunAt at or before now, plus uncomputed ones", async () => {
    const due = await store.upsertJob(job({ name: "due" }));
    const future = await store.upsertJob(job({ name: "future" }));
    const off = await store.upsertJob(job({ name: "off", enabled: false }));
    await store.setNextRun(due.id, Date.now() - 1000);
    await store.setNextRun(future.id, Date.now() + 3600_000);
    await store.setNextRun(off.id, Date.now() - 1000);
    const ids = (await store.listDue()).map((r) => r.id);
    assert.ok(ids.includes(due.id), "past nextRunAt is due");
    assert.ok(!ids.includes(future.id), "future nextRunAt is not due");
    assert.ok(!ids.includes(off.id), "disabled is never due");
  });

  it("a job with no nextRunAt yet is due so the loop computes its first window", async () => {
    const fresh = await store.upsertJob(job({ name: "fresh" }));
    assert.ok((await store.listDue()).some((r) => r.id === fresh.id));
  });
});

describe("claimTick — one window fires once", () => {
  it("first claim wins, second claim for the same window loses", async () => {
    const j = await store.upsertJob(job());
    assert.equal(await store.claimTick({ jobId: j.id, scheduledAt: 1000 }), true);
    assert.equal(await store.claimTick({ jobId: j.id, scheduledAt: 1000 }), false);
  });

  it("different windows are independent claims", async () => {
    const j = await store.upsertJob(job());
    assert.equal(await store.claimTick({ jobId: j.id, scheduledAt: 1000 }), true);
    assert.equal(await store.claimTick({ jobId: j.id, scheduledAt: 2000 }), true);
  });

  it("markTick records the outcome and the job's last status", async () => {
    const j = await store.upsertJob(job());
    await store.claimTick({ jobId: j.id, scheduledAt: 1000 });
    // ticks.flow_id references flow_runs: the flow must exist first, which
    // the firing path guarantees (it starts the flow, then marks the tick).
    const client = createClient({ url: `file:${dbPath}` });
    try {
      await client.execute({
        sql: "INSERT INTO flow_runs (flow_id, status, created_at, updated_at) VALUES (?, ?, ?, ?)",
        args: ["f-1", "running", 1, 1],
      });
    } finally { client.close(); }
    await store.markTick({ jobId: j.id, scheduledAt: 1000, status: "fired", flowId: "f-1" });
    const [tick] = await store.listTicks(j.id);
    assert.equal(tick.status, "fired");
    assert.equal(tick.flowId, "f-1");
    const updated = await store.getJob(j.id);
    assert.equal(updated.lastStatus, "fired");
    assert.ok(updated.lastTickAt);
  });
});

describe("lifecycle", () => {
  it("setEnabled toggles and deleteJob cascades ticks", async () => {
    const j = await store.upsertJob(job());
    await store.claimTick({ jobId: j.id, scheduledAt: 1000 });
    await store.setEnabled(j.id, false);
    assert.equal((await store.getJob(j.id)).enabled, false);
    await store.deleteJob(j.id);
    assert.equal(await store.getJob(j.id), null);
    assert.deepEqual(await store.listTicks(j.id), []);
  });
});
