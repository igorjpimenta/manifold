import { test, describe } from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import os from "node:os";
import { randomUUID } from "node:crypto";
import { createArtifactsStore } from "../../../state/artifacts-store.js";
import { createRunStore } from "../../../state/run-store.js";

function tmpDb() {
  return path.join(os.tmpdir(), `gf-test-${randomUUID()}.sqlite`);
}

async function makeStore() {
  const dbPath = tmpDb();
  const store = await createArtifactsStore({ dbPath });
  const runStore = await createRunStore({ dbPath });
  const seedFlow = (flowId) => runStore.insert({ flowId, status: "running" });
  return { store, seedFlow, dbPath };
}

describe("createArtifactsStore — setup", () => {
  test("migration opens cleanly on an empty file", async () => {
    const { store } = await makeStore();
    const { rows } = await store._db.execute("PRAGMA table_info(flow_artifacts)");
    const cols = rows.map((r) => r.name);
    for (const col of ["id", "flow_id", "node_id", "kind", "uri", "sha256", "label", "created_at", "deleted_at"]) {
      assert.ok(cols.includes(col), `column ${col} should exist`);
    }
    store.close();
  });

  test("uri uniqueness is global, not per flow", async () => {
    const { store } = await makeStore();
    const { rows } = await store._db.execute("PRAGMA index_list(flow_artifacts)");
    const indexed = rows.filter((r) => r.unique === 1 && !r.origin.startsWith("pk"));
    assert.deepEqual(indexed.map((r) => r.name), ["idx_flow_artifacts_uri"]);
    const { rows: idxCols } = await store._db.execute("PRAGMA index_info(idx_flow_artifacts_uri)");
    assert.deepEqual(idxCols.map((c) => c.name), ["uri"]);
    store.close();
  });
});

describe("createArtifactsStore — add/getByUri", () => {
  test("add then getByUri round-trips every field", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    const row = await store.add({
      flowId: "flow-a", nodeId: "publish", kind: "pr",
      uri: "https://github.com/o/r/pull/1", sha256: "abc123", label: "first PR",
    });
    assert.equal(row.flowId, "flow-a");
    assert.equal(row.nodeId, "publish");
    assert.equal(row.kind, "pr");
    assert.equal(row.sha256, "abc123");
    assert.equal(row.label, "first PR");
    assert.equal(row.deletedAt, null);

    const got = await store.getByUri("https://github.com/o/r/pull/1");
    assert.equal(got.id, row.id);
    store.close();
  });

  test("duplicate uri returns the first row and listFor stays length 1", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    const first = await store.add({ flowId: "flow-a", kind: "pr", uri: "urn:artifact:1" });
    const second = await store.add({ flowId: "flow-a", kind: "release", uri: "urn:artifact:1" });
    assert.equal(second.id, first.id, "second add resolves to the existing row");
    assert.equal(second.kind, "pr", "existing row is not overwritten");
    assert.equal((await store.listFor("flow-a")).length, 1);
    store.close();
  });

  test("a uri attached by a second flow resolves to the first flow's row", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    await seedFlow("flow-b");
    const first = await store.add({ flowId: "flow-a", kind: "pr", uri: "urn:artifact:shared" });
    const other = await store.add({ flowId: "flow-b", kind: "pr", uri: "urn:artifact:shared" });
    assert.equal(other.id, first.id);
    assert.deepEqual((await store.listFor("flow-b")), []);
    store.close();
  });

  test("missing flowId, kind or uri throws", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    await assert.rejects(() => store.add({ kind: "pr", uri: "u" }), /flowId, kind and uri/);
    await assert.rejects(() => store.add({ flowId: "flow-a", uri: "u" }), /flowId, kind and uri/);
    await assert.rejects(() => store.add({ flowId: "flow-a", kind: "pr" }), /flowId, kind and uri/);
    store.close();
  });
});

describe("createArtifactsStore — listFor", () => {
  test("two flows get separate lists in insertion order", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    await seedFlow("flow-b");
    await store.add({ flowId: "flow-a", kind: "pr", uri: "urn:a:1" });
    await store.add({ flowId: "flow-b", kind: "pr", uri: "urn:b:1" });
    await store.add({ flowId: "flow-a", kind: "design", uri: "urn:a:2" });

    const a = await store.listFor("flow-a");
    assert.deepEqual(a.map((r) => r.uri), ["urn:a:1", "urn:a:2"]);
    const b = await store.listFor("flow-b");
    assert.deepEqual(b.map((r) => r.uri), ["urn:b:1"]);
    assert.deepEqual(await store.listFor("flow-missing"), []);
    store.close();
  });

  test("tombstoned rows are excluded from listFor and getByUri", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    const row = await store.add({ flowId: "flow-a", kind: "pr", uri: "urn:a:1" });
    await store._db.execute({
      sql: "UPDATE flow_artifacts SET deleted_at = ? WHERE id = ?",
      args: [Date.now(), row.id],
    });
    assert.deepEqual(await store.listFor("flow-a"), []);
    assert.equal(await store.getByUri("urn:a:1"), null);
    store.close();
  });
});

describe("createArtifactsStore — flow cascade", () => {
  test("deleting the flow row deletes its artifacts", async () => {
    const { store, seedFlow } = await makeStore();
    await seedFlow("flow-a");
    await store.add({ flowId: "flow-a", kind: "pr", uri: "urn:a:1" });
    await store._db.execute({ sql: "DELETE FROM flow_runs WHERE flow_id = ?", args: ["flow-a"] });
    const { rows } = await store._db.execute("SELECT id FROM flow_artifacts");
    assert.deepEqual(rows, []);
    store.close();
  });
});
