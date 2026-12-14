import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { createCatalogPublisher } from "../../../events/catalog.js";

function makeEmit() {
  const calls = [];
  const emit = async (kind, payload) => {
    calls.push({ kind, payload });
    return { ok: true, kind, deliveries: {} };
  };
  emit.calls = calls;
  return emit;
}


describe("publishCatalogChanged — fan-out", () => {
  test("gateway WS gets the canonical kind and content", async () => {
    const emit = makeEmit();
    const publish = createCatalogPublisher({ emit });

    await publish({ size: 3, ids: ["a", "b", "c"] });

    assert.equal(emit.calls.length, 1);
    assert.equal(emit.calls[0].kind, "pipeline.catalog.updated");
    assert.equal(emit.calls[0].payload.count, 3);
    assert.deepEqual(emit.calls[0].payload.ids, ["a", "b", "c"]);
    assert.equal(typeof emit.calls[0].payload.updatedAt, "number");
  });

  test("missing emitter is a no-op", async () => {
    const publish = createCatalogPublisher({ emit: null });
    await publish({ size: 1, ids: ["a"] });
  });
});
