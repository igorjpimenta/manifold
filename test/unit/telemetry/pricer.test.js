import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { resolveCost } from "../../../telemetry/pricer.js";


describe("resolveCost — stamped only, core never prices", () => {
  it("records the runner-stamped usage.cost verbatim", () => {
    const r = resolveCost({
      usage: { cost: { total: 0.005, input: 0.003, output: 0.002 }, input: 10, output: 5 },
    });
    assert.equal(r.source, "runner");
    assert.equal(r.total, 0.005);
  });

  it("prefers the adapter-stamped top-level cost over usage.cost", () => {
    const r = resolveCost({
      usage: { cost: { total: 0.005 }, input: 10, output: 5 },
      cost: { source: "adapter", total: 0.002, input: 0.001, output: 0.001 },
    });
    assert.equal(r.source, "adapter");
    assert.equal(r.total, 0.002);
  });

  it("stores unknown with total 0 when tokens exist but nothing is stamped", () => {
    const r = resolveCost({ usage: { input: 1000, output: 500 } });
    assert.equal(r.source, "unknown");
    assert.equal(r.total, 0);
  });

  it("does NOT compute a price for a known model — the table lives in the adapter", () => {
    const r = resolveCost({
      usage: { input: 1_000_000, output: 1_000_000 },
    });
    assert.equal(r.source, "unknown");
    assert.equal(r.total, 0);
  });

  it("treats zero tokens as correctly zero, not unknown", () => {
    const r = resolveCost({ usage: { input: 0, output: 0 } });
    assert.equal(r.source, "runner");
    assert.equal(r.total, 0);
  });
});
