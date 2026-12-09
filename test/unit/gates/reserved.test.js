import { test, describe } from "node:test";
import assert from "node:assert/strict";
import {
  HUMAN_AGENT,
  HUMAN_HARNESS,
  isReservedLayer,
  resolveAssignmentPair,
} from "../../../gates/reserved.js";

describe("resolveAssignmentPair", () => {
  test("the human agent stamps the reserved harness regardless of input", () => {
    assert.deepEqual(resolveAssignmentPair(HUMAN_AGENT, null), { agent: HUMAN_AGENT, harness: HUMAN_HARNESS });
    assert.deepEqual(resolveAssignmentPair(HUMAN_AGENT, "opencode"), { agent: HUMAN_AGENT, harness: HUMAN_HARNESS });
    assert.deepEqual(resolveAssignmentPair(HUMAN_AGENT, HUMAN_HARNESS), { agent: HUMAN_AGENT, harness: HUMAN_HARNESS });
  });

  test("the reserved harness with a non-human agent throws the exact message", () => {
    assert.throws(
      () => resolveAssignmentPair("build", HUMAN_HARNESS),
      { message: `reserved assignment harness: ${HUMAN_HARNESS}` }
    );
  });

  test("a non-reserved agent passes the harness through, including null", () => {
    assert.deepEqual(resolveAssignmentPair("build", "opencode"), { agent: "build", harness: "opencode" });
    assert.deepEqual(resolveAssignmentPair("build", null), { agent: "build", harness: null });
    assert.deepEqual(resolveAssignmentPair("build", undefined), { agent: "build", harness: null });
  });
});

describe("isReservedLayer", () => {
  test("accepts the reserved value on its own layer, trimmed", () => {
    assert.equal(isReservedLayer("agent", HUMAN_AGENT), true);
    assert.equal(isReservedLayer("agent", " human "), true);
    assert.equal(isReservedLayer("harness", HUMAN_HARNESS), true);
    assert.equal(isReservedLayer("harness", " human_in_the_loop "), true);
  });

  test("rejects a reserved value on the wrong layer", () => {
    assert.equal(isReservedLayer("harness", HUMAN_AGENT), false);
    assert.equal(isReservedLayer("agent", HUMAN_HARNESS), false);
  });

  test("rejects non-strings and unmatched values", () => {
    assert.equal(isReservedLayer("agent", null), false);
    assert.equal(isReservedLayer("agent", undefined), false);
    assert.equal(isReservedLayer("agent", 42), false);
    assert.equal(isReservedLayer("agent", "Human"), false);
    assert.equal(isReservedLayer("agent", "human1"), false);
  });
});
