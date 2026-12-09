import { test, describe } from "node:test";
import assert from "node:assert/strict";
import {
  DEFAULT_HITL_ARTIFACT_KINDS,
  inferArtifactKind,
  resolveHitlArtifactKinds,
} from "../../../gates/hitl-config.js";

const ENV_KEY = "MANIFOLD_HITL_ARTIFACT_KINDS";

describe("resolveHitlArtifactKinds", () => {
  test("defaults when the override is unset", () => {
    assert.deepEqual(resolveHitlArtifactKinds({}), ["pr", "release", "design"]);
  });

  test("defaults when the override is empty or whitespace-only", () => {
    assert.deepEqual(resolveHitlArtifactKinds({ [ENV_KEY]: "" }), ["pr", "release", "design"]);
    assert.deepEqual(resolveHitlArtifactKinds({ [ENV_KEY]: "   " }), ["pr", "release", "design"]);
  });

  test("trims, lowercases, drops empties and dedupes preserving order", () => {
    assert.deepEqual(
      resolveHitlArtifactKinds({ [ENV_KEY]: "pr, design ,release,pr," }),
      ["pr", "design", "release"]
    );
  });

  test("keeps an unknown kind out of the default set", () => {
    const kinds = resolveHitlArtifactKinds({ [ENV_KEY]: "widget" });
    assert.deepEqual(kinds, ["widget"]);
    assert.equal(kinds.includes("pr"), false);
  });

  test("the default list is frozen", () => {
    assert.equal(Object.isFrozen(DEFAULT_HITL_ARTIFACT_KINDS), true);
  });

  test("has no dependency on process.env when an env is passed", () => {
    assert.deepEqual(resolveHitlArtifactKinds({ [ENV_KEY]: "release" }), ["release"]);
  });
});

describe("inferArtifactKind", () => {
  test("a GitHub pull-request URL is a pr", () => {
    assert.equal(inferArtifactKind("https://github.com/igorjpimenta/manifold/pull/210"), "pr");
  });

  test("a non-PR URL is a link", () => {
    assert.equal(inferArtifactKind("https://github.com/igorjpimenta/manifold/issues/12"), "link");
    assert.equal(inferArtifactKind("https://example.com/releases/v1"), "link");
  });

  test("a null or non-string uri is a link", () => {
    assert.equal(inferArtifactKind(null), "link");
    assert.equal(inferArtifactKind(undefined), "link");
    assert.equal(inferArtifactKind(42), "link");
  });
});
