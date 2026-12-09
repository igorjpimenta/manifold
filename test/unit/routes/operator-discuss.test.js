import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync, readFileSync, existsSync } from "node:fs";
import path from "node:path";
import {
  selectDiscussProvider,
  createDiscussHandler,
} from "../../../routes/operator-discuss.js";
import { createMockApi } from "../../helpers/mock-api.js";

describe("selectDiscussProvider", () => {
  it("returns primary when chain is empty", () => {
    const result = selectDiscussProvider({ primarySpec: "anthropic/claude-haiku-4-5", chain: [], isCooldown: () => false });
    assert.equal(result.provider, "anthropic");
    assert.equal(result.model, "claude-haiku-4-5");
  });

  it("returns first chain entry when not in cooldown", () => {
    const chain = ["anthropic/claude-haiku-4-5", "claude-cli/claude-sonnet-4-6"];
    const result = selectDiscussProvider({ primarySpec: "", chain, isCooldown: () => false });
    assert.equal(result.provider, "anthropic");
  });

  it("returns fallback when primary is in cooldown", () => {
    const chain = ["anthropic/claude-haiku-4-5", "claude-cli/claude-sonnet-4-6"];
    const result = selectDiscussProvider({
      primarySpec: "",
      chain,
      isCooldown: (p) => p === "anthropic",
    });
    assert.equal(result.provider, "claude-cli");
    assert.equal(result.model, "claude-sonnet-4-6");
  });

  it("returns primary when cooldown but no healthy fallback exists", () => {
    const chain = ["anthropic/claude-haiku-4-5", "claude-cli/claude-sonnet-4-6"];
    const result = selectDiscussProvider({ primarySpec: "", chain, isCooldown: () => true });
    assert.equal(result.provider, "anthropic");
  });

  it("skips cooldown-only check when chain has one entry", () => {
    const chain = ["anthropic/claude-haiku-4-5"];
    const result = selectDiscussProvider({ primarySpec: "", chain, isCooldown: () => true });
    assert.equal(result.provider, "anthropic");
  });

  it("handles provider with no model part", () => {
    const chain = ["anthropic"];
    const result = selectDiscussProvider({ primarySpec: "", chain, isCooldown: () => false });
    assert.equal(result.provider, "anthropic");
    assert.equal(result.model, "");
  });

  it("returns null provider for empty primarySpec and empty chain", () => {
    const result = selectDiscussProvider({ primarySpec: "", chain: [], isCooldown: () => false });
    assert.equal(result.provider, null);
  });
});

describe("elev discuss handlers — stamped caller identity", () => {
  it("handleDiscuss: missing identity → 400 invalid_body", async () => {
    const { api } = createMockApi();
    const { handleDiscuss } = createDiscussHandler({ api, sessions: {} });
    const { status, body } = await handleDiscuss({ flowId: "flow-1", text: "hi" });
    assert.equal(status, 400);
    assert.equal(body.code, "invalid_body");
    assert.match(body.error, /session, agentId/);
  });

  it("handleDiscuss: sessions adapter without resolveDiscussModel → 503", async () => {
    const { api } = createMockApi();
    api.runtime = {
      agent: {
        resolveAgentWorkspaceDir: () => "/tmp",
        runEmbeddedAgent: async () => ({ meta: { finalAssistantVisibleText: "unreachable" } }),
      },
    };
    const { handleDiscuss } = createDiscussHandler({ api, sessions: {} });
    const { status, body } = await handleDiscuss({ flowId: "f", session: "s", agentId: "a", text: "hi" });
    assert.equal(status, 503);
    assert.equal(body.code, "sessions_resolve_unavailable");
  });

  it("handleDiscuss: model comes from sessions.resolveDiscussModel", async () => {
    const { api } = createMockApi();
    let seen = null;
    api.runtime = {
      agent: {
        resolveAgentWorkspaceDir: () => "/tmp",
        runEmbeddedAgent: async (p) => { seen = p; return { meta: { finalAssistantVisibleText: "hello" } }; },
      },
    };
    const sessions = {
      resolveDiscussModel: async ({ modelOverride }) => ({ primarySpec: modelOverride ?? "", chain: [] }),
      isProviderCooldown: () => false,
    };
    const discussStore = { readPending: async () => null };
    const { handleDiscuss } = createDiscussHandler({ api, sessions, discussStore });
    const { status, body } = await handleDiscuss({
      flowId: "f", session: "s", agentId: "a", text: "hi", modelOverride: "anthropic/m",
    });
    assert.equal(status, 200);
    assert.equal(body.reply, "hello");
    assert.equal(seen.provider, "anthropic");
    assert.equal(seen.model, "m");
  });

  it("handleDiscuss: bridged cooldownProviders route around a cooled primary", async () => {
    const { api } = createMockApi();
    let seen = null;
    api.runtime = {
      agent: {
        resolveAgentWorkspaceDir: () => "/tmp",
        runEmbeddedAgent: async (p) => { seen = p; return { meta: { finalAssistantVisibleText: "hi" } }; },
      },
    };
    const sessions = {
      resolveDiscussModel: async () => ({
        primarySpec: "a/m1", chain: ["a/m1", "b/m2"], cooldownProviders: ["a"],
      }),
      isProviderCooldown: () => false,
    };
    const discussStore = { readPending: async () => null };
    const { handleDiscuss } = createDiscussHandler({ api, sessions, discussStore });
    const { status } = await handleDiscuss({ flowId: "f", session: "s", agentId: "a", text: "hi" });
    assert.equal(status, 200);
    assert.equal(seen.provider, "b");
    assert.equal(seen.model, "m2");
  });
});

