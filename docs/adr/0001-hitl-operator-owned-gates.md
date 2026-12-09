# 0001 — A gate's decision belongs to the human operator

- **Status:** accepted (target model). The behaviour change is gated on PR #210 merging; until then the current `discuss.agent` declaration requirement stays in code.
- **Scope:** decisions on `gate` / `human-gate` pending items, the optional `discuss` helper chat, and the transport that carries helper-agent identity and model resolution.

## Decision

1. **Resolution is the operator's.** A pending gate item is decided by a person. No agent is the resolver because it is the gate's chat partner, because it holds an MCP tool identity, or because it can reach a bridge endpoint.
2. **`discuss` is a helper, never the resolver.** The chat gathers context, drafts text, and emits `discuss.component` proposals. It reads `state.approvalPending[itemId]` and writes no decision.
3. **One write site.** Decisions funnel through `recordItemDecision` in `gates/gate-resolver.js` (`VALID_SOURCES` = ws, dashboard, mcp, pipeline). A HITL gate child is assigned to the reserved pair — agent `human`, harness `human_in_the_loop` — and resolution is refused unless the source is `dashboard` or an explicit reserved-pair resolver. A normal agent identity carrying `source: "mcp"` or arriving over a bridge does not resolve.
4. **Helper identity is harness-owned.** Core never names the helper agent and never imports an adapter. The helper agent id and its model spec cross the process boundary as an HTTP bridge with the per-boot bearer: core calls the adapter's model endpoint (`createHttpDiscussModel` in `server/serve.js`; adapter side `MODEL_PATH` in `plugins/openclaw/manifold/index.js`), which answers `{ primarySpec, chain, cooldownProviders }`. Core stores and forwards that spec; it resolves no agent, no model, no provider.

## Why now

Winch models human-in-the-loop as a reserved identity plus dynamically minted gate children (`src/reserved.js`, `src/store/artifacts.js`, README's HITL section). Manifold's current surface is declarative and channel-agnostic: gates are authored nodes, and `manifold_approve` in `mcp/tools.js` records a decision for any caller with a tool identity — so an AI agent can approve its own gate today. The gate reads as AI-owned with a chat attached; the target is the inverse, an operator-owned gate with an optional chat attached.

## Landing condition

The behaviour flip — `routes/discuss.js` no longer requiring `discuss.agent`, and the helper agent resolved over the model bridge rather than read from pipeline config — branches from `origin/main` **after PR #210 (`fix/discuss-harness-specific`) merges**. PR #210 owns `routes/discuss.js`, `server/serve.js`, `plugins/openclaw/manifold/*`, `server/app.js`, and it also rewrites the per-gate discuss section of `docs/nodes.md`. Until it merges, this ADR and `docs/nodes.md` describe the target and the code keeps the declaration requirement.

When #210 merges, the per-gate discuss section in `docs/nodes.md` must be re-read against this ADR rather than reverted or taken as-is: #210 documents the strict declared-or-rejected rule that the flip replaces.

## Rejected alternative

Flipping the semantics inside the HITL branches now. It would collide with PR #210 on the same three files and duplicate its model-resolution work — the bridge that the flip depends on lands there.

## Consequences

- The `discuss` block becomes an optional helper configuration (prompt, per-gate agent preference, model override) instead of the gate's ownership declaration.
- Pipeline authors stop being the source of helper-agent identity; they keep the contract surface they already own (`promptBuilder`).
- A gate with no discuss block is still a working gate — it is simply a gate without a helper chat.
