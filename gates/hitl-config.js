// hitl-config.js — which artifact kinds open a human gate, and how a uri is
// classified into a kind. Pure config: no store, no I/O.
//
// The default kind list is config, not identity, so it defaults here. Identity
// (who may resolve a HITL child) stays declared-or-rejected and is foreign to
// this module.
export const DEFAULT_HITL_ARTIFACT_KINDS = Object.freeze(["pr", "release", "design"]);

// Unset, empty or whitespace-only means "no operator override" — fall back to
// the default list rather than to an empty one, which would silently disable
// every human gate.
export function resolveHitlArtifactKinds(env = process.env) {
  const raw = env?.MANIFOLD_HITL_ARTIFACT_KINDS;
  if (typeof raw !== "string" || raw.trim() === "") return [...DEFAULT_HITL_ARTIFACT_KINDS];
  const kinds = [];
  for (const token of raw.split(",")) {
    const kind = token.trim().toLowerCase();
    if (kind === "" || kinds.includes(kind)) continue;
    kinds.push(kind);
  }
  return kinds.length > 0 ? kinds : [...DEFAULT_HITL_ARTIFACT_KINDS];
}

// Only a GitHub pull-request URL is classifiable from the uri alone. Every
// other artifact — including a repo URL that merely contains "/pull/" outside
// the path shape — is a plain link: an unknown kind is never auto-gated.
const PR_URI = /github\.com\/[^/\s]+\/[^/\s]+\/pull\/\d+/;

export function inferArtifactKind(uri) {
  if (typeof uri === "string" && PR_URI.test(uri)) return "pr";
  return "link";
}
