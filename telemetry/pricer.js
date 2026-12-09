// pricer — stamped costs only. The harness prices its own usage (its rate
// table lives with its endpoints) and stamps `cost` on the event; core
// records what it is told. Unstamped usage is stored with total 0 — core
// never computes a price.

export function resolveCost({ usage, cost } = {}) {
  const stamped = cost ?? usage?.cost;
  const hasTokens =
    (usage?.input ?? 0) > 0 ||
    (usage?.output ?? 0) > 0 ||
    (usage?.cacheRead ?? 0) > 0 ||
    (usage?.cacheWrite ?? 0) > 0;
  const total = typeof stamped?.total === "number" ? stamped.total : 0;

  if (total > 0 || !hasTokens) {
    return { source: stamped?.source ?? "runner", ...stamped, total };
  }
  return { source: "unknown", input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 };
}
