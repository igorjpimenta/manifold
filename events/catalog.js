// Single producer for pipeline-catalog changes: one watcher reload feeds the
// gateway WS stream (pipeline.catalog.updated) with the canonical payload.
export function createCatalogPublisher({ emit }) {
  return async function publishCatalogChanged(info) {
    const now = Date.now();
    const payload = { count: info.size, ids: info.ids, updatedAt: now };
    if (emit) {
      try { await emit("pipeline.catalog.updated", payload); } catch {}
    }
  };
}
