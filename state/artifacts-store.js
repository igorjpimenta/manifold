// artifacts-store.js — first-class artifact records (runtime.sqlite).
//
// `uri` is the identity, globally: attaching the same uri from a second flow
// returns the row the first flow created rather than minting a duplicate, so
// every caller of add() can treat a re-attach as a no-op instead of paying
// for a uniqueness error. The insert therefore never specifies an on-conflict
// target beyond the unique index — the follow-up SELECT is what makes the
// return value the authoritative row, whichever flow wrote it.

import { randomUUID } from "node:crypto";
import { asc, eq, isNull, and } from "drizzle-orm";
import { getSharedDb, withSharedWrite, resolveStorePaths } from "./db.js";
import { flowArtifacts } from "./schema.js";
import path from "node:path";
import { mkdirSync } from "node:fs";
import { migrateDatabase, RUNTIME_MIGRATIONS_FOLDER } from "./migrate.js";

function defaultDbPath() {
  return resolveStorePaths().runtimeDb;
}

export async function createArtifactsStore({ logger, dbPath = defaultDbPath() } = {}) {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  await migrateDatabase({ dbPath, migrationsFolder: RUNTIME_MIGRATIONS_FOLDER });
  const { db, client } = await getSharedDb(dbPath);

  async function getByUri(uri) {
    if (!uri) return null;
    const rows = await db.select().from(flowArtifacts)
      .where(and(eq(flowArtifacts.uri, uri), isNull(flowArtifacts.deletedAt)))
      .limit(1);
    return rows[0] ?? null;
  }

  // Insert-then-select inside one queued write: the SELECT is what the caller
  // gets back, and on a duplicate uri it returns the row that won the insert —
  // typed the same either way, so callers cannot tell first attach from repeat.
  // Both statements are idempotent, so a SQLITE_BUSY retry re-running the pair
  // cannot double-write.
  async function add({ flowId, nodeId = null, kind, uri, sha256 = null, label = null } = {}) {
    if (!flowId || !kind || !uri) throw new Error("artifacts-store.add: flowId, kind and uri are required");
    return withSharedWrite(dbPath, async () => {
      await db.insert(flowArtifacts).values({
        id: randomUUID(),
        flowId,
        nodeId,
        kind,
        uri,
        sha256,
        label,
        createdAt: Date.now(),
      }).onConflictDoNothing();
      const rows = await db.select().from(flowArtifacts)
        .where(eq(flowArtifacts.uri, uri))
        .limit(1);
      return rows[0] ?? null;
    });
  }

  // Tombstoned rows are excluded: a resumed flow must not resume off an
  // artifact someone detached. Ordering is insertion order so callers can
  // treat the first row of a flow as its primary artifact.
  async function listFor(flowId) {
    if (!flowId) return [];
    return db.select().from(flowArtifacts)
      .where(and(eq(flowArtifacts.flowId, flowId), isNull(flowArtifacts.deletedAt)))
      .orderBy(asc(flowArtifacts.createdAt));
  }

  function close() {
    client.close();
  }

  return { add, getByUri, listFor, close, _db: client };
}
