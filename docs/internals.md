# Internals

The contract surface for consumers of this repo as a dependency, the code map, and the on-disk stores.

## Public API

Downstream packages install this repo as the
`@igorjpimenta/manifold` dependency and import **only** through these
subpaths. Deep file paths are not a contract — only this table is.

| Subpath | Exports | Consumed by |
| --- | --- | --- |
| `@igorjpimenta/manifold` | plugin entry (default) | openclaw adapter |
| `…/errors` | `NodeFailure`, `NodeBlocked`, `GatewayHandoffNeeded`, error classifiers | oc-config |
| `…/elevation` | `invokeElevated` | oc-config |
| `…/digest` | `sendDigestPush`, `configureApi` | oc-config |
| `…/routes/bearer-auth` | `authorizeBearerRequest`, `sendUnauthorized` (MANIFOLD_BEARER) | sibling extension |
| `…/state/db` | `openDb`, `getSharedDb`, `withSharedWrite`, `isSqliteBusy` | sibling extension (shared `runtime.sqlite`) |
| `…/state/batch-writer` | `enqueue`, `enqueueRaw`, `flush`, `flushAll` | sibling extension |
| `…/state/schema` | drizzle tables (`runs`, `runState`, `nodeInvocations`, …) | sibling extension |

The map is pinned by `test/unit/api/public-exports.test.js`; adding or
removing an entry is a breaking change for the consumers above.


## Quick orientation

> **One-line model:** A `Pipeline` is `{ nodes, edges, state }` loaded
> from a JS module. A `Flow` is one persistent run of a pipeline. The
> `Executor` walks nodes by id, applies their `stateUpdate`, picks the
> next id from `edges[currentId](state)`, persists every revision to
> sqlite, and exits the loop on terminal/blocked status.

| You need…                               | Look at                                        |
| --------------------------------------- | ---------------------------------------------- |
| Neutral core entry (factories)          | `index.js`                                     |
| Harness adapter entry (wires a host)    | `plugins/openclaw/manifold/index.js`           |
| Run loop / node dispatch                | `executor.js: runFlow`, `runStep`              |
| Pipeline file discovery + validation    | `loader.js`                                    |
| sqlite persistence (`runs`/`run_state` tables)  | `state-store.js`                        |
| Engine CLI (`serve` modes)              | `bin/cli.js`                                   |
| Agent-facing tools (`TOOL_DEFS`)        | `mcp/tools.js`                                 |
| Approval helpers (dashboard + HTTP)     | `gates.js`                                     |
| Dashboard server                        | `dashboard/server.js`                          |
| Dashboard frontend                      | `dashboard/src/`                               |
| Adapter manifest (config schema)        | `plugins/openclaw/manifold/openclaw.plugin.json` |


## Database migrations

Table shapes live in `state/schema.js` (`runtime.sqlite`) and
`state/schema.ops.js` (`ops.sqlite`) — drizzle definitions, the single
source of truth. `npm run db:generate` snapshots them into
`.migrations/<db>/`; `state/migrate.js` applies pending snapshots at
store open via better-sqlite3 + drizzle, before any libsql handle opens.
Snapshots are the sole schema path. New schema changes go in the defs +
a generated snapshot. `test/unit/state/migrate.test.js` fails the build
if live-booted columns drift from the defs either way, and if any snapshot
file carries an unguarded CREATE or a DROP/RENAME.


## SQLite shape (for direct queries / surgery)

Manifold owns `runs`, `run_state`, `node_invocations`, `node_executions`,
and `run_failures`, all in `runtime.sqlite` — the sole read/write
store for the dashboard, revival, gate-resolver, and executor.
`registry.sqlite` is the platform's own store and is never written by
manifold. All direct SQL surgery should target `runtime.sqlite`. Use the
`dql` skill (`oc-dql`) for read-only
inspection — it's the safe default; only reach for raw `sqlite3` when you
actually intend to write.

The full v7 shape (all 19 runtime tables) lives in `state/schema.js` and
the generated snapshots under `.migrations/runtime/`. The five tables every
direct-SQL operation touches are below.

```
file: <store home>/runtime.sqlite   ← manifold read/write store (use this)

table: runs                      ← immutable identity + lineage for one run

id                   TEXT PRIMARY KEY
harness              TEXT NOT NULL
owner_id             TEXT NOT NULL DEFAULT ''
pipeline_id          TEXT  (the pipeline that owns this run — top-level id,
                            or "<parentPipelineId>::<subflowNodeId>" for a childFlows child)
parent_invocation_id TEXT  (NULL for a top-level run; FK → node_invocations.id
                            for a childFlows subflow item — see below)
created_at           INTEGER (ms epoch)
deleted_at           INTEGER (ms epoch; NULL unless soft-deleted)

indexes: created_at (DESC), pipeline_id, parent_invocation_id (partial, WHERE NOT NULL)


table: run_state                 ← mutable current state for one run

run_id              TEXT PRIMARY KEY  (FK → runs.id)
revision            INTEGER
status              TEXT  ('running' | 'blocked' | 'queued' | 'succeeded' | 'failed' | 'skipped' | 'cancelled')
status_reason       TEXT  (reason for the current status — blocked/queued/failed/skipped,
                            optional on cancelled; always NULL for running/succeeded)
state_json          TEXT  (JSON; the full mutable state)
current_node        TEXT  (node currently in flight; NULL when idle or terminal)
wait_kind           TEXT  (the wait kind — null when not gated)
cancel_requested_at INTEGER
updated_at          INTEGER (ms epoch)

-- "list of runs" queries (dashboard, CLI, companion clients) should filter
-- WHERE parent_invocation_id IS NULL on `runs` — every childFlows subflow item is its
-- own `runs` row and is not an independent "run" from an operator's
-- perspective. See state/run-store.js's own listStmt for the canonical
-- filtered query. Joining `run_state` on run_id supplies status/current_node.


table: node_invocations   ← one row per LOGICAL node dispatch (created once)

id               TEXT PRIMARY KEY
run_id           TEXT NOT NULL  (the run that owns this invocation — the one
                                  that has the subflow node)
node_id          TEXT NOT NULL  (the subflow node's own id; also its id in a
                                  root-level node's timing-only invocation)
subflow_key      TEXT  (NULL for a root-level node; the item's
                         derived key for a subflow child — see
                         pipelines.md "Item keys are kebab-case slugs")
visit_seq        INTEGER NOT NULL DEFAULT 1  (distinguishes a genuine fresh
                                  loop-back pass from a retry/revival
                                  continuation of the same dispatch)
created_at       INTEGER NOT NULL
result_json      TEXT  (the node's own output)
result_written_at INTEGER
gate_record_json TEXT  (a gate node's own record)

indexes: (run_id), (node_id, subflow_key)

-- subflow_key IS NOT NULL is the "this is a subflow-child invocation" signal —
-- runs.parent_invocation_id joins here to find a subflow node's real
-- children: JOIN runs r ON r.parent_invocation_id = node_invocations.id


table: node_executions   ← one row per EXECUTION ATTEMPT of an invocation (one per retry)

id            TEXT PRIMARY KEY
invocation_id TEXT NOT NULL     (FK → node_invocations.id)
entered_at    INTEGER NOT NULL
exited_at     INTEGER NOT NULL
kind          TEXT NOT NULL DEFAULT 'legacy'

indexes: (invocation_id), (exited_at)


table: run_failures   ← one permanent row per thrown failure

id              TEXT PRIMARY KEY
run_id          TEXT NOT NULL   (FK → runs.id)
created_at      INTEGER NOT NULL
failed_at       INTEGER NOT NULL
failure_summary TEXT NOT NULL
invocation_id   TEXT            (FK → node_invocations.id; NULL when not node-scoped)
execution_id    TEXT            (FK → node_executions.id; UNIQUE when present)
error_type      TEXT

-- run_failures is also the source of the wire-level errorEntries[],
-- never a stateJson field, see State conventions.
```

For dry-run-then-commit destructive SQL, wrap in `BEGIN TRANSACTION;
… ; ROLLBACK;` first, inspect, then re-run with `COMMIT;`.
