#!/usr/bin/env node
// import-check.mjs — two seams, one script:
//   1. no tracked source file may import through an absolute `file://` URL.
//   2. no CORE file may reach the harness home: os.homedir() / HOME /
//      USERPROFILE appear only in state/paths.js (the store-home seam,
//      MANIFOLD_DATA_DIR) and plugins/** (harness adapters, harness-internal).
//
// A `file://` specifier is absolute by construction (no relative form), so an
// absolute one only resolves on the machine that wrote it — and in local test
// runs it resolves against the live working tree, where an unstaged file is
// indistinguishable from a committed one. CI checks out only the commit, so
// the check runs where the bug first becomes visible.
//
// The home-directory rule is the same idea one level up: core must never
// default into the harness's files (sessions, transcripts, cron jobs).
// The seam holds by construction, not convention — a stray homedir read
// fails here instead of shipping a silent harness dependency.
//
// Scans import/export/require specifier positions:
//   import x from "file://…" | import "file://…" | import("file://…")
//   export … from "file://…"  | require("file://…")
// Comment-only lines are skipped so documentation can name the pattern.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(?|\brequire\s*\()\s*[`"']file:\/\//;
const HOME_REACH = /\bos\.homedir\s*\(|process\.env\.(HOME|USERPROFILE)/;
const COMMENT_LINE = /^\s*(?:\/\/|\/\*|\*|#)/;
// state/paths.js OWNS the home-directory seam; plugins/** ARE the harness;
// test/** may stage fixtures (never shipped).
const HOME_ALLOWED = (rel) =>
  rel === "state/paths.js" || rel.startsWith("plugins/") || rel.startsWith("test/");

const files = execFileSync("git", ["ls-files", "-z", "*.js", "*.mjs", "*.cjs"], {
  encoding: "utf8",
  maxBuffer: 64 * 1024 * 1024,
})
  .split("\0")
  .filter(Boolean);

const hits = [];
const homeHits = [];
for (const rel of files) {
  const lines = readFileSync(rel, "utf8").split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (COMMENT_LINE.test(lines[i])) continue;
    if (SPECIFIER.test(lines[i])) hits.push(`${rel}:${i + 1}: ${lines[i].trim()}`);
    if (!HOME_ALLOWED(rel) && HOME_REACH.test(lines[i])) homeHits.push(`${rel}:${i + 1}: ${lines[i].trim()}`);
  }
}

if (hits.length) {
  console.error(`import-check: ${hits.length} absolute file:// import specifier(s):`);
  for (const h of hits) console.error(`  ${h}`);
  console.error(
    "\nThese resolve only on the author's machine (and, locally, against the" +
      " live working tree). Replace each with a relative import.",
  );
  process.exit(1);
}

if (homeHits.length) {
  console.error(`import-check: ${homeHits.length} harness-home reach(es) outside the seam:`);
  for (const h of homeHits) console.error(`  ${h}`);
  console.error(
    "\nCore must not reach the user's home directory — only state/paths.js" +
      " (store home) and plugins/** (harness adapters) may. Inject the path" +
      " through the adapter or the store seam instead.",
  );
  process.exit(1);
}

console.log(
  `import-check: ${files.length} tracked source files, 0 absolute file:// import specifiers, 0 harness-home reaches`,
);
