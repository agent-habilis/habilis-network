// G3 of the wire vectors (AGENTS.md > Newtypes > Wire format): a wire constant or a postcard call cannot ship without a vector.
// In the non-test code of a crate that has a `wire-vectors/` folder, every
//   - `const NAME_ALPN`, `const NAME_TRANSPORT_ID`, `const NAME_TAG: &str`,
//   - `const PASSWORD_KDF_*` (the cost of the stretch of a password) and each const whose doc says it is a close code or a reset code,
//   - `b"habilis…"` or `b"iroh-multihop/…"` label, and
//   - `postcard::` call
// must be named by a `wire_vectors.rs` table of the crate, or by a line of `not-wire.txt`: crate, key, reason, tab-separated, the reason
// starting `not wire:` or `pinned by <fixture>` (a fixture of the crate that must exist).

import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";

export type Hit = { kind: "const" | "label" | "postcard"; key: string };

// The text of `source` with its line and block comments blanked, its string contents kept.
export function stripComments(source: string): string {
  return source.replace(/\/\*[\s\S]*?\*\//g, " ").replace(/^\s*\/\/.*$/gm, "").replace(/([^:"'\\])\/\/[^\n"]*$/gm, "$1");
}

// `source` without its `#[cfg(test)]` modules: from the attribute to the brace that closes the module.
export function withoutTestModules(source: string): string {
  let result = "";
  let rest = source;
  const marker = /#\[cfg\((?:all\()?test[^\]]*\]\s*(?:pub\s+)?mod\s+\w+\s*\{/;
  for (;;) {
    const match = marker.exec(rest);
    if (!match) return result + rest;
    result += rest.slice(0, match.index);
    let depth = 1;
    let index = match.index + match[0].length;
    while (index < rest.length && depth > 0) {
      const char = rest[index];
      if (char === '"') {
        index++;
        while (index < rest.length && rest[index] !== '"') index += rest[index] === "\\" ? 2 : 1;
      } else if (char === "'" && /^'(?:\\.|[^\\'])'/.test(rest.slice(index))) {
        index += rest.slice(index).match(/^'(?:\\.|[^\\'])'/)![0].length - 1;
      } else if (char === "{") depth++;
      else if (char === "}") depth--;
      index++;
    }
    rest = rest.slice(index);
  }
}

// What a source file of a crate says is wire.
export function scanSource(source: string): Hit[] {
  const text = stripComments(withoutTestModules(source));
  const hits: Hit[] = [];
  const add = (kind: Hit["kind"], key: string) => {
    if (!hits.some((hit) => hit.kind === kind && hit.key === key)) hits.push({ kind, key });
  };
  for (const match of text.matchAll(/\bconst\s+([A-Z0-9_]*ALPN)\b/g)) add("const", match[1] ?? "");
  for (const match of text.matchAll(/\bconst\s+([A-Z0-9_]*TRANSPORT_ID)\b/g)) add("const", match[1] ?? "");
  for (const match of text.matchAll(/\bconst\s+([A-Z0-9_]*_TAG)\s*:\s*&(?:'static\s+)?str/g)) add("const", match[1] ?? "");
  for (const match of text.matchAll(/\bconst\s+(PASSWORD_KDF_[A-Z0-9_]+)\b/g)) add("const", match[1] ?? "");
  // A close or reset code is a const that the doc above it names so.
  const withDocs = withoutTestModules(source);
  for (const match of withDocs.matchAll(/((?:[ \t]*\/\/\/[^\n]*\n)+)[ \t]*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([a-z]+\))?\s+)?const\s+([A-Z0-9_]+)\s*:/g)) {
    if (/\b(?:close|reset) code\b/i.test(match[1] ?? "")) add("const", match[2] ?? "");
  }
  // A label that is the value of an ALPN or a transport id is pinned with the const, not apart.
  const labels = new Set<string>();
  for (const match of text.matchAll(/\b(?:b"((?:habilis|iroh-multihop)[^"\n]*)"|"(iroh-multihop\/[^"\n]*)")/g)) {
    const label = match[1] ?? match[2] ?? "";
    const line = text.slice(text.lastIndexOf("\n", match.index) + 1, text.indexOf("\n", match.index));
    if (!/\bconst\s+[A-Z0-9_]*(?:ALPN|TRANSPORT_ID)\b/.test(line)) labels.add(label);
  }
  for (const label of labels) add("label", label);
  if (/\bpostcard::/.test(text)) add("postcard", "postcard::");
  return hits;
}

export type Allow = { crate: string; key: string; reason: string };

// The lines of `not-wire.txt`.
export function parseAllowlist(text: string): Allow[] {
  const entries: Allow[] = [];
  for (const line of text.split("\n")) {
    if (line.trim() === "" || line.startsWith("#")) continue;
    const [crate = "", key = "", reason = ""] = line.split("\t");
    entries.push({ crate, key, reason });
  }
  return entries;
}

// A fixture of the crate by its name, or of another crate as `crate/name`.
function fixtureExists(name: string, own: string[], others: Map<string, string[]>): boolean {
  const [crate, file] = name.includes("/") ? name.split("/") : ["", name];
  return crate ? (others.get(crate ?? "") ?? []).includes(file ?? "") : own.includes(name);
}

export type Problem = { crate: string; key: string; problem: string };

// The hits that no table names and no line allows, and the lines whose reason is none of the two forms or names a fixture that is not there.
export function constantProblems(
  crate: string,
  hits: Hit[],
  tableText: string,
  allowed: Allow[],
  fixtures: string[],
  otherFixtures: Map<string, string[]> = new Map(),
): Problem[] {
  const problems: Problem[] = [];
  const mine = allowed.filter((entry) => entry.crate === crate);
  for (const hit of hits) {
    const named = hit.kind === "const" ? new RegExp(String.raw`\b${hit.key}\b`).test(tableText) : tableText.includes(hit.key);
    if (!named && !mine.some((entry) => entry.key === hit.key)) {
      problems.push({ crate, key: hit.key, problem: `${hit.kind} ${JSON.stringify(hit.key)} is named by no wire_vectors.rs table and is not in not-wire.txt (G3)` });
    }
  }
  for (const entry of mine) {
    const pinned = /^pinned by (\S+)/.exec(entry.reason);
    if (!entry.reason.startsWith("not wire:") && !pinned) {
      problems.push({ crate, key: entry.key, problem: `not-wire.txt: the reason of ${JSON.stringify(entry.key)} is neither "not wire: …" nor "pinned by <fixture>"` });
    } else if (pinned && !fixtureExists(pinned[1] ?? "", fixtures, otherFixtures)) {
      problems.push({ crate, key: entry.key, problem: `not-wire.txt: ${JSON.stringify(entry.key)} is pinned by ${pinned[1]}, which is not a fixture` });
    }
    if (!hits.some((hit) => hit.key === entry.key)) {
      problems.push({ crate, key: entry.key, problem: `not-wire.txt: ${JSON.stringify(entry.key)} is no longer in the source: remove the line` });
    }
  }
  return problems;
}

function rustFiles(dir: string, root: string): string[] {
  const found: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (!["tests", "proofs", "test_support", "benches", "examples"].includes(entry.name)) found.push(...rustFiles(full, root));
    } else if (entry.name.endsWith(".rs") && !/^(tests|wire_vectors|proofs)\.rs$|_tests\.rs$/.test(entry.name)) {
      found.push(path.relative(root, full));
    }
  }
  return found;
}

// The problems of every crate that has a `wire-vectors/` folder.
export function checkConstants(root: string): Problem[] {
  const allowFile = path.join(root, "scripts", "wire-vectors", "not-wire.txt");
  const allowed = existsSync(allowFile) ? parseAllowlist(readFileSync(allowFile, "utf8")) : [];
  const problems: Problem[] = [];
  const crates = readdirSync(path.join(root, "crates"), { withFileTypes: true }).filter((entry) => entry.isDirectory());
  const fixturesByCrate = new Map<string, string[]>();
  for (const crate of crates) {
    const folder = path.join(root, "crates", crate.name, "wire-vectors");
    if (existsSync(folder)) fixturesByCrate.set(crate.name, readdirSync(folder));
  }
  for (const crate of crates) {
    const base = path.join(root, "crates", crate.name);
    const folder = path.join(base, "wire-vectors");
    if (!existsSync(folder)) continue;
    const src = path.join(base, "src");
    const hits: Hit[] = [];
    const tables: string[] = [];
    for (const file of rustFiles(src, src)) {
      for (const hit of scanSource(readFileSync(path.join(src, file), "utf8"))) {
        if (!hits.some((have) => have.kind === hit.kind && have.key === hit.key)) hits.push(hit);
      }
    }
    for (const file of tablePaths(src)) tables.push(readFileSync(file, "utf8"));
    const fixtures = readdirSync(folder);
    problems.push(...constantProblems(crate.name, hits, tables.join("\n"), allowed, fixtures, fixturesByCrate));
  }
  return problems;
}

function tablePaths(dir: string): string[] {
  const found: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) found.push(...tablePaths(full));
    else if (entry.name === "wire_vectors.rs") found.push(full);
  }
  return found;
}
