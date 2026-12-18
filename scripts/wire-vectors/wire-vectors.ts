#!/usr/bin/env bun
// Wire vectors (AGENTS.md > Newtypes > Wire format). A wire form is pinned by a fixture file under a crate's
// `wire-vectors/`, and the crate's `wire_vectors.rs` tables hold one row for each. Two rules are checked here:
//   G1  A pull request that MODIFIES or DELETES a fixture adds a line to WIRE-CHANGES.md that names it. A new
//       fixture needs no line.
//   G2  No `.json` fixture holds an integer above 2^53 - 1 (Number.MAX_SAFE_INTEGER, in absolute value): a JavaScript reader would round it. A fixture
//       whose name says that it is refused (`above-bound` or `refused` in the name) is the one place where such a number is pinned.
//   G3  Every wire constant, label and postcard call of a crate that has fixtures is named by a table or by a line of `not-wire.txt`
//       (constants.ts).
//   G4  Every fixture is named by a `wire_vectors.rs` table of its crate (any module under src/), and every fixture a table names exists.
// `wire-vectors.test.ts` plants a case of each kind.

import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { checkConstants } from "./constants.ts";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const VECTORS = /^crates\/[^/]+\/wire-vectors\/[^/]+$/;

export type Change = { status: "M" | "D"; file: string };

// The fixtures that `git diff --name-status` shows as modified or deleted. An added one needs no line, and a rename
// is a delete of the old name plus an add of the new one.
export function changedFixtures(nameStatus: string): Change[] {
  const changes: Change[] = [];
  for (const line of nameStatus.split("\n")) {
    const [status = "", first = ""] = line.split("\t");
    if (status.startsWith("R") && VECTORS.test(first)) changes.push({ status: "D", file: first });
    else if ((status === "M" || status === "D") && VECTORS.test(first)) changes.push({ status, file: first });
  }
  return changes;
}

// The lines that a diff of WIRE-CHANGES.md adds.
export function addedLines(diff: string): string[] {
  return diff
    .split("\n")
    .filter((line) => line.startsWith("+") && !line.startsWith("+++"))
    .map((line) => line.slice(1));
}

// The changed fixtures that no added line names, by path or by file name.
export function unnamed(changes: Change[], added: string[]): Change[] {
  return changes.filter(({ file }) => {
    const name = path.basename(file);
    return !added.some((line) => line.includes(file) || line.includes(name));
  });
}

// The fixtures in `files` that the table `source` does not name, and the files that the table names and `files` lacks.
export function tableProblems(files: string[], source: string): { orphans: string[]; dead: string[] } {
  const named = new Set<string>();
  for (const match of source.matchAll(/wire-vectors\/([A-Za-z0-9._-]+)/g)) named.add(match[1] ?? "");
  const held = new Set(files);
  return {
    orphans: files.filter((file) => !named.has(file)).sort(),
    dead: [...named].filter((file) => !held.has(file)).sort(),
  };
}

const MAX_SAFE = 9007199254740991n;

// The integer tokens of a JSON text that are above 2^53 - 1 in absolute value, as written. Strings are skipped (a hex hash is a string, not a number), and a
// number with a fraction or an exponent is not an integer token.
export function unsafeIntegers(text: string): string[] {
  const found: string[] = [];
  let at = 0;
  while (at < text.length) {
    const char = text[at] ?? "";
    if (char === '"') {
      at++;
      while (at < text.length && text[at] !== '"') at += text[at] === "\\" ? 2 : 1;
      at++;
    } else if (char === "-" || (char >= "0" && char <= "9")) {
      const start = at;
      at++;
      while (at < text.length && /[0-9.eE+-]/.test(text[at] ?? "")) at++;
      const token = text.slice(start, at);
      if (/^-?[0-9]+$/.test(token)) {
        const magnitude = BigInt(token.replace("-", ""));
        if (magnitude > MAX_SAFE) found.push(token);
      }
    } else {
      at++;
    }
  }
  return found;
}

// The fixtures that say in their name that they are refused: the one place where an unsafe integer is pinned.
export function isRefusalFixture(file: string): boolean {
  return /above-bound|refused/.test(file);
}

// G2: a `.json` fixture with an integer above the bound, that is not a refusal fixture.
function checkSafeIntegers(): number {
  let problems = 0;
  const crates = readdirSync(path.join(ROOT, "crates"), { withFileTypes: true }).filter((entry) => entry.isDirectory());
  for (const crate of crates) {
    const dir = path.join(ROOT, "crates", crate.name, "wire-vectors");
    if (!existsSync(dir)) continue;
    for (const file of readdirSync(dir).filter((name) => name.endsWith(".json") && !isRefusalFixture(name))) {
      for (const token of unsafeIntegers(readFileSync(path.join(dir, file), "utf8"))) {
        console.log(`wire-vectors: crates/${crate.name}/wire-vectors/${file} holds the integer ${token}, above 2^53 - 1, which JavaScript cannot read exactly (G2). Name a refusal fixture \`-above-bound\` or \`-refused\`.`);
        problems++;
      }
    }
  }
  return problems;
}

function git(args: string[]): string {
  // The fuzz corpora make a diff of thousands of files, past the default 1 MiB of output.
  const proc = spawnSync("git", args, { cwd: ROOT, encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
  if (proc.status !== 0) throw new Error(`git ${args.join(" ")}: ${proc.stderr}`);
  return proc.stdout;
}

// The files named `wire_vectors.rs` anywhere under a crate's src/: a crate may hold more than one table (one for each module that
// owns wire forms), and the fixtures are named by the union of them.
function tablesOf(dir: string): string[] {
  const found: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) found.push(...tablesOf(full));
    else if (entry.name === "wire_vectors.rs") found.push(full);
  }
  return found;
}

function checkTables(): number {
  let problems = 0;
  const crates = readdirSync(path.join(ROOT, "crates"), { withFileTypes: true }).filter((entry) => entry.isDirectory());
  for (const crate of crates) {
    const dir = path.join(ROOT, "crates", crate.name, "wire-vectors");
    const src = path.join(ROOT, "crates", crate.name, "src");
    const tables = existsSync(src) ? tablesOf(src) : [];
    const hasDir = existsSync(dir);
    if (!hasDir && tables.length === 0) continue;
    if (hasDir !== (tables.length > 0)) {
      console.log(`wire-vectors: crates/${crate.name} has ${hasDir ? "fixtures and no wire_vectors.rs table" : "a table and no wire-vectors/ folder"} (G4).`);
      problems++;
      continue;
    }
    const files = readdirSync(dir).filter((name) => !name.startsWith("."));
    const source = tables.map((table) => readFileSync(table, "utf8")).join("\n");
    const { orphans, dead } = tableProblems(files, source);
    for (const file of orphans) {
      console.log(`wire-vectors: crates/${crate.name}/wire-vectors/${file} is named by no row of a wire_vectors.rs table (G4).`);
      problems++;
    }
    for (const file of dead) {
      console.log(`wire-vectors: a wire_vectors.rs table of crates/${crate.name} names ${file}, which does not exist (G4).`);
      problems++;
    }
  }
  return problems;
}

// The base of a pull request is `WIRE_VECTORS_BASE` (a ref such as `origin/main`); with none set there is no diff to read.
function checkChanges(): number {
  const base = process.env.WIRE_VECTORS_BASE;
  if (!base) {
    console.log("wire-vectors: WIRE_VECTORS_BASE is not set, so G1 has no diff to read and is skipped.");
    return 0;
  }
  const changes = changedFixtures(git(["diff", "--name-status", `${base}...HEAD`]));
  if (changes.length === 0) return 0;
  const added = addedLines(git(["diff", "-U0", `${base}...HEAD`, "--", "WIRE-CHANGES.md"]));
  const missing = unnamed(changes, added);
  for (const { status, file } of missing) {
    console.log(`wire-vectors: ${file} is ${status === "D" ? "deleted" : "modified"} and no line added to WIRE-CHANGES.md names it (G1). Add a line: date, file, why.`);
  }
  return missing.length;
}

// G3: a wire constant, a label or a postcard call that no table names and no line of not-wire.txt allows.
function checkWireConstants(): number {
  const problems = checkConstants(ROOT);
  for (const { crate, problem } of problems) console.log(`wire-vectors: crates/${crate}: ${problem}`);
  return problems.length;
}

if (import.meta.main) process.exit(checkTables() + checkChanges() + checkSafeIntegers() + checkWireConstants() > 0 ? 1 : 0);
