#!/usr/bin/env bun
// Sync the version of every workspace-versioned crate across all tracked Cargo.lock files
// (the root workspace lockfile and the standalone example lockfiles checked by `cargo deny --locked`).
// Called by `knope release` after `PrepareRelease` bumps `[workspace.package].version` in Cargo.toml.

import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");

interface WorkspaceManifest {
  workspace?: {
    members?: unknown;
    exclude?: unknown;
    package?: {
      version?: unknown;
    };
  };
}

interface PackageManifest {
  package?: {
    name?: unknown;
    version?: unknown;
  };
}

export interface LockfileSyncResult {
  content: string;
  updatedPackages: number;
}

export interface BumpResult {
  version: string;
  modifiedFiles: string[];
  updatedPackages: number;
}

function parseToml(filePath: string): unknown {
  return Bun.TOML.parse(readFileSync(filePath, "utf8"));
}

function asStringArray(value: unknown, label: string): string[] {
  if (!Array.isArray(value) || !value.every((entry): entry is string => typeof entry === "string")) {
    throw new Error(`${label} must be an array of strings`);
  }
  return value;
}

// Read `[workspace.package].version` from the root `Cargo.toml`.
export function readWorkspaceVersion(root: string): string {
  const manifest = parseToml(path.join(root, "Cargo.toml")) as WorkspaceManifest;
  const version = manifest.workspace?.package?.version;
  if (typeof version !== "string" || version.length === 0) {
    throw new Error("Cargo.toml is missing [workspace.package].version");
  }
  return version;
}

// Discover every workspace member whose manifest declares `version.workspace = true`.
export function discoverWorkspaceVersionedCrates(root: string): Set<string> {
  const manifest = parseToml(path.join(root, "Cargo.toml")) as WorkspaceManifest;
  const members = asStringArray(manifest.workspace?.members, "[workspace].members");
  const excludes = manifest.workspace?.exclude
    ? asStringArray(manifest.workspace.exclude, "[workspace].exclude")
    : [];
  const excludedGlobs = excludes.map((pattern) => new Bun.Glob(pattern));

  const crates = new Set<string>();
  for (const member of members) {
    const manifestGlob = new Bun.Glob(`${member}/Cargo.toml`);
    for (const relManifest of manifestGlob.scanSync({ cwd: root, onlyFiles: true })) {
      const memberDir = path.dirname(relManifest).split(path.sep).join("/");
      if (excludedGlobs.some((glob) => glob.match(memberDir))) continue;

      const memberManifest = parseToml(path.join(root, relManifest)) as PackageManifest;
      const pkg = memberManifest.package;
      if (!pkg || typeof pkg.name !== "string") continue;

      const versionField = pkg.version;
      if (
        typeof versionField === "object" &&
        versionField !== null &&
        "workspace" in versionField &&
        (versionField as { workspace?: unknown }).workspace === true
      ) {
        crates.add(pkg.name);
      }
    }
  }

  if (crates.size === 0) {
    throw new Error("no workspace members with version.workspace = true were found");
  }
  return crates;
}

// Rewrite `version = "..."` inside `[[package]]` blocks belonging to local workspace crates
// (blocks with no `source = ...` field), preserving every other byte verbatim.
export function syncLockfileContent(
  content: string,
  workspaceCrates: ReadonlySet<string>,
  targetVersion: string,
): LockfileSyncResult {
  const lines = content.split("\n");
  let updatedPackages = 0;

  let index = 0;
  while (index < lines.length) {
    const rawLine = lines[index] ?? "";
    const trimmed = rawLine.replace(/\r$/, "");
    if (trimmed !== "[[package]]") {
      index += 1;
      continue;
    }

    const blockStart = index;
    index += 1;
    while (index < lines.length) {
      const nextTrimmed = (lines[index] ?? "").replace(/\r$/, "");
      if (nextTrimmed.startsWith("[")) break;
      index += 1;
    }
    const blockEnd = index;

    let crateName: string | undefined;
    let hasSource = false;
    let versionLineIndex = -1;
    let currentVersion: string | undefined;

    for (let cursor = blockStart + 1; cursor < blockEnd; cursor += 1) {
      const line = (lines[cursor] ?? "").replace(/\r$/, "");
      if (line.startsWith("source = ")) {
        hasSource = true;
      } else if (crateName === undefined) {
        const nameMatch = /^name = "([^"]+)"$/.exec(line);
        if (nameMatch?.[1] !== undefined) crateName = nameMatch[1];
      }
      if (versionLineIndex === -1) {
        const versionMatch = /^version = "([^"]+)"$/.exec(line);
        if (versionMatch?.[1] !== undefined) {
          versionLineIndex = cursor;
          currentVersion = versionMatch[1];
        }
      }
    }

    if (
      !hasSource &&
      crateName !== undefined &&
      workspaceCrates.has(crateName) &&
      versionLineIndex !== -1 &&
      currentVersion !== targetVersion
    ) {
      const originalLine = lines[versionLineIndex] ?? "";
      const suffix = originalLine.endsWith("\r") ? "\r" : "";
      lines[versionLineIndex] = `version = "${targetVersion}"${suffix}`;
      updatedPackages += 1;
    }
  }

  return {
    content: lines.join("\n"),
    updatedPackages,
  };
}

function listTrackedLockfiles(root: string): string[] {
  const proc = spawnSync("git", ["ls-files", "-z", "--", "Cargo.lock", "**/Cargo.lock"], {
    cwd: root,
    encoding: "utf8",
  });
  if (proc.status !== 0) {
    throw new Error(`git ls-files failed: ${proc.stderr ?? ""}`.trim());
  }
  const unique = new Set(
    (proc.stdout ?? "")
      .split("\0")
      .filter((entry) => entry.length > 0),
  );
  return [...unique].sort();
}

export function bumpLockfiles(root: string, stage: boolean): BumpResult {
  const version = readWorkspaceVersion(root);
  const workspaceCrates = discoverWorkspaceVersionedCrates(root);
  const lockfiles = listTrackedLockfiles(root);

  const modifiedFiles: string[] = [];
  let updatedPackages = 0;

  for (const relPath of lockfiles) {
    const absPath = path.join(root, relPath);
    const original = readFileSync(absPath, "utf8");
    const synced = syncLockfileContent(original, workspaceCrates, version);
    if (synced.content !== original) {
      writeFileSync(absPath, synced.content);
      modifiedFiles.push(relPath);
      updatedPackages += synced.updatedPackages;
    }
  }

  if (stage && modifiedFiles.length > 0) {
    const proc = spawnSync("git", ["add", "--", ...modifiedFiles], {
      cwd: root,
      encoding: "utf8",
    });
    if (proc.status !== 0) {
      throw new Error(`git add failed: ${proc.stderr ?? ""}`.trim());
    }
  }

  return { version, modifiedFiles, updatedPackages };
}

function main(): number {
  let stage = false;
  for (const arg of process.argv.slice(2)) {
    if (arg === "--stage") {
      stage = true;
    } else {
      console.error(`bump-lockfiles: unknown argument: ${arg}`);
      return 1;
    }
  }

  const result = bumpLockfiles(DEFAULT_ROOT, stage);
  console.log(
    `bump-lockfiles: synced ${result.updatedPackages} package entries across ${result.modifiedFiles.length} lockfile(s) to ${result.version}`,
  );
  return 0;
}

if (import.meta.main) {
  process.exit(main());
}
