#!/usr/bin/env bun
// Build the native peer, the wasm page and the WebKit window app.

import { spawnSync } from 'node:child_process'
import { existsSync, mkdirSync, writeFileSync } from 'node:fs'
import path from 'node:path'

const root = import.meta.dirname

function run(cmd: string, args: string[], cwd: string, env: NodeJS.ProcessEnv = process.env): void {
  const proc = spawnSync(cmd, args, { cwd, env, stdio: 'inherit' })
  if (proc.status !== 0) process.exit(proc.status ?? 1)
}

// `ring` is compiled for wasm32, and Apple's clang has no wasm backend.
const env: NodeJS.ProcessEnv = { ...process.env }
for (const clang of ['/opt/homebrew/opt/llvm/bin/clang', '/usr/local/opt/llvm/bin/clang']) {
  if (existsSync(clang)) {
    env.CC_wasm32_unknown_unknown = clang
    break
  }
}

const page = path.join(root, 'page')
run('cargo', ['build', '--release', '-p', 'hidden-tab-peer'], root)
run('cargo', ['build', '--release', '--target', 'wasm32-unknown-unknown'], page, env)
run(
  'wasm-bindgen',
  ['--target', 'web', '--out-dir', 'dist', 'target/wasm32-unknown-unknown/release/hidden_tab_page.wasm'],
  page,
)

const bundle = await Bun.build({
  entrypoints: ['main', 'ticker', 'pacer'].map((name) => path.join(root, 'web/src', `${name}.ts`)),
  outdir: path.join(root, 'web/dist'),
  target: 'browser',
})
if (!bundle.success) {
  for (const log of bundle.logs) console.error(log)
  process.exit(1)
}

const contents = path.join(root, 'out/window.app/Contents')
mkdirSync(path.join(contents, 'MacOS'), { recursive: true })
writeFileSync(
  path.join(contents, 'Info.plist'),
  `<?xml version="1.0"?><plist version="1.0"><dict><key>CFBundleExecutable</key><string>window</string>\
<key>CFBundleIdentifier</key><string>local.hidden-tab.window</string><key>CFBundlePackageType</key><string>APPL</string></dict></plist>`,
)
run('swiftc', ['-O', '-o', path.join(contents, 'MacOS/window'), 'harness/window.swift'], root)
