/**
 * The Node loader over the built library: a loopback `create` run by `node`,
 * which loads koffi in place of `bun:ffi`. Skipped unless the library is built
 * (`cargo build --release -p habilis-network-ffi`), `node` is on the PATH, and
 * koffi resolves from this package, as the smoke test is skipped without the
 * library. It needs Node 22.6 or later, for `--experimental-strip-types`.
 *
 * The run is a child process, because this test file runs on Bun and the
 * loader picks `bun:ffi` there.
 */

import { describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { discover } from './discover.ts'

const library = discover()
const node = Bun.which('node')
const koffi = resolves('koffi')

describe.skipIf(library.path === null || node === null || !koffi)('the Node loader over the built library', () => {
  test('loopback create on Node reads the identity strings and leaves', () => {
    // A file URL, not a path: on Windows a path starts with a drive letter, which `import()` reads
    // as a URL scheme and refuses.
    const index = new URL('./index.ts', import.meta.url).href
    const script = [
      `const { create } = await import(${JSON.stringify(index)})`,
      `const mesh = await create({ nick: 'node-loader' })`,
      `console.log(JSON.stringify({ id: mesh.id, name: mesh.name, nick: mesh.nick }))`,
      `await mesh.leave()`,
    ].join('\n')
    // A file, not `--eval`: the loader starts a worker thread, which inherits the flags of
    // the process, and `--input-type` refuses any input but `--eval`.
    const dir = mkdtempSync(join(tmpdir(), 'habilis-node-loader-'))
    const file = join(dir, 'create.mjs')
    const run = (() => {
      try {
        writeFileSync(file, script)
        return Bun.spawnSync([node ?? 'node', '--experimental-strip-types', file], {
          env: { ...process.env, HABILIS_NETWORK_LIB: library.path ?? '' },
          timeout: 30000,
        })
      } finally {
        rmSync(dir, { recursive: true, force: true })
      }
    })()
    const stderr = run.stderr.toString()

    expect({
      exitCode: run.exitCode,
      signal: run.signalCode ?? null,
      stderr: run.exitCode === 0 ? '' : stderr,
    }).toEqual({
      exitCode: 0,
      signal: null,
      stderr: '',
    })
    const identity = JSON.parse(run.stdout.toString().trim().split('\n').at(-1) ?? '{}') as Record<string, string>
    expect(identity['nick']).toBe('node-loader')
    expect(identity['name']?.length).toBeGreaterThan(0)
    expect(identity['id']?.length).toBeGreaterThan(0)
  }, 40000)
})

/** True when `specifier` resolves from this module: koffi is an optional peer dependency. */
function resolves(specifier: string): boolean {
  try {
    import.meta.resolve(specifier)
    return true
  } catch {
    return false
  }
}
