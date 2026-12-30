import { describe, expect, test } from 'bun:test'

import type { BackendMsg, MeshEvent } from 'habilis-network-api'

import { openWasm } from './backend.ts'
import type { HabilisNetworkWasmModule, MeshPeerHandle } from './module.ts'

/** A queue whose `take()` waits for the next `put()`. */
class Waiting<T> {
  private items: T[] = []
  private wakers: ((value: T) => void)[] = []

  put(item: T): void {
    const waker = this.wakers.shift()
    if (waker) {
      waker(item)
    } else {
      this.items.push(item)
    }
  }

  take(): Promise<T> {
    const item = this.items.shift()
    if (item !== undefined) {
      return Promise.resolve(item)
    }
    return new Promise((resolve) => this.wakers.push(resolve))
  }
}

const KEY = 'cd'.repeat(32)
/** The shape of the engine: one slice per author, keyed by the author key. */
const STATE = JSON.stringify({ [KEY]: { a: 1 } })

function roster(...nicks: string[]): string {
  return JSON.stringify({
    peers: nicks.map((nickname) => ({
      nickname,
      key: KEY,
      last_seen_secs_ago: 1,
      quiet: false,
      reach: 'direct',
      transport: 'unicast',
    })),
    count: nicks.length + 1,
  })
}

interface Fake {
  msgs: Waiting<string | undefined>
  events: Waiting<string | undefined>
  module: HabilisNetworkWasmModule
  sent: { to: string | undefined; text: string }[]
  sentToKey: { key: string; text: string }[]
  closes: number
  goodbyes: number
  rosterJson: string
}

function fake(): Fake {
  const msgs = new Waiting<string | undefined>()
  const events = new Waiting<string | undefined>()
  const handle: Fake = {
    msgs,
    events,
    sent: [],
    sentToKey: [],
    closes: 0,
    goodbyes: 0,
    rosterJson: roster(),
    module: undefined as unknown as HabilisNetworkWasmModule,
  }
  const peer: MeshPeerHandle = {
    id: () => 'mesh-id',
    nick: () => 'assigned',
    name: () => 'a-name',
    maxMsg: () => 1408,
    send: (to, text) => {
      handle.sent.push({ to, text })
      return Promise.resolve()
    },
    sendToKey: (key, text) => {
      handle.sentToKey.push({ key, text })
      return Promise.resolve()
    },
    nextMsg: () => msgs.take(),
    nextEvent: () => events.take(),
    peersJson: () => Promise.resolve(handle.rosterJson),
    peerCount: () => Promise.resolve(0),
    stateJson: () => Promise.resolve('{}'),
    stateMerge: () => Promise.resolve(STATE),
    close: () => {
      handle.closes += 1
      return Promise.resolve()
    },
    goodbye: () => {
      handle.goodbyes += 1
    },
  }
  handle.module = {
    default: () => Promise.resolve(undefined),
    initTracing: () => {},
    MeshPeer: { open: () => Promise.resolve(peer) },
    StreamNode: {
      bind: () => Promise.reject(new Error('streams are not part of this test')),
      forHash: () => Promise.reject(new Error('streams are not part of this test')),
    },
  }
  return handle
}

async function settle(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 0))
}

describe('openWasm', () => {
  test('opens with the baseline roster and state, pushing presence itself', async () => {
    const wasm = fake()
    wasm.rosterJson = roster('bob')
    const sunk: string[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: (json) => sunk.push(json),
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: () => {},
    })
    expect(opened.backend.id).toBe('mesh-id')
    expect(opened.backend.nick).toBe('assigned')
    expect(opened.backend.maxMsg).toBe(1408)
    expect(opened.pushesPresence).toBe(true)
    expect(opened.rosterJson).toBe(roster('bob'))
    await opened.backend.close()
  })

  test('messages and events reach the sink', async () => {
    const wasm = fake()
    const msgs: BackendMsg[] = []
    const presence: { kind: string; nick: string; key: string }[] = []
    const states: string[] = []
    const extras: MeshEvent[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: (msg) => msgs.push(msg),
      roster: () => {},
      state: (json) => states.push(json),
      presence: (event) => presence.push(event),
      failed: () => {},
      closed: () => {},
      event: (event) => extras.push(event),
    })

    wasm.msgs.put(JSON.stringify({ nick: 'bob', key: KEY, directed: true, text: 'hi' }))
    wasm.events.put(JSON.stringify({ kind: 'joined', nick: 'bob', key: KEY }))
    wasm.events.put(
      JSON.stringify({
        kind: 'state_changed',
        channel: 'state',
        author: 'bob',
        document: { [KEY]: { a: 1 } },
        is_self: false,
      }),
    )
    wasm.events.put(JSON.stringify({ kind: 'quiet', nick: 'bob', key: KEY, last_seen_secs_ago: 99 }))
    await settle()

    expect(msgs).toEqual([{ from: 'bob', key: KEY, text: 'hi', directed: true }])
    expect(presence).toEqual([{ kind: 'joined', nick: 'bob', key: KEY }])
    expect(states).toEqual([STATE])
    expect(extras).toEqual([{ kind: 'quiet', nick: 'bob', key: KEY }])
    await opened.backend.close()
  })

  test('a stalled join reaches the sink, with the text as its message', async () => {
    const wasm = fake()
    const extras: MeshEvent[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: () => {},
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: () => {},
      event: (event) => extras.push(event),
    })

    wasm.events.put(JSON.stringify({ kind: 'join_stalled', cause: 'no_path', text: 'why' }))
    await settle()

    expect(extras).toEqual([{ kind: 'join_stalled', cause: 'no_path', message: 'why' }])
    await opened.backend.close()
  })

  test('an engine field above 2^53 - 1 is a failure, the app document in the frame is not, and the loops go on', async () => {
    const wasm = fake()
    const failures: string[] = []
    const msgs: BackendMsg[] = []
    const extras: MeshEvent[] = []
    const states: string[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: (msg) => msgs.push(msg),
      roster: () => {},
      state: (json) => states.push(json),
      presence: () => {},
      failed: (message) => failures.push(message),
      closed: () => {},
      event: (event) => extras.push(event),
    })

    wasm.events.put(`{"kind":"quiet","nick":"bob","key":"${KEY}","last_seen_secs_ago":9007199254740992}`)
    wasm.msgs.put(`{"nick":"bob","key":"${KEY}","directed":false,"text":"x","n":18446744073709551615}`)
    wasm.events.put(
      `{"kind":"state_changed","channel":"state","author":"bob","is_self":false,"document":{"${KEY}":{"nanos":1766000000000000000,"big":1e300}}}`,
    )
    wasm.events.put(JSON.stringify({ kind: 'quiet', nick: 'bob', key: KEY, last_seen_secs_ago: 9007199254740991 }))
    wasm.msgs.put(JSON.stringify({ nick: 'bob', key: KEY, directed: false, text: 'ok' }))
    await settle()

    expect(failures.length).toBe(2)
    expect(failures[0]).toContain('last_seen_secs_ago')
    expect(states).toEqual([`{"${KEY}":{"nanos":1766000000000000000,"big":1e+300}}`])
    expect(msgs).toEqual([{ from: 'bob', key: KEY, text: 'ok', directed: false }])
    expect(extras).toEqual([{ kind: 'quiet', nick: 'bob', key: KEY }])
    await opened.backend.close()
  })

  test('a drained event queue closes the mesh; close() itself does not', async () => {
    const wasm = fake()
    const closes: string[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: () => {},
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: (reason) => closes.push(reason),
    })
    await opened.backend.close()
    wasm.events.put(undefined)
    wasm.msgs.put(undefined)
    await settle()
    expect(wasm.closes).toBe(1)
    expect(closes).toEqual([])
  })

  test('goodbye reaches the engine in the same stack, with no close and no closed report', async () => {
    const wasm = fake()
    const closes: string[] = []
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: () => {},
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: (reason) => closes.push(reason),
    })
    opened.backend.goodbye()
    expect(wasm.goodbyes).toBe(1)
    wasm.events.put(undefined)
    wasm.msgs.put(undefined)
    await settle()
    expect(wasm.closes).toBe(0)
    expect(closes).toEqual([])
  })

  test('send passes through with the null-to-undefined bridge', async () => {
    const wasm = fake()
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: () => {},
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: () => {},
    })
    await opened.backend.send(null, 'one')
    await opened.backend.send('bob', 'two')
    expect(wasm.sent[0]?.to).toBeUndefined()
    expect(wasm.sent[1]?.to).toBe('bob')
    await opened.backend.close()
  })

  test('sendToKey passes the key through and not the nickname path', async () => {
    const wasm = fake()
    const opened = await openWasm(wasm.module, '{}')({
      msg: () => {},
      roster: () => {},
      state: () => {},
      presence: () => {},
      failed: () => {},
      closed: () => {},
    })
    await opened.backend.sendToKey(KEY, 'for one of two')
    expect(wasm.sentToKey).toEqual([{ key: KEY, text: 'for one of two' }])
    expect(wasm.sent).toEqual([])
    await opened.backend.close()
  })
})
