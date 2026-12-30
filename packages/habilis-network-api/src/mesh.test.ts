import { describe, expect, test } from 'bun:test'

import type { BackendSink, Opener } from './backend.ts'
import { openMesh } from './mesh.ts'
import type { Mesh, MeshEvent, Message } from './types.ts'

// The member key of the state slices in these fixtures: 64 lowercase hex digits.
const ANA = 'a'.repeat(64)

/** The key of the nth peer of a fixture roster: 64 lowercase hex digits. */
function keyOf(index: number): string {
  return index.toString(16).padStart(64, '0')
}

/** The key of a nickname in a fixture: the same on every roster, so a peer keeps its key. */
function keyFor(nick: string): string {
  return Buffer.from(nick).toString('hex').padEnd(64, '0')
}

function roster(...peers: string[]): string {
  return JSON.stringify({
    peers: peers.map((nickname) => ({
      nickname,
      key: keyFor(nickname),
      last_seen_secs_ago: 1,
      quiet: false,
      reach: 'direct',
      transport: 'unicast',
    })),
    count: peers.length + 1,
  })
}

interface Fake {
  readonly mesh: Mesh
  readonly sink: BackendSink
  readonly sent: { to: string | null; text: string }[]
  readonly sentToKey: { key: string; text: string }[]
  closes: number
  goodbyes: number
  /** The patches that reached the backend. */
  readonly merged: string[]
  /** What the next `stateMerge` resolves with. */
  nextState: string
}

async function fake(
  options: { pushesPresence?: boolean; peers?: string[]; state?: string } = {},
): Promise<Fake> {
  let captured: BackendSink | undefined
  const sent: Fake['sent'] = []
  const sentToKey: Fake['sentToKey'] = []
  const merged: string[] = []
  const handle = {
    sent,
    sentToKey,
    merged,
    closes: 0,
    goodbyes: 0,
    nextState: options.state ?? '{}',
  } as Fake & { mesh: Mesh; sink: BackendSink }

  const open: Opener = (sink) => {
    captured = sink
    return Promise.resolve({
      backend: {
        id: 'mesh-id',
        name: 'a-name',
        nick: 'assigned',
        maxMsg: 1408,
        send: (to, text) => {
          sent.push({ to, text })
          return Promise.resolve()
        },
        sendToKey: (key, text) => {
          sentToKey.push({ key, text })
          return Promise.resolve()
        },
        stateMerge: (patchJson) => {
          merged.push(patchJson)
          return Promise.resolve(handle.nextState)
        },
        close: () => {
          handle.closes += 1
          return Promise.resolve()
        },
        goodbye: () => {
          handle.goodbyes += 1
        },
      },
      rosterJson: roster(...(options.peers ?? [])),
      stateJson: options.state ?? '{}',
      pushesPresence: options.pushesPresence ?? false,
    })
  }

  const mesh = await openMesh(open)
  return Object.assign(handle, { mesh, sink: captured as BackendSink })
}

async function drain<T>(iterable: AsyncIterable<T>, count: number): Promise<T[]> {
  const taken: T[] = []
  for await (const value of iterable) {
    taken.push(value)
    if (taken.length === count) {
      break
    }
  }
  return taken
}

describe('identity and the opening snapshot', () => {
  test('the nickname is the one the engine assigned', async () => {
    const { mesh } = await fake()
    expect(mesh.nick).toBe('assigned')
    expect(mesh.id).toBe('mesh-id')
    expect(mesh.name).toBe('a-name')
    expect(mesh.maxMsg).toBe(1408)
  })

  test('peers and state are populated before the first push', async () => {
    const { mesh } = await fake({ peers: ['ana'], state: `{"${ANA}":{"topic":"standup"}}` })
    expect(mesh.peers.map((peer) => peer.nick)).toEqual(['ana'])
    expect(mesh.state.value).toEqual({ [ANA]: { topic: 'standup' } })
  })

  test('the opening roster is a baseline, not a room full of arrivals', async () => {
    const { mesh, sink } = await fake({ peers: ['ana', 'bo'] })
    const events = drain(mesh.events(), 2)
    sink.roster(roster('ana', 'bo', 'cy'))

    expect(await events).toEqual([
      { kind: 'ready' },
      { kind: 'joined', nick: 'cy', key: keyFor('cy') },
    ])
  })
})

describe('messages', () => {
  test('a message carries its author, its key, its text and whether it was directed', async () => {
    const { mesh, sink } = await fake()
    const messages = drain(mesh.messages(), 2)
    sink.msg({ from: 'ana', key: keyOf(1), text: 'hello', directed: false })
    sink.msg({ from: 'bo', key: keyOf(2), text: 'just you', directed: true })

    expect(await messages).toEqual([
      { from: 'ana', key: keyOf(1), text: 'hello', directed: false },
      { from: 'bo', key: keyOf(2), text: 'just you', directed: true },
    ] satisfies Message[])
  })

  test('two authors with one nickname are told apart by their keys', async () => {
    const { mesh, sink } = await fake()
    const messages = drain(mesh.messages(), 2)
    sink.msg({ from: 'twin', key: keyOf(1), text: 'a', directed: false })
    sink.msg({ from: 'twin', key: keyOf(2), text: 'b', directed: false })

    const [first, second] = await messages
    expect(first?.from).toBe(second?.from)
    expect(first?.key).not.toBe(second?.key)
  })

  test('sendToKey hands the key and the text to the backend, and not the nickname path', async () => {
    const { mesh, sent, sentToKey } = await fake()
    await mesh.sendToKey(keyOf(2), 'for one of two')

    expect(sentToKey).toEqual([{ key: keyOf(2), text: 'for one of two' }])
    expect(sent).toEqual([])
  })

  test('a peer of the roster carries its key', async () => {
    const { mesh } = await fake({ peers: ['ana', 'bo'] })

    expect(mesh.peers.map((peer) => peer.key)).toEqual([keyFor('ana'), keyFor('bo')])
  })

  test('send hands the text and the addressee to the backend', async () => {
    const { mesh, sent } = await fake()
    await mesh.send('hi')
    await mesh.send('psst', { to: 'ana' })

    expect(sent).toEqual([
      { to: null, text: 'hi' },
      { to: 'ana', text: 'psst' },
    ])
  })
})

describe('presence', () => {
  test('a backend that cannot be told gets joins from the roster diff', async () => {
    const { mesh, sink } = await fake({ pushesPresence: false, peers: ['ana'] })
    const events = drain(mesh.events(), 3)
    sink.roster(roster('ana', 'bo'))
    sink.roster(roster('bo'))

    expect(await events).toEqual([
      { kind: 'ready' },
      { kind: 'joined', nick: 'bo', key: keyFor('bo') },
      { kind: 'left', nick: 'ana', key: keyFor('ana') },
    ])
  })

  test('a backend that is told keeps its own events and the diff stays quiet', async () => {
    const { mesh, sink } = await fake({ pushesPresence: true, peers: ['ana'] })
    const events = drain(mesh.events(), 2)
    sink.presence({ kind: 'joined', nick: 'bo', key: keyFor('bo') })
    // The roster catches up afterwards; it must not announce `bo` a second time.
    sink.roster(roster('ana', 'bo'))

    expect(await events).toEqual([{ kind: 'ready' }, { kind: 'joined', nick: 'bo', key: keyFor('bo') }])
    expect(mesh.peers.map((peer) => peer.nick)).toEqual(['ana', 'bo'])
  })

  test('an identical roster is discarded without reparsing', async () => {
    const { mesh, sink } = await fake({ peers: ['ana'] })
    const events = drain(mesh.events(), 2)
    sink.roster(roster('ana'))
    sink.roster(roster('ana', 'bo'))

    expect(await events).toEqual([{ kind: 'ready' }, { kind: 'joined', nick: 'bo', key: keyFor('bo') }])
  })

  test('an unreadable roster is an error and the old one survives', async () => {
    const { mesh, sink } = await fake({ peers: ['ana'] })
    const events = drain(mesh.events(), 2)
    sink.roster('{"error":"the loop stopped"}')

    const [, second] = await events
    expect(second?.kind).toBe('error')
    expect(mesh.peers.map((peer) => peer.nick)).toEqual(['ana'])
  })

  test('a roster with an integer above 2^53 - 1 is an error and the old one survives', async () => {
    const { mesh, sink } = await fake({ peers: ['ana'] })
    const events = drain(mesh.events(), 2)
    sink.roster(
      `{"peers":[{"nickname":"bo","key":"${keyFor('bo')}","last_seen_secs_ago":9007199254740992,"quiet":true,"reach":"direct","transport":"udp"}]}`,
    )

    const [, second] = await events
    expect(second?.kind).toBe('error')
    expect(mesh.peers.map((peer) => peer.nick)).toEqual(['ana'])
  })
})

describe('state', () => {
  test('the numbers of an app are not checked: a float of any size is a value', async () => {
    const { mesh, sink } = await fake({ state: `{"${ANA}":{"a":1}}` })
    const changes = drain(mesh.state.changes(), 1)
    sink.state(`{"${ANA}":{"nanos":1766000000000000000,"big":1e300,"edge":9007199254740992.0}}`)

    expect(await changes).toEqual([{ [ANA]: { nanos: 1766000000000000000, big: 1e300, edge: 9007199254740992 } }])
  })

  test('a patch that JSON would write as an integer token above 2^53 - 1 is refused, and nothing is sent', async () => {
    const handle = await fake({ state: '{}' })
    handle.nextState = '{}'
    for (const bad of [2 ** 53, -(2 ** 53), 1e20, 2 ** 60]) {
      await expect(handle.mesh.state.merge({ n: bad })).rejects.toThrow(RangeError)
    }
    await expect(handle.mesh.state.merge({ deep: { list: [1, { n: 2 ** 53 }] } })).rejects.toThrow('deep.list.1.n')
    expect(handle.merged).toEqual([])
  })

  test('a patch with a NaN, an infinity or a BigInt is refused: null would delete the key', async () => {
    const handle = await fake({ state: '{}' })
    await expect(handle.mesh.state.merge({ n: Number.NaN })).rejects.toThrow(RangeError)
    await expect(handle.mesh.state.merge({ n: Number.POSITIVE_INFINITY })).rejects.toThrow(RangeError)
    await expect(handle.mesh.state.merge({ n: 10n })).rejects.toThrow(TypeError)
    expect(handle.merged).toEqual([])
  })

  test('a patch of safe integers, fractions and floats of 1e21 or more goes through', async () => {
    const handle = await fake({ state: '{}' })
    handle.nextState = `{"${ANA}":{"n":1}}`
    await handle.mesh.state.merge({ a: Number.MAX_SAFE_INTEGER, b: -Number.MAX_SAFE_INTEGER, c: 1.5, d: 1e21, e: 1e300 })

    expect(handle.merged.length).toBe(1)
  })

  test('merge resolves before the value is readable back', async () => {
    const handle = await fake({ state: '{}' })
    handle.nextState = `{"${ANA}":{"topic":"lunch"}}`
    await handle.mesh.state.merge({ topic: 'lunch' })

    expect(handle.mesh.state.value).toEqual({ [ANA]: { topic: 'lunch' } })
  })

  test('a change reaches every changes() iterator', async () => {
    const { mesh, sink } = await fake()
    const changes = drain(mesh.state.changes(), 1)
    sink.state(`{"${ANA}":{"topic":"standup"}}`)

    expect(await changes).toEqual([{ [ANA]: { topic: 'standup' } }])
  })

  test('an unchanged document is not a change', async () => {
    const { mesh, sink } = await fake({ state: `{"${ANA}":{"a":1}}` })
    const changes = drain(mesh.state.changes(), 1)
    sink.state(`{"${ANA}":{"a":1}}`)
    sink.state(`{"${ANA}":{"a":2}}`)

    expect(await changes).toEqual([{ [ANA]: { a: 2 } }])
  })

  test('the value is frozen all the way down', async () => {
    const { mesh, sink } = await fake()
    sink.state(`{"${ANA}":{"nested":{"key":"value"}}}`)

    expect(Object.isFrozen(mesh.state.value)).toBe(true)
    expect(Object.isFrozen((mesh.state.value[ANA] as { nested: object }).nested)).toBe(true)
  })
})

describe('lifecycle', () => {
  test('ready is replayed, so it is observable at all', async () => {
    const { mesh } = await fake()
    expect(await drain(mesh.events(), 1)).toEqual([{ kind: 'ready' }])
  })

  test('an events() iterator opened after close reports closed and ends', async () => {
    const { mesh } = await fake()
    await mesh.leave()

    const seen: MeshEvent[] = []
    for await (const event of mesh.events()) {
      seen.push(event)
    }
    expect(seen).toEqual([{ kind: 'closed', reason: 'left the mesh' }])
  })

  test('leaving ends the message stream', async () => {
    const { mesh } = await fake()
    const messages = mesh.messages()
    await mesh.leave()

    const seen: Message[] = []
    for await (const message of messages) {
      seen.push(message)
    }
    expect(seen).toEqual([])
  })

  test('leave is idempotent and closes the backend once', async () => {
    const handle = await fake()
    await handle.mesh.leave()
    await handle.mesh.leave()

    expect(handle.closes).toBe(1)
  })

  test('goodbye leaves at once, in the same stack, and the mesh is gone after it', async () => {
    const handle = await fake()
    const { mesh } = handle
    mesh.goodbye()

    expect(handle.goodbyes).toBe(1)
    await expect(mesh.send('late')).rejects.toThrow(/has been left/)
    await expect(mesh.sendToKey('0'.repeat(64), 'late')).rejects.toThrow(/has been left/)
    await expect(mesh.state.merge({ a: { b: 1 } })).rejects.toThrow(/has been left/)
  })

  test('goodbye repeats, and comes after leave, with no second call to the backend', async () => {
    const twice = await fake()
    twice.mesh.goodbye()
    twice.mesh.goodbye()
    await twice.mesh.leave()

    expect(twice.goodbyes).toBe(1)
    expect(twice.closes).toBe(0)

    const after = await fake()
    await after.mesh.leave()
    after.mesh.goodbye()

    expect(after.closes).toBe(1)
    expect(after.goodbyes).toBe(0)
  })

  test('goodbye while leave waits on the backend still reaches the backend once', async () => {
    const handle = await fake()
    const leaving = handle.mesh.leave()
    handle.mesh.goodbye()
    await leaving

    expect(handle.goodbyes).toBe(1)
    expect(handle.closes).toBe(1)
  })

  test('sending after leaving is refused with a reason', async () => {
    const { mesh } = await fake()
    await mesh.leave()

    await expect(mesh.send('hi')).rejects.toThrow(/has been left/)
  })

  test('a backend-reported failure is an error, and the mesh stays open', async () => {
    const { mesh, sink } = await fake()
    const events = drain(mesh.events(), 2)
    sink.failed('habilis_network_msg_recv failed: out of memory')

    expect(await events).toEqual([
      { kind: 'ready' },
      { kind: 'error', message: 'habilis_network_msg_recv failed: out of memory' },
    ])
    await mesh.send('still works')
  })

  test('a backend that closes underneath us ends every stream once', async () => {
    const { mesh, sink } = await fake()
    const events = drain(mesh.events(), 2)
    sink.closed('the worker exited')
    sink.closed('and again')

    expect(await events).toEqual([
      { kind: 'ready' },
      { kind: 'closed', reason: 'the worker exited' },
    ])
  })

  test('await using disposes the mesh', async () => {
    const handle = await fake()
    {
      await using disposable = handle.mesh
      expect(disposable.id).toBe('mesh-id')
    }
    expect(handle.closes).toBe(1)
  })
})
