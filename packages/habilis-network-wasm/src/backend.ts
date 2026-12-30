/**
 * The browser backend: a wasm [`MeshPeerHandle`] behind the `habilis-network-api`
 * [`Opener`] seam. Two drain loops carry everything the engine surfaces —
 * messages and events — and a slow roster poll picks up what no event
 * announces (a peer's `transport` lane flipping from `relay-only` to
 * `unicast` once a path is proven, say).
 */

import { parseSafeJson } from 'habilis-network-api'
import type { BackendOpen, BackendSink, JoinStall, JsonPath, Opener } from 'habilis-network-api'

import type { HabilisNetworkWasmModule, MeshPeerHandle } from './module.ts'

/** How often the roster is re-read between events. Dedup is upstream: an
 * identical document is discarded on a string compare before any parse. */
const ROSTER_POLL_MS = 500

/** The document of a `state_changed` event is the app's: the engine fields around it are checked, it is not. */
const isStateDocument = (path: JsonPath): boolean => path.length === 1 && path[0] === 'document'

interface WireMsg {
  nick: string
  key: string
  directed: boolean
  text: string
}

type WireEvent =
  | { kind: 'ready' }
  | { kind: 'joined'; nick: string; key: string }
  | { kind: 'left'; nick: string; key: string }
  /** `last_seen_secs_ago` is a whole number of seconds, at most 2^53 - 1: the engine saturates there. */
  | { kind: 'quiet'; nick: string; key: string; last_seen_secs_ago: number }
  | { kind: 'returned'; nick: string; key: string }
  | { kind: 'join_stalled'; cause: JoinStall; text: string }
  | { kind: 'state_changed'; channel: string; author: string; document: unknown; is_self: boolean }
  | { kind: 'info'; text: string }
  | { kind: 'error'; text: string }

/**
 * Build the [`Opener`] for one membership. `optsJson` is a JSON encoding of
 * `habilis_network::membership::JoinOptions` — the same object the C ABI takes.
 */
export function openWasm(module: HabilisNetworkWasmModule, optsJson: string): Opener {
  return async (sink: BackendSink): Promise<BackendOpen> => {
    const peer = await module.MeshPeer.open(optsJson)
    let closed = false

    const pushRoster = async () => {
      try {
        sink.roster(await peer.peersJson())
      } catch {
        // The loop is gone; the event drain reports it.
      }
    }

    const msgs = async () => {
      for (;;) {
        const json = await peer.nextMsg()
        if (json === undefined || json === null) {
          return
        }
        let msg: WireMsg
        try {
          msg = parseSafeJson(json) as WireMsg
        } catch (error) {
          sink.failed(`unreadable message frame: ${String(error)}`)
          continue
        }
        sink.msg({ from: msg.nick, key: msg.key, text: msg.text, directed: msg.directed })
      }
    }

    const events = async () => {
      for (;;) {
        const json = await peer.nextEvent()
        if (json === undefined || json === null) {
          if (!closed) {
            closed = true
            sink.closed('mesh event loop stopped')
          }
          return
        }
        let event: WireEvent
        try {
          event = parseSafeJson(json, isStateDocument) as WireEvent
        } catch (error) {
          sink.failed(`unreadable event frame: ${String(error)}`)
          continue
        }
        switch (event.kind) {
          case 'ready':
            break
          case 'joined':
          case 'left':
            sink.presence({ kind: event.kind, nick: event.nick, key: event.key })
            await pushRoster()
            break
          case 'quiet':
          case 'returned':
            sink.event?.({ kind: event.kind, nick: event.nick, key: event.key })
            await pushRoster()
            break
          case 'state_changed':
            sink.state(JSON.stringify(event.document))
            break
          case 'join_stalled':
            sink.event?.({ kind: event.kind, cause: event.cause, message: event.text })
            break
          case 'info':
            sink.event?.({ kind: 'info', message: event.text })
            break
          case 'error':
            sink.failed(event.text)
            break
          default: {
            const unhandled: never = event
            void unhandled
          }
        }
      }
    }

    void msgs()
    void events()
    const poll = setInterval(() => {
      if (!closed) {
        void pushRoster()
      }
    }, ROSTER_POLL_MS)

    const [rosterJson, stateJson] = await Promise.all([peer.peersJson(), peer.stateJson()])
    return {
      backend: {
        id: peer.id(),
        name: peer.name(),
        nick: peer.nick(),
        maxMsg: peer.maxMsg(),
        send: (to, text) => peer.send(to ?? undefined, text),
        sendToKey: (key, text) => peer.sendToKey(key, text),
        stateMerge: (patchJson) => peer.stateMerge(patchJson),
        close: async () => {
          closed = true
          clearInterval(poll)
          await peer.close()
        },
        goodbye: () => {
          closed = true
          clearInterval(poll)
          peer.goodbye()
        },
      },
      rosterJson,
      stateJson,
      // The engine surfaces presence itself, join-horizon-gated and
      // exactly-once; a roster diff would announce backlog peers it
      // suppresses on purpose.
      pushesPresence: true,
    }
  }
}

export type { MeshPeerHandle }
