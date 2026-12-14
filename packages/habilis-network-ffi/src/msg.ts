/**
 * `habilis_network_msg`, decoded by hand.
 *
 * ```c
 * typedef struct {
 *   char nick[129];
 *   char key[65];
 *   int directed;
 *   size_t len;
 * } habilis_network_msg;
 * ```
 *
 * 208 bytes, alignment 8: `nick` at 0 (a nickname has 128 bytes at most, so each one fits whole),
 * `key` at 129 (64 lowercase hex digits and the NUL), two bytes of padding, `directed` at 196,
 * `len` at 200. The struct has no size field.
 * `crates/habilis-network-ffi/src/ffi/habilis_network_msg.rs` pins the same offsets at compile
 * time.
 *
 * Neither `bun:ffi` nor Deno's FFI decodes C structs at all. koffi could, and
 * deliberately does not, so a change to the layout breaks in exactly one place
 * instead of one place per runtime.
 *
 * 32-bit targets are out of scope — `size_t` is four bytes there and the struct
 * is 204 (nick 0, key 129, directed 196, len 200).
 */

const NICK_OFFSET = 0
const NICK_CAP = 129
const KEY_OFFSET = 129
const KEY_HEX = 64
const KEY_CAP = KEY_HEX + 1
const DIRECTED_OFFSET = 196
const LEN_OFFSET = 200

export const MSG_BYTES = 208

/**
 * Computed rather than assumed, so a big-endian port fails a test instead of
 * reading garbage lengths.
 */
const LITTLE_ENDIAN = new Uint8Array(new Uint32Array([1]).buffer)[0] === 1

const nickDecoder = new TextDecoder('utf-8', { fatal: false })

export interface MsgMeta {
  /** The author's nickname. Two members can use one, so it names no author. */
  readonly nick: string
  /** The author's key, 64 lowercase hex digits: the address of a reply. */
  readonly key: string
  readonly directed: boolean
  /** The text's length in bytes, excluding the NUL. */
  readonly len: number
}

/**
 * Read one `habilis_network_msg` out of a scratch buffer the engine just wrote.
 *
 * @throws if `meta` is not message-sized, or if `nick` has no terminator —
 * `write_nick` writes at most 128 bytes and always writes the NUL, so its absence
 * means the struct is not what we think it is, and reading on would run off the
 * end of the name into the integers. The same holds for `key`, which must be 64 digits before
 * its NUL.
 */
export function decodeMsg(meta: Uint8Array): MsgMeta {
  if (meta.byteLength < MSG_BYTES) {
    throw new RangeError(`a habilis_network_msg is ${MSG_BYTES} bytes, got ${meta.byteLength}`)
  }
  const view = new DataView(meta.buffer, meta.byteOffset, MSG_BYTES)

  const nickBytes = meta.subarray(NICK_OFFSET, NICK_OFFSET + NICK_CAP)
  const terminator = nickBytes.indexOf(0)
  if (terminator < 0) {
    throw new RangeError('a habilis_network_msg nick is not NUL-terminated')
  }

  const keyBytes = meta.subarray(KEY_OFFSET, KEY_OFFSET + KEY_CAP)
  if (keyBytes.indexOf(0) !== KEY_HEX) {
    throw new RangeError('a habilis_network_msg key is not 64 digits and a NUL')
  }

  return {
    nick: nickDecoder.decode(nickBytes.subarray(0, terminator)),
    key: nickDecoder.decode(keyBytes.subarray(0, KEY_HEX)),
    directed: view.getInt32(DIRECTED_OFFSET, LITTLE_ENDIAN) !== 0,
    len: Number(view.getBigUint64(LEN_OFFSET, LITTLE_ENDIAN)),
  }
}

/**
 * Build a `habilis_network_msg` in memory, for a test that stands in for the library.
 */
export function encodeMsg(meta: MsgMeta): Uint8Array {
  const bytes = new Uint8Array(MSG_BYTES)
  const nick = new TextEncoder().encode(meta.nick)
  if (nick.byteLength >= NICK_CAP) {
    throw new RangeError(`a nick is at most ${NICK_CAP - 1} bytes`)
  }
  bytes.set(nick, NICK_OFFSET)
  const key = new TextEncoder().encode(meta.key)
  if (key.byteLength !== KEY_HEX) {
    throw new RangeError(`a key is ${KEY_HEX} hex digits`)
  }
  bytes.set(key, KEY_OFFSET)
  const view = new DataView(bytes.buffer)
  view.setInt32(DIRECTED_OFFSET, meta.directed ? 1 : 0, LITTLE_ENDIAN)
  view.setBigUint64(LEN_OFFSET, BigInt(meta.len), LITTLE_ENDIAN)
  return bytes
}
