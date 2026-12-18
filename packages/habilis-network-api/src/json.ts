/**
 * Reading the JSON of the engine, and writing the patch of the shared state, with the check that an integer is a plain
 * JS number.
 *
 * The engine writes no integer above `Number.MAX_SAFE_INTEGER` (2^53 - 1) into the engine fields of the JSON it hands to
 * JavaScript (a counter saturates at the bound, a hash is masked to 53 bits), and it refuses an integer above the bound
 * in the value of a slice. `JSON.parse` loses precision only at or above 2^53, and a rounded value stays at or above
 * 2^53, so a check of each parsed number is exact: an integer that is not a safe integer in an engine field is a
 * document the engine did not write, and reading it would hand the caller a wrong number.
 *
 * The values of the apps (the state document, the document of a `state_changed` event) are not checked here: a float
 * of any size is a number both sides read the same, and the engine refuses the integer tokens of an app by itself.
 */

/** Where a value is in a document: the keys and the indexes from the root, outermost first. */
export type JsonPath = readonly (string | number)[]

/** Whether the subtree at `path` is the value of an app, which the check leaves alone. */
export type IsAppValue = (path: JsonPath) => boolean

function describe(path: JsonPath): string {
  return path.length === 0 ? 'the document' : path.join('.')
}

/**
 * Refuse an integer above the safe bound, or a number that is not finite, in every engine field of `value`.
 *
 * @throws RangeError naming the path of the first such number.
 */
export function assertSafeNumbers(value: unknown, isAppValue: IsAppValue = () => false, path: JsonPath = []): void {
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
      throw new RangeError(
        `the number at ${describe(path)} is not a plain JS number (an integer above 2^53 - 1, or not finite)`,
      )
    }
    return
  }
  if (value === null || typeof value !== 'object' || isAppValue(path)) {
    return
  }
  for (const [key, nested] of Object.entries(value)) {
    assertSafeNumbers(nested, isAppValue, [...path, Array.isArray(value) ? Number(key) : key])
  }
}

/**
 * `JSON.parse`, then the check of the engine fields (see `assertSafeNumbers`): one parse and one walk.
 *
 * A number with a fraction passes. A hex key or any other string is never looked at.
 *
 * @throws SyntaxError when `text` is no JSON, RangeError when an engine field holds an unsafe number.
 */
export function parseSafeJson(text: string, isAppValue: IsAppValue = () => false): unknown {
  const value: unknown = JSON.parse(text)
  assertSafeNumbers(value, isAppValue)
  return value
}

/**
 * Refuse a merge patch that `JSON.stringify` would write as something other than what the caller means: an integer of
 * 2^53 or more that is written as an integer token (below 1e21), which the engine refuses, a NaN or an infinity
 * (written as `null`, which a merge patch reads as "delete the key"), and a BigInt (which `JSON.stringify` throws on).
 * A float of 1e21 or more is written with an exponent, and stays a float.
 *
 * @throws RangeError or TypeError naming the path of the first such value.
 */
export function assertSendablePatch(value: unknown, path: JsonPath = []): void {
  if (typeof value === 'bigint') {
    throw new TypeError(`the value at ${describe(path)} is a BigInt: write a number below 2^53 or a string`)
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new RangeError(`the value at ${describe(path)} is not finite: JSON would write it as null, a deletion`)
    }
    if (Number.isInteger(value) && Math.abs(value) >= 2 ** 53 && Math.abs(value) < 1e21) {
      throw new RangeError(
        `the integer at ${describe(path)} is 2^53 or more: JSON writes it as an integer token, which the engine refuses`,
      )
    }
    return
  }
  if (value === null || typeof value !== 'object') {
    return
  }
  for (const [key, nested] of Object.entries(value)) {
    assertSendablePatch(nested, [...path, Array.isArray(value) ? Number(key) : key])
  }
}
