/**
 * Parsing the JSON documents of the engine, with the check that every integer of them is a plain JS number.
 *
 * The engine writes no integer above `Number.MAX_SAFE_INTEGER` (2^53 - 1) into the JSON it hands to JavaScript: a
 * counter saturates at the bound, and a hash is masked to 53 bits. `JSON.parse` loses precision only at or above
 * 2^53, and a rounded value stays at or above 2^53, so a check of each parsed number is exact: an integer that is not
 * a safe integer is a document the engine did not write, and reading it would hand the caller a wrong number.
 */

/**
 * `JSON.parse`, refusing a number that is an integer above the safe bound, or no finite number at all.
 *
 * A number with a fraction passes: an app may write one into the shared state. A hex key or any other string never
 * counts, because only numbers are checked, after the parse.
 *
 * @throws SyntaxError when `text` is no JSON, RangeError when a number is an unsafe integer or not finite.
 */
export function parseSafeJson(text: string): unknown {
  return JSON.parse(text, (key, value: unknown) => {
    if (typeof value === 'number' && (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))) {
      throw new RangeError(
        `the number at "${key}" is not a plain JS number (an integer above 2^53 - 1, or not finite)`,
      )
    }
    return value
  })
}
