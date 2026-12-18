import { describe, expect, test } from 'bun:test'
import { assertSendablePatch, parseSafeJson } from './json.ts'

describe('parseSafeJson', () => {
  test('the largest safe integer, zero and a negative bound parse', () => {
    expect(parseSafeJson('{"a":9007199254740991,"b":0,"c":-9007199254740991}')).toEqual({
      a: Number.MAX_SAFE_INTEGER,
      b: 0,
      c: -Number.MAX_SAFE_INTEGER,
    })
  })

  test('one above the bound is refused, and so is the largest u64', () => {
    expect(() => parseSafeJson('{"a":9007199254740992}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":18446744073709551615}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":-9007199254740992}')).toThrow(RangeError)
  })

  test('the same value written as a float, an exponent or an overflow is refused', () => {
    expect(() => parseSafeJson('{"a":9007199254740992.0}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":1e16}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":1e300}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":1e999}')).toThrow(RangeError)
  })

  test('a top-level number is checked too, and the error says the document', () => {
    expect(parseSafeJson('5')).toBe(5)
    expect(() => parseSafeJson('9007199254740992')).toThrow('the document')
  })

  test('a fraction passes, and so does a long digit run inside a string', () => {
    const key = '9'.repeat(64)
    expect(parseSafeJson(`{"${key}":{"ratio":1.5,"text":"18446744073709551615"}}`)).toEqual({
      [key]: { ratio: 1.5, text: '18446744073709551615' },
    })
  })

  test('the error names the path of the number, through objects and arrays', () => {
    expect(() => parseSafeJson('{"peers":[{"n":[1,2,{"x":9007199254740993}]}]}')).toThrow('peers.0.n.2.x')
  })

  test('the value of an app is left alone and the engine fields around it are not', () => {
    const isApp = (path: readonly (string | number)[]) => path.length === 1 && path[0] === 'document'
    const frame = '{"kind":"state_changed","document":{"n":18446744073709551615,"f":1e300},"seq":1}'
    expect(parseSafeJson(frame, isApp)).toEqual({
      kind: 'state_changed',
      document: { n: 18446744073709552000, f: 1e300 },
      seq: 1,
    })
    expect(() => parseSafeJson('{"kind":"state_changed","document":{},"seq":9007199254740992}', isApp)).toThrow('seq')
  })

  test('text that is no JSON is a SyntaxError', () => {
    expect(() => parseSafeJson('{')).toThrow(SyntaxError)
  })
})

describe('assertSendablePatch', () => {
  test('an integer of 2^53 or more below 1e21 is refused, either sign, at any depth', () => {
    expect(() => assertSendablePatch({ n: 2 ** 53 })).toThrow(RangeError)
    expect(() => assertSendablePatch({ n: -(2 ** 53) })).toThrow(RangeError)
    expect(() => assertSendablePatch({ n: 1e20 })).toThrow('n')
    expect(() => assertSendablePatch({ a: [{ b: 2 ** 60 }] })).toThrow('a.0.b')
  })

  test('the largest safe integer, fractions and floats written with an exponent pass', () => {
    expect(() =>
      assertSendablePatch({ a: Number.MAX_SAFE_INTEGER, b: 1.5, c: 1e21, d: 1e300, e: null, f: 'text', g: true }),
    ).not.toThrow()
  })

  test('a NaN or an infinity is refused, and a BigInt', () => {
    expect(() => assertSendablePatch({ n: Number.NaN })).toThrow(RangeError)
    expect(() => assertSendablePatch({ n: Number.NEGATIVE_INFINITY })).toThrow(RangeError)
    expect(() => assertSendablePatch({ n: 1n })).toThrow(TypeError)
  })

  test('JSON writes 2^53 as an integer token, which is why it is refused', () => {
    expect(JSON.stringify({ n: 2 ** 53 })).toBe('{"n":9007199254740992}')
    expect(JSON.stringify({ n: 1e21 })).toBe('{"n":1e+21}')
  })
})
