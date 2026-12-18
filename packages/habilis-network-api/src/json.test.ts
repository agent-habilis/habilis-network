import { describe, expect, test } from 'bun:test'
import { parseSafeJson } from './json.ts'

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

  test('a number that overflows to a large integer or to infinity is refused', () => {
    expect(() => parseSafeJson('{"a":1e300}')).toThrow(RangeError)
    expect(() => parseSafeJson('{"a":1e999}')).toThrow(RangeError)
  })

  test('a fraction passes, and so does a long digit run inside a string', () => {
    const key = '9'.repeat(64)
    expect(parseSafeJson(`{"${key}":{"ratio":1.5,"text":"18446744073709551615"}}`)).toEqual({
      [key]: { ratio: 1.5, text: '18446744073709551615' },
    })
  })

  test('a number deep in an array or an object is found', () => {
    expect(() => parseSafeJson('{"peers":[{"n":[1,2,{"x":9007199254740993}]}]}')).toThrow(RangeError)
  })

  test('text that is no JSON is a SyntaxError', () => {
    expect(() => parseSafeJson('{')).toThrow(SyntaxError)
  })
})
