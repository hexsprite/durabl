import { ObjectId } from 'mongodb'
import { describe, expect, it } from 'vitest'

import { clonePayload } from '../src/backends/clonePayload'

describe('clonePayload', () => {
  it('copies nested objects, arrays, dates and binary data', () => {
    const source = {
      list: [{ n: 1 }],
      at: new Date(0),
      buffer: Buffer.from('abc'),
      bytes: new Uint8Array([1, 2]),
    }
    const copy = clonePayload(source)
    expect(copy).toEqual(source)

    source.list[0]!.n = 2
    source.at.setTime(1)
    source.buffer[0] = 0
    source.bytes[0] = 9
    expect(copy).toEqual({
      list: [{ n: 1 }],
      at: new Date(0),
      buffer: Buffer.from('abc'),
      bytes: new Uint8Array([1, 2]),
    })
  })

  // structuredClone would strip an ObjectId to a plain object and throw on the
  // function, breaking payloads the in-memory backends accepted before.
  it('keeps BSON values, class instances and functions usable', () => {
    class Money {
      constructor(readonly cents: number) {}
    }
    const source = { id: new ObjectId(), price: new Money(5), done: () => 1 }
    const copy = clonePayload(source)
    expect(copy).not.toBe(source)
    expect(copy.id).toBe(source.id)
    expect(copy.price).toBe(source.price)
    expect(copy.done).toBe(source.done)
  })

  it('handles a payload that refers to itself', () => {
    const source: { self?: unknown } = {}
    source.self = source
    const copy = clonePayload(source)
    expect(copy).not.toBe(source)
    expect(copy.self).toBe(copy)
  })

  it('copies a __proto__ key as data', () => {
    const source = JSON.parse('{"__proto__":{"admin":true}}') as object
    const copy = clonePayload(source)
    expect(Object.getPrototypeOf(copy)).toBe(Object.prototype)
    expect(Object.keys(copy)).toEqual(['__proto__'])
  })
})
