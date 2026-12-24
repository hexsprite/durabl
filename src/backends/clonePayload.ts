/**
 * Copy a job payload, so the in-memory backends isolate it as Mongo does.
 * Mongo stores a copy and returns a fresh one on each read.
 *
 * Arrays, plain objects, dates and binary data are copied. Any other object is
 * shared, because a generic copy would break it: `structuredClone` turns an
 * `ObjectId` into a plain object and throws on a function.
 */
export function clonePayload<T>(value: T): T {
  return copy(value, new Map()) as T
}

function copy(value: unknown, seen: Map<object, unknown>): unknown {
  if (typeof value !== 'object' || value === null) return value
  const known = seen.get(value)
  if (known !== undefined) return known

  if (Array.isArray(value)) {
    const items: unknown[] = []
    seen.set(value, items)
    for (const item of value) items.push(copy(item, seen))
    return items
  }
  if (value instanceof Date) return new Date(value.getTime())
  // Buffer.slice() shares memory, so copy a Buffer explicitly.
  if (Buffer.isBuffer(value)) return Buffer.from(value)
  if (value instanceof Uint8Array) return value.slice()

  const prototype: unknown = Object.getPrototypeOf(value)
  if (prototype !== Object.prototype && prototype !== null) return value
  const fields = Object.create(prototype as object | null) as object
  seen.set(value, fields)
  for (const [key, field] of Object.entries(value)) {
    // defineProperty, because assigning a `__proto__` key would set the prototype.
    Object.defineProperty(fields, key, {
      value: copy(field, seen),
      writable: true,
      enumerable: true,
      configurable: true,
    })
  }
  return fields
}
