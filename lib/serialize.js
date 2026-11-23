'use strict';

/**
 * FLC-RTY-2: a retried msg lives in Redis as JSON. Buffers become base64 with a marker,
 * req/res and functions are dropped (reported back so the node can warn), cycles are cut.
 */

const BUFFER_TAG = '__redkernBuffer';
const DROPPED_TOP = new Set(['req', 'res', '_msgid']);

function serializeMsg(msg) {
  const dropped = [];
  const seen = new WeakSet();

  function walk(value, path) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
    if (typeof value === 'number') return Number.isFinite(value) ? value : null;
    if (typeof value === 'bigint') return value.toString();
    if (typeof value === 'undefined') return undefined;
    if (typeof value === 'function' || typeof value === 'symbol') {
      dropped.push(path);
      return undefined;
    }
    if (Buffer.isBuffer(value)) return { [BUFFER_TAG]: value.toString('base64') };
    if (value instanceof Date) return value.toISOString();
    if (seen.has(value)) {
      dropped.push(path);
      return undefined;
    }
    seen.add(value);
    let out;
    if (Array.isArray(value)) {
      out = value.map((item, index) => {
        const next = walk(item, `${path}[${index}]`);
        return next === undefined ? null : next;
      });
    } else {
      out = {};
      for (const [key, item] of Object.entries(value)) {
        const next = walk(item, path ? `${path}.${key}` : key);
        if (next !== undefined) out[key] = next;
      }
    }
    seen.delete(value);
    return out;
  }

  const copy = {};
  for (const [key, value] of Object.entries(msg)) {
    if (DROPPED_TOP.has(key)) {
      if (key !== '_msgid') dropped.push(key);
      continue;
    }
    const next = walk(value, key);
    if (next !== undefined) copy[key] = next;
  }
  return { json: JSON.stringify(copy), dropped };
}

function deserializeMsg(json) {
  return JSON.parse(json, (_key, value) => {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      const keys = Object.keys(value);
      if (keys.length === 1 && keys[0] === BUFFER_TAG && typeof value[BUFFER_TAG] === 'string') {
        return Buffer.from(value[BUFFER_TAG], 'base64');
      }
    }
    return value;
  });
}

module.exports = { serializeMsg, deserializeMsg };
