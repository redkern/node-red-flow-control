'use strict';

/**
 * FLC-NFR-3 (KIT-TEST-1, KIT-CRD-9): in-memory backend for flows with flow-control nodes.
 * Not imported by node code. `install(RED, options)` makes every redkern-flowctl-config
 * node in that runtime use the fake instead of Redis; flows do not change.
 */

const { createFakeCoord, createVirtualClock } = require('@redkern/node-red-kit/testing');
const { setBackendFactory } = require('./lib/backend-factory.js');

function downError() {
  return Object.assign(new Error('connect ECONNREFUSED (fake backend down)'), { code: 'ECONNREFUSED' });
}

/**
 * @param {{ clock?: { now(): number } }} [options]
 */
function createFakeBackend(options = {}) {
  const clock = options.clock || { now: () => Date.now() };
  const coord = createFakeCoord({ clock });
  /** @type {Map<string, { value: any, expiresAt?: number }>} */
  const store = new Map();
  let down = false;
  const calls = { total: 0 };

  function get(key) {
    const entry = store.get(key);
    if (entry && entry.expiresAt !== undefined && entry.expiresAt <= clock.now()) {
      store.delete(key);
      return undefined;
    }
    return entry;
  }
  async function guard(fn) {
    calls.total += 1;
    if (down) throw downError();
    return fn();
  }
  function wrap(target) {
    const out = {};
    for (const name of Object.keys(target)) {
      const fn = target[name];
      if (typeof fn !== 'function') continue;
      out[name] = (...args) => {
        if (down && name !== 'semaphore' && name !== 'delayedQueue') {
          calls.total += 1;
          return Promise.reject(downError());
        }
        const result = fn.apply(target, args);
        if (result && typeof result.then === 'function') return guard(() => result);
        return result && typeof result === 'object' ? wrap(result) : result;
      };
    }
    return Object.freeze(out);
  }
  const guardedCoord = wrap(coord);

  return {
    coord: guardedCoord,
    clock,
    calls,
    setDown(value) { down = Boolean(value); },
    ready: () => !down,
    async setNx(key, value, ttlMs) {
      return guard(() => {
        if (get(key)) return false;
        store.set(key, { value, expiresAt: clock.now() + ttlMs });
        return true;
      });
    },
    async releaseSimple(key, token) {
      return guard(() => {
        if (get(key)?.value !== `d:${token}`) return false;
        store.delete(key);
        return true;
      });
    },
    async meterFlush(base, { buckets, reportStart, ttlMs }) {
      return guard(() => {
        const now = clock.now();
        for (const [start, count, groups] of buckets) {
          const key = `${base}:${start}`;
          if (count > 0) {
            const entry = get(key) || { value: 0 };
            entry.value += count;
            entry.expiresAt = now + ttlMs;
            store.set(key, entry);
          }
          if (groups.length) {
            const entry = get(`${key}:g`) || { value: new Map() };
            for (const [group, value] of groups) entry.value.set(group, (entry.value.get(group) || 0) + value);
            entry.expiresAt = now + ttlMs;
            store.set(`${key}:g`, entry);
          }
        }
        if (reportStart === undefined || reportStart < 0) return { now, total: -1, groups: [] };
        const total = get(`${base}:${reportStart}`)?.value || 0;
        const reportGroups = [...(get(`${base}:${reportStart}:g`)?.value || new Map())];
        return { now, total, groups: reportGroups };
      });
    },
    async statsFlush(key, fields, ttlMs) {
      return guard(() => {
        const entry = get(key) || { value: {} };
        for (const [field, value] of Object.entries(fields)) entry.value[field] = (entry.value[field] || 0) + value;
        entry.expiresAt = clock.now() + ttlMs;
        store.set(key, entry);
      });
    },
    async readStats(key) {
      return guard(() => ({ ...(get(key)?.value || {}) }));
    },
    async readString(key) {
      return guard(() => {
        const entry = get(key);
        if (!entry) return { value: null, ttlMs: -2 };
        return { value: String(entry.value), ttlMs: entry.expiresAt === undefined ? -1 : entry.expiresAt - clock.now() };
      });
    },
    async readZset() { return guard(() => []); },
    async readHash() { return guard(() => ({})); },
    async del(...keys) {
      return guard(() => keys.reduce((count, key) => count + (store.delete(key) ? 1 : 0), 0));
    }
  };
}

/**
 * Replace the Redis backend for every flowctl config node created afterwards in this RED runtime.
 * @param {any} RED
 * @param {{ backend?: ReturnType<typeof createFakeBackend>, clock?: { now(): number } }} [options]
 */
function install(RED, options = {}) {
  const backend = options.backend || createFakeBackend({ clock: options.clock });
  setBackendFactory(RED, () => backend);
  return backend;
}

function uninstall(RED) {
  setBackendFactory(RED, undefined);
}

module.exports = { createFakeBackend, createVirtualClock, install, uninstall };
