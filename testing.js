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
  const meters = new Map();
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
  function meterState(base, pauseAtStartup) {
    let state = meters.get(base);
    if (!state) {
      state = {
        total: 0,
        generation: 1,
        startedAt: clock.now(),
        paused: Boolean(pauseAtStartup),
        pausedGroups: new Set(),
        buckets: new Map(),
        groups: new Map(),
        groupStarts: new Map(),
        groupGenerations: new Map(),
        lastReportedSlots: new Map()
      };
      meters.set(base, state);
    }
    return state;
  }
  function adjustGroup(state, group, delta) {
    const next = (state.groups.get(group) || 0) + delta;
    if (next <= 0) {
      state.groups.delete(group);
      state.groupStarts.delete(group);
    } else state.groups.set(group, next);
  }
  function clearMeter(state) {
    state.total = 0;
    state.buckets.clear();
    state.groups.clear();
    state.groupStarts.clear();
    state.pausedGroups.clear();
    state.groupGenerations.clear();
    state.lastReportedSlots.clear();
    state.paused = false;
    state.startedAt = clock.now();
    state.generation += 1;
  }
  function meterSnapshot(state, now, reportedTo = now) {
    const groups = [...state.groups]
      .sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1))
      .slice(0, 1000)
      .map(([group, count]) => [group, count, state.groupStarts.get(group) || now]);
    return {
      now,
      total: state.total,
      generation: state.generation,
      startedAt: state.startedAt,
      paused: state.paused,
      pausedGroups: [...state.pausedGroups],
      groupGenerations: [...state.groupGenerations],
      reportedTo,
      groups
    };
  }
  function resetMeterGroup(state, group) {
    for (const [second, bucket] of state.buckets) {
      const count = bucket.groups.get(group) || 0;
      if (!count) continue;
      state.total -= count;
      bucket.total -= count;
      bucket.groups.delete(group);
      adjustGroup(state, group, -count);
      if (!bucket.total && !bucket.groups.size) state.buckets.delete(second);
    }
    state.groupStarts.delete(group);
    state.pausedGroups.delete(group);
    state.groupGenerations.set(group, (state.groupGenerations.get(group) || 0) + 1);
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
    async meterFlush(base, { buckets, generation, windowSlots, stepMs, retentionSlots, grouped, pauseAtStartup, report = true }) {
      return guard(() => {
        const now = clock.now();
        const state = meterState(base, pauseAtStartup);
        const nowSlot = Math.floor(now / stepMs);
        const firstSlot = nowSlot - retentionSlots + 1;
        const generationMatches = generation === undefined || generation === null || generation === state.generation;
        if (generationMatches && !state.paused) {
          for (const [inputSlot, count, groups] of buckets) {
            const slot = inputSlot === nowSlot + 1 ? nowSlot : inputSlot;
            if (slot < firstSlot || slot > nowSlot + 1) continue;
            let added = 0;
            let bucket = state.buckets.get(slot);
            if (!bucket) {
              bucket = { total: 0, groups: new Map() };
              state.buckets.set(slot, bucket);
            }
            if (grouped) {
              for (const [group, value, revision = 0] of groups) {
                const currentRevision = state.groupGenerations.get(group) || 0;
                if (revision !== currentRevision || state.pausedGroups.has(group) || value <= 0) continue;
                bucket.groups.set(group, (bucket.groups.get(group) || 0) + value);
                state.groupStarts.set(group, state.groupStarts.get(group) || now);
                adjustGroup(state, group, value);
                added += value;
              }
            } else added = count;
            bucket.total += added;
            state.total += added;
            if (!bucket.total && !bucket.groups.size) state.buckets.delete(slot);
          }
        }
        for (const [slot, bucket] of state.buckets) {
          if (slot >= firstSlot) continue;
          state.total -= bucket.total;
          for (const [group, value] of bucket.groups) adjustGroup(state, group, -value);
          state.buckets.delete(slot);
        }
        let reportReady = false;
        let reportEndSlot = nowSlot - 2;
        let reportedTo = now;
        let total = 0;
        const groups = new Map();
        if (report && generationMatches && !state.paused) {
          const lastReportedSlot = state.lastReportedSlots.get(windowSlots) ?? -1;
          if (reportEndSlot > lastReportedSlot && reportEndSlot >= Math.floor(state.startedAt / stepMs)) {
            reportReady = true;
            state.lastReportedSlots.set(windowSlots, reportEndSlot);
            const reportFirstSlot = reportEndSlot - windowSlots + 1;
            for (const [slot, bucket] of state.buckets) {
              if (slot < reportFirstSlot || slot > reportEndSlot) continue;
              total += bucket.total;
              for (const [group, count] of bucket.groups) groups.set(group, (groups.get(group) || 0) + count);
            }
            reportedTo = (reportEndSlot + 1) * stepMs;
          } else reportEndSlot = -1;
        } else reportEndSlot = -1;
        const snapshot = meterSnapshot(state, now, reportedTo);
        snapshot.reportReady = reportReady;
        snapshot.reportEndSlot = reportEndSlot;
        if (reportReady) {
          snapshot.total = total;
          snapshot.groups = [...groups].map(([group, count]) => [group, count, state.groupStarts.get(group) || now]);
        }
        return snapshot;
      });
    },
    async meterControl(base, { action, group, pauseAtStartup, stepMs = 1000 }) {
      return guard(() => {
        const now = clock.now();
        const state = meterState(base, pauseAtStartup);
        if (action === 'reset') {
          if (group) resetMeterGroup(state, group);
          else clearMeter(state);
        } else if (action === 'pause') {
          if (group) {
            state.pausedGroups.add(group);
            state.groupGenerations.set(group, (state.groupGenerations.get(group) || 0) + 1);
          } else {
            state.paused = true;
            state.generation += 1;
          }
        } else if (action === 'resume') {
          if (group) {
            state.pausedGroups.delete(group);
            state.groupGenerations.set(group, (state.groupGenerations.get(group) || 0) + 1);
          } else {
            state.paused = false;
            state.pausedGroups.clear();
            state.generation += 1;
          }
        }
        return meterSnapshot(state, now, Math.floor(now / stepMs) * stepMs);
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
