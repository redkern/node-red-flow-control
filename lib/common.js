'use strict';

const kit = require('@redkern/node-red-kit');
const { flcError } = require('./keys.js');

const KIND_POLICY = Object.freeze({
  dedupe: 'fail-closed',
  commit: 'fail-closed',
  limit: 'fail-open',
  acquire: 'fail-closed',
  release: 'fail-open',
  retry: 'fail-closed',
  meter: 'fail-open'
});

/** FLC-CFG-4: node setting wins, then the config default, then the default of the node kind. */
function resolvePolicy(kind, nodeValue, configValue) {
  if (nodeValue === 'fail-open' || nodeValue === 'fail-closed') return nodeValue;
  if (configValue === 'fail-open' || configValue === 'fail-closed') return configValue;
  return KIND_POLICY[kind];
}

function isRedisFailure(error) {
  if (!error) return false;
  if (error.code === 'FLC_REDIS_DOWN' || error.code === 'FLC_REDIS_TIMEOUT') return true;
  if (error instanceof TypeError) return false;
  if (typeof error.code === 'string' && error.code.startsWith('FLC_')) return false;
  return true;
}

function redisDown(cause) {
  const error = flcError('FLC_REDIS_DOWN', 'Redis is unavailable');
  if (cause) Object.defineProperty(error, 'cause', { value: cause, enumerable: false });
  return error;
}

/**
 * Runs one Redis decision with the command timeout of the config node (FLC-CFG-4).
 * Any transport failure becomes FLC_REDIS_DOWN; argument errors from coord stay as they are.
 */
async function withRedis(config, fn, msg) {
  const backend = config.backend();
  if (!backend || !backend.ready()) throw redisDown();
  const started = msg && process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING === '1'
    ? process.hrtime.bigint()
    : null;
  try {
    return await kit.withTimeout(Promise.resolve().then(() => fn(backend)), config.commandTimeoutMs, { code: 'FLC_REDIS_TIMEOUT' });
  } catch (error) {
    if (isRedisFailure(error)) throw redisDown(error);
    throw error;
  } finally {
    if (started !== null) {
      meta(msg).redisRequestMs = Number(process.hrtime.bigint() - started) / 1e6;
    }
  }
}

/** Palette metadata lives only in msg.redkern.flowctl (kit standard). */
function meta(msg) {
  if (!msg.redkern || typeof msg.redkern !== 'object' || Array.isArray(msg.redkern)) msg.redkern = {};
  if (!msg.redkern.flowctl || typeof msg.redkern.flowctl !== 'object' || Array.isArray(msg.redkern.flowctl)) msg.redkern.flowctl = {};
  return msg.redkern.flowctl;
}

function readMeta(msg) {
  const value = msg && msg.redkern && msg.redkern.flowctl;
  return value && typeof value === 'object' ? value : {};
}

/** Error object with a code, so Catch nodes and errorOutput see msg.error.code. */
function codeError(code, message, extra) {
  return Object.assign(new Error(message), { code }, extra || {});
}

/** Counters that feed the status line and the sidebar; reset per status tick for rates. */
function createCounters(names) {
  const total = Object.fromEntries(names.map((name) => [name, 0]));
  let window = Object.fromEntries(names.map((name) => [name, 0]));
  let pending = Object.fromEntries(names.map((name) => [name, 0]));
  let windowStart = Date.now();
  return {
    inc(name, by = 1) {
      total[name] += by;
      window[name] += by;
      pending[name] += by;
    },
    total: () => ({ ...total }),
    /** Rates per second since the previous call. */
    rates() {
      const now = Date.now();
      const seconds = Math.max(0.001, (now - windowStart) / 1000);
      const out = Object.fromEntries(Object.entries(window).map(([name, value]) => [name, value / seconds]));
      const counts = { ...window };
      window = Object.fromEntries(names.map((name) => [name, 0]));
      windowStart = now;
      return { rates: out, counts, seconds };
    },
    /** Deltas not yet flushed to the cluster-wide stats hash. */
    drainPending() {
      const out = pending;
      pending = Object.fromEntries(names.map((name) => [name, 0]));
      return out;
    },
    restorePending(values) {
      for (const [name, value] of Object.entries(values)) pending[name] += value;
    }
  };
}

function every(ms, fn, signal) {
  const timer = setInterval(fn, ms);
  timer.unref?.();
  signal.addEventListener('abort', () => clearInterval(timer), { once: true });
  return timer;
}

module.exports = {
  KIND_POLICY, resolvePolicy, isRedisFailure, redisDown, withRedis, meta, readMeta, codeError, createCounters, every
};
