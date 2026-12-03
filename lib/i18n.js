'use strict';

/**
 * Runtime status texts come from the message catalog (KIT-NR-12, FLC-UI-4). When the
 * catalog is not loaded (unit tests load the node module directly) the English text
 * below is used, so both paths show the same words.
 */
const FALLBACK = Object.freeze({
  idle: 'idle',
  notConfigured: 'not configured',
  disabled: 'disabled',
  connected: 'connected',
  redisDownOpen: 'redis down · open',
  redisDownClosed: 'redis down · closed',
  dedupe: 'new __rate__/s dup __dup__',
  commit: '__action__ __rate__/s',
  conflict: 'conflict __count__',
  allowed: 'allowed __rate__/s',
  capped: '__ok__ ok cap __capped__/h',
  delayed: 'delayed __count__',
  leases: '__used__/__max__ leases wait __waiting__',
  released: 'released __rate__/s',
  lost: 'lost __count__',
  retryQueue: 'delayed __delayed__ ready __ready__',
  meterWaiting: 'waiting window',
  meterAll: '__count__/__window__ all pods',
  meterPod: '__count__/__window__ this pod',
  meterPaused: 'paused'
});

function fill(template, vars) {
  return template.replace(/__([a-zA-Z]+)__/g, (_, name) => (vars && vars[name] !== undefined ? String(vars[name]) : ''));
}

function createTranslator(RED) {
  return function t(key, vars) {
    const id = `flowctl.status.${key}`;
    let text;
    try { text = typeof RED._ === 'function' ? RED._(id, vars) : undefined; } catch { text = undefined; }
    if (typeof text !== 'string' || text === id || text.endsWith(id)) text = fill(FALLBACK[key] || key, vars);
    return text;
  };
}

module.exports = { createTranslator, FALLBACK };
