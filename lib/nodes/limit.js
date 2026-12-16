'use strict';

const { setupNode } = require('./base.js');
const { createKeyResolver, stateKey, normalizeEntity, getPath } = require('../keys.js');
const { withRedis, meta, codeError } = require('../common.js');
const { periodMs, short, percent, UNIT_LABEL, autoBurst } = require('../format.js');

const MAX_WINDOW_MS = 30 * 86400000;

/** Validates the window list of the editor (FLC-LIM-4): 1..4 windows, limit 1..1000, distinct periods, at most 30 days. */
function parseWindows(raw) {
  let list = raw;
  if (typeof raw === 'string') {
    try { list = JSON.parse(raw); } catch { list = null; }
  }
  if (!Array.isArray(list) || list.length < 1 || list.length > 4) {
    throw codeError('FLC_CONFIG_INVALID', 'window algorithm needs 1 to 4 windows');
  }
  const seen = new Set();
  return list.map((item) => {
    const limit = Number(item?.limit);
    const count = Number(item?.period);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000) throw codeError('FLC_CONFIG_INVALID', 'window limit must be 1..1000');
    if (!Number.isSafeInteger(count) || count < 1) throw codeError('FLC_CONFIG_INVALID', 'window period must be a positive integer');
    const ms = periodMs(count, item.unit);
    if (ms > MAX_WINDOW_MS) throw codeError('FLC_CONFIG_INVALID', 'window period must not exceed 30 days');
    if (seen.has(ms)) throw codeError('FLC_CONFIG_INVALID', 'window periods must be distinct');
    seen.add(ms);
    return { limit, periodMs: ms, label: `${limit}/${count}${UNIT_LABEL[item.unit]}` };
  });
}

function registerLimit(RED, palette) {
  const { registry } = palette;

  /** FLC-LIM-1..5: cluster-wide rate limit and frequency cap. */
  function LimitNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'limit',
      counters: ['allowed', 'limited', 'delayed', 'degraded'],
      schema: {
        algorithm: { type: 'enum', values: ['gcra', 'window'], default: 'gcra' },
        rate: { type: 'int', default: 10, min: 1, max: 1000000 },
        period: { type: 'int', default: 1, min: 1, max: 100000 },
        periodUnit: { type: 'enum', values: ['s', 'min', 'h', 'd'], default: 's' },
        scope: { type: 'enum', values: ['key', 'global'], default: 'global' },
        key: { type: 'str', default: '' },
        keyType: { type: 'enum', values: ['msg', 'str'], default: 'msg' },
        cost: { type: 'str', default: '1' },
        costType: { type: 'enum', values: ['num', 'msg'], default: 'num' },
        onLimit: { type: 'enum', values: ['drop', 'delay', 'error'], default: 'drop' },
        maxWaitMs: { type: 'int', default: 5000, min: 1, max: 600000 },
        maxHeld: { type: 'int', default: 1000, min: 1, max: 100000 },
        consume: { type: 'bool', default: true }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    let resolveKey = () => 'global';
    let windows = null;
    let gcraPeriod = 0;
    let burst = 1;
    let burstAuto = true;
    let setupError = null;
    if (opts) {
      try {
        if (opts.scope === 'key') resolveKey = createKeyResolver(opts.keyType, opts.key);
        if (opts.algorithm === 'window') windows = parseWindows(config.windows);
        else {
          gcraPeriod = periodMs(opts.period, opts.periodUnit);
          // Not in the kit schema: flows saved before rc.2 hold a number, new ones an empty string.
          const raw = config.burst === undefined || config.burst === null ? '' : String(config.burst).trim().toLowerCase();
          if (raw === '' || raw === 'auto') burst = autoBurst(opts.rate, gcraPeriod);
          else if (/^\d+$/.test(raw) && Number(raw) >= 1 && Number(raw) <= 1000000) { burst = Number(raw); burstAuto = false; }
          else throw codeError('FLC_CONFIG_INVALID', 'burst must be empty (auto) or an integer from 1 to 1000000');
          if (!opts.consume) throw codeError('FLC_CONFIG_INVALID', 'consume: false needs the window algorithm (kit gcra always consumes)');
        }
        if (opts.costType === 'num' && (!/^\d+$/.test(opts.cost) || Number(opts.cost) < 1)) throw codeError('FLC_CONFIG_INVALID', 'cost must be a positive integer');
      } catch (error) {
        setupError = error;
        k.log.error(error, { key: error.code || 'FLC_CONFIG_INVALID' });
      }
    }
    let held = 0;
    const heldWaiters = new Set();

    function costOf(msg) {
      const value = opts.costType === 'num' ? Number(opts.cost) : Number(getPath(msg, opts.cost));
      if (!Number.isSafeInteger(value) || value < 1) throw codeError('FLC_COST_INVALID', 'cost must resolve to a positive integer');
      if (!windows && value > burst) throw codeError('FLC_COST_INVALID', `cost ${value} is above burst ${burst}; raise burst`);
      if (windows && value > Math.min(...windows.map((window) => window.limit))) throw codeError('FLC_COST_INVALID', `cost ${value} is above the smallest window limit`);
      return value;
    }

    async function decide(key, cost, msg) {
      if (windows) {
        const result = await withRedis(cfg, (backend) => backend.coord.windowLimit(key, {
          windows: windows.map(({ limit, periodMs: ms }) => ({ limit, periodMs: ms })), cost, consume: opts.consume
        }), msg);
        const remaining = Math.min(...result.windows.map((window) => window.limit - window.used));
        return { allowed: result.allowed, remaining: Math.max(0, remaining), retryAfterMs: result.retryAfterMs };
      }
      const result = await withRedis(cfg, (backend) => backend.coord.gcra(key, { rate: opts.rate, periodMs: gcraPeriod, burst, cost }), msg);
      return { allowed: result.allowed, remaining: result.remaining, retryAfterMs: result.retryAfterMs };
    }

    function count(result) {
      counters.inc(result);
      registry.inc('redkern_flowctl_limit_total', { ...labels, result });
    }

    /** Waits for the allowed slot; resolves false on close (FLC-LIM-3, reason shutdown). */
    function waitSlot(ms) {
      return new Promise((resolve) => {
        const waiter = { resolve };
        const timer = setTimeout(() => { heldWaiters.delete(waiter); resolve(true); }, ms);
        waiter.cancel = () => { clearTimeout(timer); resolve(false); };
        heldWaiters.add(waiter);
      });
    }
    k.signal.addEventListener('abort', () => {
      for (const waiter of heldWaiters) waiter.cancel();
      heldWaiters.clear();
    }, { once: true });

    base.onInput(async (msg, send) => {
      if (setupError) throw setupError;
      const entity = resolveKey(msg);
      const cost = costOf(msg);
      const key = stateKey(cfg.prefix, limiterName, windows ? 'win' : 'gcra', entity);
      const info = { name: limiterName, key: entity, allowed: false, remaining: 0, retryAfterMs: 0 };
      const started = Date.now();
      let decision;
      try {
        decision = await decide(key, cost, msg);
        base.noteRedis(true);
      } catch (error) {
        if (error.code !== 'FLC_REDIS_DOWN') throw error;
        base.noteRedis(false, error);
        if (base.policy === 'fail-closed') throw error;
        Object.assign(info, { allowed: true, remaining: null, retryAfterMs: 0 });
        Object.assign(meta(msg), { limit: info, degraded: true });
        count('degraded');
        send([msg, null]);
        return;
      }
      if (!decision.allowed && opts.onLimit === 'delay') {
        if (held >= opts.maxHeld) {
          info.reason = 'queue_full';
        } else {
          held += 1;
          count('delayed');
          try {
            while (!decision.allowed) {
              const waited = Date.now() - started;
              if (waited + decision.retryAfterMs > opts.maxWaitMs) { info.reason = 'max_wait'; break; }
              const proceed = await waitSlot(decision.retryAfterMs + Math.floor(Math.random() * 5));
              if (!proceed) { info.reason = 'shutdown'; break; }
              try {
                decision = await decide(key, cost, msg);
              } catch (error) {
                if (error.code !== 'FLC_REDIS_DOWN') throw error;
                base.noteRedis(false, error);
                if (base.policy === 'fail-closed') throw error;
                decision = { allowed: true, remaining: null, retryAfterMs: 0 };
                meta(msg).degraded = true;
              }
            }
          } finally {
            held -= 1;
            registry.observe('redkern_flowctl_limit_delay_seconds', labels, (Date.now() - started) / 1000);
          }
        }
      }
      Object.assign(info, { allowed: decision.allowed, remaining: decision.remaining, retryAfterMs: decision.retryAfterMs });
      meta(msg).limit = info;
      if (decision.allowed) {
        count('allowed');
        send([msg, null]);
        return;
      }
      count('limited');
      if (opts.onLimit === 'error' && info.reason === undefined) {
        throw codeError('FLC_LIMITED', `Limit ${limiterName} exceeded, retry after ${decision.retryAfterMs} ms`, { retryAfterMs: decision.retryAfterMs });
      }
      if (info.reason === 'shutdown') {
        // FLC-LIM-3: held messages leave through "limited" on close; the kit send is closed by then.
        node.send([null, msg]);
        return;
      }
      send([null, msg]);
    }, { concurrency: opts ? Math.min(opts.maxHeld + 64, 100000) : 64, maxQueue: 6400 });

    base.startTicker(() => {
      const { counts, seconds } = counters.rates();
      const all = counts.allowed + counts.limited + counts.degraded;
      if (opts.onLimit === 'delay' && held) return ['ok', t('delayed', { count: short(held) })];
      if (!all) return ['ok', t('idle')];
      const perHour = (counts.limited / seconds) * 3600;
      if (!counts.limited) return ['ok', t('allowed', { rate: short(all / seconds) })];
      return ['ok', t('capped', { ok: percent(counts.allowed + counts.degraded, all), capped: short(perHour) })];
    });
    const statsKey = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'stats', 'limit') : null;
    base.startStatsFlush(statsKey);
    const rule = !opts || setupError ? 'invalid' : windows
      ? `${windows.map((window) => window.label).join(' + ')} per ${opts.scope === 'key' ? 'key' : 'cluster'} · ${opts.onLimit}`
      : `${opts.rate}/${opts.period > 1 ? opts.period : ''}${UNIT_LABEL[opts.periodUnit]} burst ${burst}${burstAuto ? ' auto' : ''} · ${opts.scope} · ${opts.onLimit}`;
    base.register({
      describe: async () => ({
        kind: 'limit', id: node.id, name: limiterName, label: config.name || '', rule,
        held, local: counters.total(),
        cluster: await withRedis(cfg, (backend) => backend.readStats(statsKey)).catch(() => null),
        redisDown: base.isDown()
      }),
      inspect: async (rawKey) => {
        const entity = opts.scope === 'global' ? 'global' : normalizeEntity(rawKey);
        const key = stateKey(cfg.prefix, limiterName, windows ? 'win' : 'gcra', entity);
        if (windows) {
          const entries = await withRedis(cfg, (backend) => backend.readZset(key));
          const now = Date.now();
          return {
            kind: 'limit', key: entity, algorithm: 'window',
            windows: windows.map((window) => {
              const used = entries.filter(([, score]) => score > now - window.periodMs).length;
              return { rule: window.label, used, remaining: Math.max(0, window.limit - used) };
            })
          };
        }
        const { value, ttlMs } = await withRedis(cfg, (backend) => backend.readString(key));
        const step = gcraPeriod / opts.rate;
        const backlog = value === null ? 0 : Math.max(0, Number(value) - Date.now());
        return {
          kind: 'limit', key: entity, algorithm: 'gcra',
          remaining: Math.max(0, Math.floor((step * burst - backlog) / step)), resetAfterMs: Math.max(0, ttlMs)
        };
      },
      reset: async (rawKey) => {
        const entity = opts.scope === 'global' ? 'global' : normalizeEntity(rawKey);
        const key = stateKey(cfg.prefix, limiterName, windows ? 'win' : 'gcra', entity);
        return withRedis(cfg, (backend) => backend.del(key, `${key}:seq`));
      }
    });
  }

  RED.nodes.registerType('redkern-flowctl-limit', LimitNode);
}

module.exports = { registerLimit, parseWindows };
