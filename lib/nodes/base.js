'use strict';

const { configOf } = require('./config.js');
const { checkName } = require('../keys.js');
const { resolvePolicy, codeError, createCounters, every } = require('../common.js');

const STATS_TTL_MS = 7 * 86400000;

/**
 * Wiring every flow-control node shares: kit binding, config node lookup, policy,
 * the FLC_DISABLED rule, metrics and internal-server leases, the admin registry entry,
 * and a status ticker that shows Redis outages with the active policy.
 */
function setupNode(RED, palette, node, config, { kind, schema, counters: counterNames, nameRequired = true }) {
  const { rk } = palette;
  const t = palette.t || ((key) => key);
  const k = rk.bind(node);
  const parsed = k.configure(config, {
    name: { type: 'str', default: '' },
    limiter: { type: 'str', default: '' },
    onRedisDown: { type: 'enum', values: ['config', 'fail-open', 'fail-closed'], default: 'config' },
    ...schema
  });
  const opts = parsed.ok ? parsed.value : null;
  const cfg = configOf(RED, config.config);
  let limiterName = null;
  if (opts) {
    try {
      limiterName = checkName(opts.limiter || node.id);
    } catch (error) {
      if (nameRequired) k.log.error(error, { key: error.code });
    }
  }
  const policy = resolvePolicy(kind, opts?.onRedisDown, cfg?.onRedisDown);
  const counters = createCounters(counterNames);
  const labels = { node: node.id };
  const state = { redisDown: false, lastDownAt: 0 };

  if (rk.enabled && opts) {
    try { k.metrics?.acquire(); } catch (error) { k.log.warn(error, { key: 'METRICS_LEASE' }); }
    if (palette.tokenListener && k.internalServer) {
      try {
        const lease = k.internalServer.acquire(node.id, { node });
        k.track(lease.ready, { label: 'metrics listener' });
      } catch (error) {
        k.log.warn(error, { key: 'INTERNAL_SERVER_LEASE' });
      }
    }
  }

  /** Every input path starts here: problems that are not about this msg end in catch. */
  function precheck() {
    if (!rk.enabled && !rk.disabledReason) throw codeError('FLC_DISABLED', 'Flow-control palette is disabled (REDKERN_FLOWCTL_ENABLED=false)');
    if (!cfg) throw codeError('FLC_CONFIG_MISSING', 'Flow-control config node is not set');
    if (cfg.configError) throw codeError('FLC_CONFIG_INVALID', cfg.configError);
    if (!opts || (nameRequired && !limiterName)) throw codeError('FLC_CONFIG_INVALID', 'Node configuration is invalid');
  }

  function noteRedis(ok, error) {
    if (ok) {
      state.redisDown = false;
      return;
    }
    state.redisDown = true;
    state.lastDownAt = Date.now();
    palette.registry.inc('redkern_flowctl_redis_errors_total', labels);
    k.log.warn(`Redis unavailable, ${policy}: ${error?.cause?.code || error?.cause?.message || 'not connected'}`, { key: 'FLC_REDIS_DOWN' });
  }

  function downStatus() {
    return policy === 'fail-open' ? ['warn', t('redisDownOpen')] : ['error', t('redisDownClosed')];
  }

  /**
   * FLC-CTL-2: with the palette switched off kit would complete messages silently; a silent
   * dedupe would let duplicates through, so a disabled palette sends every msg to catch.
   */
  function onInput(handler, options) {
    if (!rk.enabled && !rk.disabledReason) {
      node.on('input', (_msg, _send, done) => done(codeError('FLC_DISABLED', 'Flow-control palette is disabled (REDKERN_FLOWCTL_ENABLED=false)')));
      k.status('disabled', t('disabled'));
      return null;
    }
    if (!cfg) k.status('error', t('notConfigured'));
    return k.onInput(async (msg, send) => {
      precheck();
      await handler(msg, send);
    }, options);
  }

  function startTicker(render, ms = 2000) {
    if (!rk.enabled || !cfg || cfg.configError || !opts) return;
    every(ms, () => {
      try {
        if (isDown()) {
          const [level, text] = downStatus();
          k.status(level, text);
          return;
        }
        const result = render();
        if (result) k.status(result[0], result[1]);
      } catch (error) {
        k.log.debug(error, { key: 'STATUS_RENDER' });
      }
    }, k.signal);
  }

  /** Pushes counter deltas into a cluster-wide hash every 5 s for the sidebar (FLC-UI-3). */
  function startStatsFlush(statsKey) {
    if (!rk.enabled || !cfg || cfg.configError || !opts || !statsKey) return;
    every(5000, async () => {
      const backend = cfg.backend();
      if (!backend || !backend.ready()) return;
      const delta = counters.drainPending();
      if (!Object.values(delta).some(Boolean)) return;
      try {
        await backend.statsFlush(statsKey, delta, STATS_TTL_MS);
      } catch {
        counters.restorePending(delta);
      }
    }, k.signal);
  }

  function register(entry) {
    if (!rk.enabled || !opts || cfg?.configError) return;
    const remove = palette.addEntry(node.id, { id: node.id, kind, name: limiterName, configId: cfg?.id, type: node.type, ...entry });
    k.onClose(remove);
  }

  const isDown = () => state.redisDown && Date.now() - state.lastDownAt < 30000;

  return { isDown, t, k, opts, cfg, policy, counters, labels, limiterName, state, precheck, noteRedis, onInput, startTicker, startStatsFlush, register };
}

module.exports = { setupNode, STATS_TTL_MS };
