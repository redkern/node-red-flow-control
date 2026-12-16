'use strict';

const { randomUUID } = require('node:crypto');
const kit = require('@redkern/node-red-kit');
const { setupNode } = require('./base.js');
const { stateKey, safeToken } = require('../keys.js');
const { withRedis, meta, readMeta, every } = require('../common.js');
const { short, duration } = require('../format.js');

function registerSemaphore(RED, palette) {
  const { registry } = palette;

  /** FLC-SEM-1..3, FLC-SEM-5: cluster-wide slot with fencing token and auto-renewed lease. */
  function AcquireNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'acquire',
      counters: ['acquired', 'timeout', 'degraded'],
      schema: {
        max: { type: 'int', default: 1, min: 1, max: 10000 },
        leaseMs: { type: 'int', default: 60000, min: 1000, max: 86400000 },
        waitMs: { type: 'int', default: 0, min: 0, max: 3600000 },
        maxWaiting: { type: 'int', default: 100, min: 1, max: 100000 },
        maxHoldMs: { type: 'int', default: 900000, min: 1000, max: 86400000 }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    const instance = safeToken(kit.instanceId());
    const key = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'sem') : null;
    const owned = new Set();
    let waiting = 0;
    let inUse = 0;

    const semaphore = (backend) => backend.coord.semaphore(key, { max: opts.max, leaseMs: opts.leaseMs });

    function startRenewal(token, acquiredAt) {
      const timer = setInterval(async () => {
        if (Date.now() - acquiredAt >= opts.maxHoldMs) {
          stop();
          k.log.warn(`lease ${token} held longer than maxHoldMs (${opts.maxHoldMs} ms); renewal stopped, it expires by TTL`, { key: 'FLC_LEASE_MAX_HOLD' });
          return;
        }
        try {
          const ok = await withRedis(cfg, (backend) => semaphore(backend).renew(token));
          if (!ok) {
            stop();
            registry.inc('redkern_flowctl_semaphore_lost_lease_total', labels);
            k.log.warn(`lease ${token} was lost before release`, { key: 'FLC_LEASE_LOST' });
          }
        } catch (error) {
          base.noteRedis(false, error);
        }
      }, Math.max(250, Math.floor(opts.leaseMs / 3)));
      timer.unref?.();
      const stop = () => {
        clearInterval(timer);
        cfg.leases.delete(token);
        owned.delete(token);
      };
      cfg.leases.set(token, { stop, name: limiterName, nodeId: node.id });
      owned.add(token);
    }

    // FLC-SEM-5: on close renewals stop and the leases of this pod expire within leaseMs.
    k.onClose(() => {
      for (const token of [...owned]) cfg?.leases.get(token)?.stop();
    });

    async function tryAcquire(token, msg) {
      const result = await withRedis(cfg, (backend) => semaphore(backend).acquire(token), msg);
      inUse = result.holders;
      registry.set('redkern_flowctl_semaphore_in_use', labels, result.holders);
      return result;
    }

    base.onInput(async (msg, send) => {
      const token = safeToken(`${instance}:${randomUUID().slice(0, 8)}:${msg._msgid || ''}`);
      const started = Date.now();
      const timeout = (reason) => {
        counters.inc('timeout');
        meta(msg).lease = { name: limiterName, token: null, fence: null, expiresAt: null, reason };
        send([null, msg]);
      };
      let result;
      try {
        result = await tryAcquire(token, msg);
        base.noteRedis(true);
        if (!result.acquired && opts.waitMs > 0) {
          if (waiting >= opts.maxWaiting) return timeout('queue_full');
          waiting += 1;
          try {
            const delay = kit.backoff({ initial: 50, max: Math.min(2000, opts.waitMs), jitter: 'full' });
            while (!result.acquired) {
              const left = opts.waitMs - (Date.now() - started);
              if (left <= 0) break;
              await kit.sleep(Math.min(left, Math.max(10, delay.next())), k.signal);
              result = await tryAcquire(token, msg);
            }
          } finally {
            waiting -= 1;
          }
        }
      } catch (error) {
        if (error.name === 'AbortError') return timeout('shutdown');
        if (error.code !== 'FLC_REDIS_DOWN') throw error;
        base.noteRedis(false, error);
        if (base.policy === 'fail-closed') throw error;
        counters.inc('degraded');
        Object.assign(meta(msg), { lease: { name: limiterName, token: null, fence: null, expiresAt: null }, degraded: true });
        send([msg, null]);
        return;
      }
      registry.observe('redkern_flowctl_semaphore_wait_seconds', labels, (Date.now() - started) / 1000);
      if (!result.acquired) return timeout(opts.waitMs > 0 ? 'wait_timeout' : 'no_slot');
      startRenewal(token, Date.now());
      counters.inc('acquired');
      meta(msg).lease = { name: limiterName, token, fence: result.fence, expiresAt: Date.now() + opts.leaseMs };
      send([msg, null]);
    }, { concurrency: opts ? Math.min(opts.maxWaiting + 64, 100000) : 64, maxQueue: 6400 });

    // Status shows the cluster count, so releases on other pods show up too.
    if (palette.rk.enabled && cfg && !cfg.configError && opts && key) {
      registry.set('redkern_flowctl_semaphore_capacity', labels, opts.max);
      every(5000, () => {
        k.track(withRedis(cfg, (backend) => semaphore(backend).count()).then((count) => {
          inUse = count;
          registry.set('redkern_flowctl_semaphore_in_use', labels, count);
        }, () => {}), { label: 'semaphore count' });
      }, k.signal);
    }

    base.startTicker(() => {
      counters.rates();
      return ['ok', t('leases', { used: short(inUse), max: opts.max, waiting: short(waiting) })];
    });
    base.register({
      describe: async () => {
        const holders = await withRedis(cfg, (backend) => backend.readZset(key)).catch(() => null);
        const count = await withRedis(cfg, (backend) => semaphore(backend).count()).catch(() => inUse);
        const now = Date.now();
        return {
          kind: 'semaphore', id: node.id, name: limiterName, label: config.name || '',
          rule: `max ${opts.max} · lease ${duration(opts.leaseMs)}, auto-renew`,
          inUse: count, max: opts.max, waiting,
          // Field names ending in "token" are masked by kit redaction, so the API calls it holder.
          holders: holders ? holders.map(([holder, expires]) => ({ holder, expiresInMs: expires - now })) : null,
          local: counters.total(), redisDown: base.isDown()
        };
      },
      inspect: async () => {
        const [holders, fences] = await Promise.all([
          withRedis(cfg, (backend) => backend.readZset(key)),
          withRedis(cfg, (backend) => backend.readHash(`${key}:tokens`))
        ]);
        const now = Date.now();
        return {
          kind: 'semaphore', max: opts.max,
          holders: holders.map(([holder, expires]) => ({ holder, fence: Number(fences[holder]) || null, expiresInMs: expires - now }))
        };
      },
      releaseLease: async (holder) => {
        cfg.leases.get(holder)?.stop();
        return withRedis(cfg, (backend) => semaphore(backend).release(holder));
      }
    });
  }

  /** FLC-SEM-4: returns the slot named in msg.redkern.flowctl.lease. */
  function ReleaseNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'release',
      counters: ['released', 'lost', 'skipped'],
      nameRequired: false,
      schema: {}
    });
    const { t, k, cfg, counters, labels } = base;

    base.onInput(async (msg, send) => {
      const lease = readMeta(msg).lease;
      if (!lease || !lease.token || !lease.name) {
        if (!readMeta(msg).degraded) k.log.warn('msg has no msg.redkern.flowctl.lease; nothing to release', { key: 'FLC_NO_LEASE' });
        counters.inc('skipped');
        send(msg);
        return;
      }
      cfg.leases.get(lease.token)?.stop();
      const key = stateKey(cfg.prefix, lease.name, 'sem');
      let released;
      try {
        released = await withRedis(cfg, (backend) => backend.coord.semaphore(key, { max: 1, leaseMs: 1000 }).release(lease.token), msg);
        base.noteRedis(true);
      } catch (error) {
        if (error.code !== 'FLC_REDIS_DOWN') throw error;
        base.noteRedis(false, error);
        if (base.policy === 'fail-closed') throw error;
        meta(msg).degraded = true;
        counters.inc('skipped');
        send(msg);
        return;
      }
      if (!released) {
        counters.inc('lost');
        registry.inc('redkern_flowctl_semaphore_lost_lease_total', labels);
        k.log.warn(`lease ${lease.token} of ${lease.name} had already expired (FLC-SEM-4)`, { key: 'FLC_LEASE_LOST' });
        lease.lost = true;
      } else {
        counters.inc('released');
      }
      lease.released = true;
      send(msg);
    }, { concurrency: 64, maxQueue: 6400 });

    base.startTicker(() => {
      const { rates, counts } = counters.rates();
      if (counts.lost) return ['warn', t('lost', { count: short(counts.lost) })];
      return rates.released ? ['ok', t('released', { rate: short(rates.released) })] : ['ok', t('idle')];
    });
  }

  RED.nodes.registerType('redkern-flowctl-acquire', AcquireNode);
  RED.nodes.registerType('redkern-flowctl-release', ReleaseNode);
}

module.exports = { registerSemaphore };
