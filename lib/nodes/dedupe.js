'use strict';

const kit = require('@redkern/node-red-kit');
const { setupNode } = require('./base.js');
const { createKeyResolver, stateKey, safeToken, normalizeEntity } = require('../keys.js');
const { withRedis, meta, readMeta, codeError } = require('../common.js');
const { short, percent } = require('../format.js');

function registerDedupe(RED, palette) {
  const { registry } = palette;

  /** FLC-DUP-1..2: claim of an idempotency key, outputs new and duplicate. */
  function DedupeNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'dedupe',
      counters: ['new', 'duplicate', 'degraded'],
      schema: {
        mode: { type: 'enum', values: ['claim', 'simple'], default: 'claim' },
        key: { type: 'str', default: '' },
        keyType: { type: 'enum', values: ['msg', 'str'], default: 'msg' },
        pendingTtlMs: { type: 'int', default: 60000, min: 1000, max: 86400000 },
        doneTtlMs: { type: 'int', default: 86400000, min: 1000, max: 2592000000 }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    let resolveKey;
    if (opts) {
      try { resolveKey = createKeyResolver(opts.keyType, opts.key); } catch (error) { k.log.error(error, { key: error.code }); }
      if (opts.mode === 'claim' && opts.pendingTtlMs >= opts.doneTtlMs) {
        k.log.warn('pendingTtl should be shorter than doneTtl (FLC-DUP-6)', { key: 'FLC_TTL_ORDER' });
      }
    }
    const tokenBase = safeToken(kit.instanceId());

    base.onInput(async (msg, send) => {
      if (!resolveKey) throw codeError('FLC_CONFIG_INVALID', 'Key setting is invalid');
      const entity = resolveKey(msg);
      const key = stateKey(cfg.prefix, limiterName, 'dup', entity);
      const token = safeToken(`${tokenBase}:${msg._msgid || Date.now().toString(36)}`);
      const info = { name: limiterName, key: entity, token, state: undefined, reason: undefined };
      let decision;
      try {
        if (opts.mode === 'simple') {
          const fresh = await withRedis(cfg, (backend) => backend.setNx(key, `d:${token}`, opts.doneTtlMs), msg);
          decision = fresh ? 'new' : 'done';
        } else {
          decision = (await withRedis(cfg, (backend) => backend.coord.claim(key, { token, pendingTtlMs: opts.pendingTtlMs }), msg)).state;
        }
        base.noteRedis(true);
      } catch (error) {
        if (error.code !== 'FLC_REDIS_DOWN') throw error;
        base.noteRedis(false, error);
        if (base.policy === 'fail-closed') throw error;
        info.state = 'new';
        info.reason = 'redis_down';
        Object.assign(meta(msg), { dedupe: info, degraded: true });
        counters.inc('degraded');
        registry.inc('redkern_flowctl_dedupe_total', { ...labels, result: 'degraded' });
        send([msg, null]);
        return;
      }
      const flowctl = meta(msg);
      if (decision === 'new') {
        info.state = 'new';
        info.mode = opts.mode;
        flowctl.dedupe = info;
        counters.inc('new');
        registry.inc('redkern_flowctl_dedupe_total', { ...labels, result: 'new' });
        send([msg, null]);
        return;
      }
      info.state = 'duplicate';
      info.reason = decision === 'inFlight' ? 'in-flight' : 'done';
      flowctl.dedupe = info;
      counters.inc('duplicate');
      registry.inc('redkern_flowctl_dedupe_total', { ...labels, result: 'duplicate' });
      send([null, msg]);
    }, { concurrency: 64, maxQueue: 6400 });

    base.startTicker(() => {
      const { rates, counts } = counters.rates();
      const all = counts.new + counts.duplicate + counts.degraded;
      if (!all) return ['ok', t('idle')];
      return ['ok', t('dedupe', { rate: short(rates.new + rates.degraded), dup: percent(counts.duplicate, all) })];
    });
    const statsKey = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'stats', 'dedupe') : null;
    base.startStatsFlush(statsKey);
    base.register({
      describe: async () => ({
        kind: 'dedupe', id: node.id, name: limiterName, label: config.name || '',
        rule: `${opts.mode} · pending ${opts.pendingTtlMs / 1000} s → done ${opts.doneTtlMs / 3600000} h`,
        local: counters.total(),
        cluster: await withRedis(cfg, (backend) => backend.readStats(statsKey)).catch(() => null),
        redisDown: base.isDown()
      }),
      inspect: async (rawKey) => {
        const key = stateKey(cfg.prefix, limiterName, 'dup', normalizeEntity(rawKey));
        const { value, ttlMs } = await withRedis(cfg, (backend) => backend.readString(key));
        if (value === null) return { kind: 'dedupe', key: rawKey, state: 'absent' };
        const state = value.startsWith('p:') ? 'pending' : 'done';
        return { kind: 'dedupe', key: rawKey, state, owner: value.slice(2), ttlMs };
      },
      reset: async (rawKey) => withRedis(cfg, (backend) => backend.del(stateKey(cfg.prefix, limiterName, 'dup', normalizeEntity(rawKey))))
    });
  }

  /** FLC-DUP-3..4: claim → done, or release so a redelivery runs again. */
  function CommitNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'commit',
      counters: ['done', 'release', 'conflict', 'skipped'],
      nameRequired: false,
      schema: {
        action: { type: 'enum', values: ['done', 'release'], default: 'done' },
        doneTtlMs: { type: 'int', default: 86400000, min: 1000, max: 2592000000 }
      }
    });
    const { t, k, opts, cfg, counters, labels } = base;

    base.onInput(async (msg) => {
      const info = readMeta(msg).dedupe;
      const result = (value) => {
        counters.inc(value);
        registry.inc('redkern_flowctl_commit_total', { ...labels, result: value });
      };
      if (!info || typeof info !== 'object' || !info.key || !info.token) {
        if (readMeta(msg).degraded) {
          result('skipped');
          return;
        }
        k.log.warn('msg has no msg.redkern.flowctl.dedupe claim; nothing to commit', { key: 'FLC_NO_CLAIM' });
        result('skipped');
        return;
      }
      if (opts.limiter && info.name !== opts.limiter) {
        k.log.warn(`claim belongs to "${info.name}", this commit node is "${opts.limiter}"; using the claim's name`, { key: 'FLC_NAME_MISMATCH' });
      }
      const key = stateKey(cfg.prefix, info.name, 'dup', info.key);
      if (info.mode === 'simple' && opts.action === 'done') {
        result('done');
        return;
      }
      let ok;
      try {
        ok = opts.action === 'done'
          ? await withRedis(cfg, (backend) => backend.coord.commit(key, { token: info.token, doneTtlMs: opts.doneTtlMs }))
          : info.mode === 'simple'
            ? await withRedis(cfg, (backend) => backend.releaseSimple(key, info.token))
            : await withRedis(cfg, (backend) => backend.coord.release(key, { token: info.token }));
        base.noteRedis(true);
      } catch (error) {
        if (error.code === 'FLC_REDIS_DOWN') base.noteRedis(false, error);
        throw error;
      }
      if (!ok) {
        k.log.warn(`commit conflict for ${info.name}: the claim expired or another pod owns it; the event may have run twice (FLC-DUP-4)`, { key: 'FLC_COMMIT_CONFLICT' });
        result('conflict');
        return;
      }
      result(opts.action);
      info.state = opts.action === 'done' ? 'done' : 'released';
    }, { concurrency: 64, maxQueue: 6400 });

    base.startTicker(() => {
      const { rates, counts } = counters.rates();
      if (counts.conflict) return ['warn', t('conflict', { count: short(counts.conflict) })];
      const total = rates.done + rates.release;
      return total ? ['ok', t('commit', { action: opts.action, rate: short(total) })] : ['ok', t('idle')];
    });
  }

  RED.nodes.registerType('redkern-flowctl-dedupe', DedupeNode);
  RED.nodes.registerType('redkern-flowctl-commit', CommitNode);
}

module.exports = { registerDedupe };
