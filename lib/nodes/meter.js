'use strict';

const kit = require('@redkern/node-red-kit');
const { setupNode } = require('./base.js');
const { stateKey, createKeyResolver, safeToken } = require('../keys.js');
const { withRedis, every } = require('../common.js');
const { short } = require('../format.js');

const WINDOWS = Object.freeze({ '1s': 1000, '10s': 10000, '1min': 60000, '5min': 300000 });
const LABELS = Object.freeze({ '1s': '1 s', '10s': '10 s', '1min': '1 min', '5min': '5 min' });
const FLUSH_MS = 1000;
const GRACE_MS = 1500;
const TOP_GROUPS = 20;
const LOCAL_GROUPS = 1000;

/** FLC-MTR-3: top 20 groups, the rest folded into "other". */
function topGroups(entries) {
  const sorted = [...entries].filter(([, value]) => value > 0).sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1));
  const top = Object.fromEntries(sorted.slice(0, TOP_GROUPS));
  const rest = sorted.slice(TOP_GROUPS).reduce((sum, [, value]) => sum + value, 0);
  if (rest > 0) top.other = (top.other || 0) + rest;
  return top;
}

function registerMeter(RED, palette) {
  const { registry } = palette;

  /** FLC-MTR-1..4: message rate across all pods, msg passes through untouched. */
  function MeterNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'meter',
      counters: ['msgs', 'reports'],
      schema: {
        window: { type: 'enum', values: Object.keys(WINDOWS), default: '1min' },
        groupBy: { type: 'str', default: '' },
        groupByType: { type: 'enum', values: ['msg', 'str'], default: 'msg' }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    const windowMs = opts ? WINDOWS[opts.window] : 60000;
    let groupOf = null;
    if (opts && opts.groupBy) {
      try { groupOf = createKeyResolver(opts.groupByType, opts.groupBy); } catch (error) { k.log.error(error, { key: error.code }); }
    }
    const meterKey = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'mtr') : null;
    const token = safeToken(`${kit.instanceId()}:${node.id}`);
    /** Window start (Redis time) → { count, groups } not yet sent. */
    let buckets = new Map();
    let offset = 0;
    let redisNow = 0;
    let lastReported = -1;
    let lastReport = null;
    let local = { start: Date.now() - (Date.now() % windowMs), count: 0, groups: new Map(), degraded: false };

    function addGroup(map, group, by) {
      if (map.has(group) || map.size < LOCAL_GROUPS) map.set(group, (map.get(group) || 0) + by);
      else map.set('other', (map.get('other') || 0) + by);
    }

    function emit(report) {
      lastReport = report;
      counters.inc('reports');
      registry.set('redkern_flowctl_meter_rate', labels, report.ratePerSec);
      node.send([{ payload: report, topic: limiterName, redkern: { flowctl: { meter: { name: limiterName }, ...(report.degraded ? { degraded: true } : {}) } } }, null]);
    }

    function buildReport(start, total, groups, degraded) {
      const report = {
        count: total,
        ratePerSec: Math.round((total / (windowMs / 1000)) * 1000) / 1000,
        window: opts.window,
        from: new Date(start).toISOString(),
        to: new Date(start + windowMs).toISOString()
      };
      if (groupOf) report.groups = topGroups(groups);
      if (degraded) report.degraded = true;
      return report;
    }

    /** Local window: only reported when Redis was down during it (FLC-MTR-4). */
    function rollLocal(now) {
      const start = now - (now % windowMs);
      if (start === local.start) return;
      if (local.degraded) emit(buildReport(local.start, local.count, local.groups, true));
      local = { start, count: 0, groups: new Map(), degraded: false };
    }

    base.onInput(async (msg, send) => {
      counters.inc('msgs');
      const now = Date.now();
      const start = (now + offset) - ((now + offset) % windowMs);
      let bucket = buckets.get(start);
      if (!bucket) {
        bucket = { count: 0, groups: new Map() };
        buckets.set(start, bucket);
      }
      bucket.count += 1;
      local.count += 1;
      if (groupOf) {
        let group;
        try { group = groupOf(msg); } catch { group = 'unknown'; }
        addGroup(bucket.groups, group, 1);
        addGroup(local.groups, group, 1);
      }
      send([null, msg]);
    }, { concurrency: 1, maxQueue: 100000 });

    async function flush() {
      rollLocal(Date.now());
      const sending = buckets;
      buckets = new Map();
      let candidate;
      if (redisNow) {
        const closed = redisNow - GRACE_MS - ((redisNow - GRACE_MS) % windowMs) - windowMs;
        // One window per flush, oldest first, so no window is skipped; a lag of more than
        // five windows (long outage) jumps to the latest closed one.
        if (lastReported < 0 || closed - lastReported > windowMs * 5) candidate = closed;
        else if (closed > lastReported) candidate = lastReported + windowMs;
      }
      const sentAt = Date.now();
      try {
        const result = await withRedis(cfg, (backend) => backend.meterFlush(meterKey, {
          buckets: [...sending].map(([start, bucket]) => [start, bucket.count, [...bucket.groups]]),
          reportStart: candidate,
          ttlMs: windowMs * 2 + 5000
        }));
        base.noteRedis(true);
        redisNow = result.now;
        offset = result.now - Math.round((sentAt + Date.now()) / 2);
        if (candidate !== undefined) {
          lastReported = candidate;
          // FLC-MTR-2: one pod reports each window, chosen by kit tickLock, not by a leader.
          const won = await withRedis(cfg, (backend) => backend.coord.tickLock(`${meterKey}:tick`, { scheduledAt: candidate, ttlMs: windowMs * 3 + 10000, token }));
          if (won) emit(buildReport(candidate, result.total, result.groups, false));
        }
      } catch (error) {
        if (error.code === 'FLC_REDIS_DOWN') {
          base.noteRedis(false, error);
          local.degraded = true;
          redisNow = 0;
        } else {
          k.log.error(error, { key: error.code || 'FLC_METER_FLUSH' });
        }
      }
    }

    if (palette.rk.enabled && cfg && !cfg.configError && opts && meterKey) {
      every(FLUSH_MS, () => { k.track(flush(), { label: 'meter flush' }); }, k.signal);
    }

    base.startTicker(() => {
      counters.rates();
      if (!lastReport) return ['ok', t('meterWaiting')];
      return [lastReport.degraded ? 'warn' : 'ok', t(lastReport.degraded ? 'meterPod' : 'meterAll', { count: short(lastReport.count), window: opts.window })];
    });
    base.register({
      describe: async () => ({
        kind: 'meter', id: node.id, name: limiterName, label: config.name || '',
        rule: `window ${LABELS[opts.window]}${opts.groupBy ? ` · by ${opts.groupBy}` : ''}`,
        last: lastReport, local: counters.total(), redisDown: base.isDown()
      })
    });
  }

  RED.nodes.registerType('redkern-flowctl-meter', MeterNode);
}

module.exports = { registerMeter, topGroups, WINDOWS };
