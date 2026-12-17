'use strict';

const { setupNode } = require('./base.js');
const { stateKey, createKeyResolver } = require('../keys.js');
const { withRedis, every } = require('../common.js');
const { short } = require('../format.js');

const UNITS = Object.freeze({ sec: 1, min: 60, hour: 3600 });
const UNIT_LABELS = Object.freeze({ sec: 'sec', min: 'min', hour: 'hour' });
const LEGACY_WINDOWS = Object.freeze({ '1s': [1, 'sec'], '10s': [10, 'sec'], '1min': [1, 'min'], '5min': [5, 'min'] });
const MAX_WINDOW_SECONDS = 3600;
const FLUSH_MS = 1000;
const REPORT_DELAY_SLOTS = 2;
const LOCAL_GROUPS = 1000;

/** FLC-MTR-3: top 20 groups, the rest folded into "other". */
function topGroups(entries) {
  const sorted = [...entries].filter(([, value]) => value > 0).sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1));
  const top = Object.fromEntries(sorted.slice(0, 20));
  const rest = sorted.slice(20).reduce((sum, [, value]) => sum + value, 0);
  if (rest > 0) top.other = (top.other || 0) + rest;
  return top;
}

function windowSettings(config, opts) {
  let frequency = config.frequency;
  let interval = Number(config.interval);
  if (!frequency || !Number.isInteger(interval)) {
    const legacy = LEGACY_WINDOWS[config.window];
    if (legacy) [interval, frequency] = legacy;
    else {
      frequency = opts.frequency;
      interval = opts.interval;
    }
  }
  const windowSeconds = interval * (UNITS[frequency] || 0);
  const windowMs = windowSeconds * 1000;
  const stepMs = 1000;
  return {
    frequency,
    interval,
    windowSeconds,
    windowMs,
    stepMs,
    windowSlots: Math.ceil(windowMs / stepMs),
    retentionSlots: Math.ceil(windowMs / stepMs) + REPORT_DELAY_SLOTS + 2,
    legacyWindow: `${interval}${frequency === 'sec' ? 's' : frequency === 'hour' ? 'h' : 'min'}`,
    valid: Number.isInteger(interval) && interval >= 1 && windowSeconds >= 1 && windowSeconds <= MAX_WINDOW_SECONDS
  };
}

function canonicalTopic(value) {
  if (value === undefined) return 'all_topics';
  return `t:${Buffer.from(String(value)).toString('base64url')}`;
}

function topicFromGroup(group) {
  if (!group.startsWith('t:')) return group;
  return Buffer.from(group.slice(2), 'base64url').toString();
}

function registerMeter(RED, palette) {
  const { registry } = palette;

  /** Cluster-wide moving message-rate window with msg-speed-compatible output. */
  function MeterNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'meter',
      counters: ['msgs', 'reports'],
      schema: {
        window: { type: 'enum', values: Object.keys(LEGACY_WINDOWS), default: '1min' },
        frequency: { type: 'enum', values: Object.keys(UNITS), default: 'min' },
        interval: { type: 'int', default: 1, min: 1, max: MAX_WINDOW_SECONDS },
        estimation: { type: 'bool', default: false },
        ignore: { type: 'bool', default: false },
        pauseAtStartup: { type: 'bool', default: false },
        topicDependent: { type: 'bool', default: false },
        reportFormat: { type: 'enum', values: ['legacy', 'msg-speed'], default: 'legacy' },
        groupBy: { type: 'str', default: '' },
        groupByType: { type: 'enum', values: ['msg', 'str'], default: 'msg' }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    const settings = windowSettings(config, opts);
    const invalidWindow = !settings.valid;
    if (invalidWindow) k.log.error(Object.assign(new Error(`Msg rate interval must be between 1 second and ${MAX_WINDOW_SECONDS} seconds`), { code: 'FLC_CONFIG_INVALID' }), { key: 'FLC_CONFIG_INVALID' });
    const topicDependent = Boolean(config.topicDependent);
    const grouped = topicDependent || Boolean(opts && opts.groupBy);
    let groupOf = null;
    if (topicDependent) groupOf = (msg) => canonicalTopic(msg.topic);
    else if (opts && opts.groupBy) {
      try { groupOf = createKeyResolver(opts.groupByType, opts.groupBy); } catch (error) { k.log.error(error, { key: error.code }); }
    }

    const meterKey = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'mtr') : null;
    let pending = new Map();
    let localBuckets = new Map();
    let groupStarts = new Map();
    let groupGenerations = new Map();
    let offset = 0;
    let generation = null;
    let stateRevision = 0;
    let startedAt = Date.now();
    let globallyPaused = Boolean(config.pauseAtStartup);
    let pausedGroups = new Set();
    let lastReport = null;
    let lastLocalReportSecond = -1;
    let flushing = false;

    function addToBucket(target, second, group) {
      let bucket = target.get(second);
      if (!bucket) {
        bucket = { count: 0, groups: new Map() };
        target.set(second, bucket);
      }
      bucket.count += 1;
      if (!grouped) return;
      if (bucket.groups.has(group)) bucket.groups.set(group, bucket.groups.get(group) + 1);
      else if (bucket.groups.size < LOCAL_GROUPS - 1) bucket.groups.set(group, 1);
      else bucket.groups.set('other', (bucket.groups.get('other') || 0) + 1);
    }

    function mergeBuckets(target, source) {
      for (const [second, bucket] of source) {
        let current = target.get(second);
        if (!current) {
          current = { count: 0, groups: new Map() };
          target.set(second, current);
        }
        current.count += bucket.count;
        for (const [group, count] of bucket.groups) current.groups.set(group, (current.groups.get(group) || 0) + count);
      }
    }

    function clearLocal(group) {
      if (!group) {
        pending.clear();
        localBuckets.clear();
        groupStarts.clear();
        startedAt = Date.now();
        lastReport = null;
        return;
      }
      for (const target of [pending, localBuckets]) {
        for (const [second, bucket] of target) {
          const count = bucket.groups.get(group) || 0;
          if (!count) continue;
          bucket.groups.delete(group);
          bucket.count -= count;
          if (!bucket.count) target.delete(second);
        }
      }
      groupStarts.delete(group);
    }

    function applySnapshot(snapshot) {
      if (generation !== null && snapshot.generation !== generation) {
        clearLocal();
        groupGenerations.clear();
      }
      generation = snapshot.generation;
      startedAt = snapshot.startedAt;
      globallyPaused = snapshot.paused;
      pausedGroups = new Set(snapshot.pausedGroups);
      for (const [group, revision] of snapshot.groupGenerations || []) groupGenerations.set(group, revision);
      offset = snapshot.now - Date.now();
    }

    function record(msg) {
      const group = grouped ? groupOf?.(msg) || 'all_topics' : null;
      if (globallyPaused || (group !== null && pausedGroups.has(group))) return;
      const slot = Math.floor((Date.now() + offset) / settings.stepMs);
      addToBucket(pending, slot, group);
      addToBucket(localBuckets, slot, group);
      if (group !== null && !groupStarts.has(group)) groupStarts.set(group, Date.now() + offset);
    }

    function updateControlLocally(action, group) {
      if (action === 'reset') {
        clearLocal(group);
        if (!group) {
          globallyPaused = false;
          pausedGroups.clear();
        } else pausedGroups.delete(group);
      } else if (action === 'pause') {
        if (group) {
          pausedGroups.add(group);
          clearLocal(group);
        }
        else globallyPaused = true;
      } else if (action === 'resume') {
        if (group) {
          pausedGroups.delete(group);
          clearLocal(group);
        }
        else {
          globallyPaused = false;
          pausedGroups.clear();
        }
      }
    }

    function controlFrom(msg) {
      const action = msg.speed_reset === true ? 'reset' : msg.speed_pause === true ? 'pause' : msg.speed_resume === true ? 'resume' : null;
      if (!action) return null;
      const group = topicDependent && Object.hasOwn(msg, 'topic') ? canonicalTopic(msg.topic) : null;
      return { action, group };
    }

    function localSnapshot(now) {
      const nowSlot = Math.floor(now / settings.stepMs);
      const firstSlot = nowSlot - settings.windowSlots + 1;
      const groups = new Map();
      let total = 0;
      for (const [slot, bucket] of localBuckets) {
        if (slot < firstSlot || slot > nowSlot) continue;
        if (grouped) {
          for (const [group, count] of bucket.groups) {
            if (pausedGroups.has(group)) continue;
            total += count;
            groups.set(group, (groups.get(group) || 0) + count);
          }
        } else total += bucket.count;
      }
      for (const slot of localBuckets.keys()) if (slot < firstSlot) localBuckets.delete(slot);
      return {
        now,
        total,
        startedAt,
        paused: globallyPaused,
        groups: [...groups].map(([group, count]) => [group, count, groupStarts.get(group) || now])
      };
    }

    function reportMessages(snapshot, degraded) {
      if (snapshot.paused) return [];
      const now = snapshot.now;
      const elapsedMs = Math.max(0, now - snapshot.startedAt);
      const mature = elapsedMs >= settings.windowMs;
      if (opts.ignore && !mature) return [];

      const estimate = (count, since) => {
        if (!opts.estimation || now - since >= settings.windowMs) return count;
        return Math.round(count * settings.windowMs / Math.max(1000, now - since));
      };
      const baseReport = {
        count: estimate(snapshot.total, snapshot.startedAt),
        ratePerSec: Math.round((estimate(snapshot.total, snapshot.startedAt) / settings.windowSeconds) * 1000) / 1000,
        window: settings.legacyWindow,
        from: new Date(now - settings.windowMs).toISOString(),
        to: new Date(now).toISOString(),
        ...(degraded ? { degraded: true } : {})
      };
      if (grouped) {
        baseReport.groups = topGroups(snapshot.groups.map(([group, count]) => [
          topicDependent ? topicFromGroup(group) : group,
          count
        ]));
      }

      if (opts.reportFormat !== 'msg-speed') {
        return [{
          payload: baseReport,
          topic: limiterName,
          redkern: { flowctl: { meter: { name: limiterName }, ...(degraded ? { degraded: true } : {}) } }
        }];
      }

      const speedFields = {
        frequency: settings.frequency,
        interval: settings.interval,
        intervalAndFrequency: `${settings.interval} ${UNIT_LABELS[settings.frequency]}`
      };
      if (!topicDependent) {
        return [{
          payload: baseReport.count,
          ...speedFields,
          ...(degraded ? { degraded: true } : {}),
          redkern: { flowctl: { meter: { name: limiterName }, ...(degraded ? { degraded: true } : {}) } }
        }];
      }
      return snapshot.groups
        .filter(([group]) => !pausedGroups.has(group))
        .filter(([, , since]) => !opts.ignore || now - since >= settings.windowMs)
        .map(([group, count, since]) => {
          const value = estimate(count, since);
          return {
            payload: value,
            ...speedFields,
            topic: topicFromGroup(group),
            ...(degraded ? { degraded: true } : {}),
            redkern: { flowctl: { meter: { name: limiterName, topic: topicFromGroup(group) }, ...(degraded ? { degraded: true } : {}) } }
          };
        });
    }

    function emit(messages, snapshot, degraded) {
      if (!messages.length) return;
      lastReport = { count: snapshot.total, window: settings.legacyWindow, degraded, at: snapshot.now };
      counters.inc('reports');
      registry.set('redkern_flowctl_meter_rate', labels, snapshot.total / settings.windowSeconds);
      node.send([messages, null]);
    }

    function maybeEmit(snapshot, degraded) {
      if (snapshot.paused) return;
      if (!degraded) {
        if (!snapshot.reportReady) return;
        snapshot.now = snapshot.reportedTo;
        maybeEmitReport(snapshot, false);
        return;
      }
      maybeEmitReport(snapshot, degraded);
    }

    function maybeEmitReport(snapshot, degraded) {
      if (snapshot.paused) return;
      if (degraded) {
        if (Math.floor(snapshot.now / 1000) === lastLocalReportSecond) return;
        lastLocalReportSecond = Math.floor(snapshot.now / 1000);
      }
      emit(reportMessages(snapshot, degraded), snapshot, degraded);
    }

    const configurationError = Object.assign(
      new Error(`Msg rate interval must be between 1 second and ${MAX_WINDOW_SECONDS} seconds`),
      { code: 'FLC_CONFIG_INVALID' }
    );

    base.onInput(async (msg, send) => {
      if (invalidWindow) throw configurationError;
      counters.inc('msgs');
      const control = controlFrom(msg);
      if (control) {
        stateRevision += 1;
        updateControlLocally(control.action, control.group);
        try {
          const snapshot = await withRedis(cfg, (backend) => backend.meterControl(meterKey, {
            ...control,
            windowSlots: settings.windowSlots,
            stepMs: settings.stepMs,
            retentionSlots: settings.retentionSlots,
            pauseAtStartup: opts.pauseAtStartup,
            ttlMs: settings.windowMs * 2 + 5000
          }));
          base.noteRedis(true);
          applySnapshot(snapshot);
        } catch (error) {
          if (error.code !== 'FLC_REDIS_DOWN') throw error;
          base.noteRedis(false, error);
        }
        send([null, msg]);
        return;
      }
      record(msg);
      send([null, msg]);
    }, { concurrency: 1, maxQueue: 100000 });

    async function flush() {
      if (flushing || invalidWindow || !palette.rk.enabled || !cfg || cfg.configError || !opts || !meterKey) return;
      flushing = true;
      const sending = pending;
      pending = new Map();
      const requestRevision = stateRevision;
      try {
        const snapshot = await withRedis(cfg, (backend) => backend.meterFlush(meterKey, {
          buckets: [...sending].map(([slot, bucket]) => [
            slot,
            bucket.count,
            [...bucket.groups].map(([group, count]) => [group, count, groupGenerations.get(group) || 0])
          ]),
          generation,
          windowSlots: settings.windowSlots,
          stepMs: settings.stepMs,
          retentionSlots: settings.retentionSlots,
          grouped,
          pauseAtStartup: opts.pauseAtStartup,
          report: true,
          ttlMs: settings.windowMs * 2 + 5000
        }));
        base.noteRedis(true);
        if (requestRevision !== stateRevision) return;
        const previousGeneration = generation;
        applySnapshot(snapshot);
        if (previousGeneration !== null && snapshot.generation !== previousGeneration) {
          pending.clear();
          localBuckets.clear();
          groupStarts.clear();
        }
        await maybeEmit(snapshot, false);
      } catch (error) {
        if (error.code === 'FLC_REDIS_DOWN') {
          base.noteRedis(false, error);
          mergeBuckets(pending, sending);
          const snapshot = localSnapshot(Date.now() + offset);
          if (snapshot.paused) {
            lastLocalReportSecond = Math.floor(snapshot.now / 1000);
          } else {
            await maybeEmit(snapshot, true);
          }
        } else {
          mergeBuckets(pending, sending);
          k.log.error(error, { key: error.code || 'FLC_METER_FLUSH' });
        }
      } finally {
        flushing = false;
      }
    }

    if (palette.rk.enabled && cfg && !cfg.configError && opts && meterKey && !invalidWindow) {
      every(FLUSH_MS, () => { k.track(flush(), { label: 'meter flush' }); }, k.signal);
    }

    base.startTicker(() => {
      counters.rates();
      if (globallyPaused) return ['warn', t('meterPaused')];
      if (!lastReport) return ['ok', t('meterWaiting')];
      return [lastReport.degraded ? 'warn' : 'ok', t(lastReport.degraded ? 'meterPod' : 'meterAll', {
        count: short(lastReport.count),
        window: `${settings.interval} ${UNIT_LABELS[settings.frequency]}`
      })];
    });
    base.register({
      describe: async () => ({
        kind: 'meter', id: node.id, name: limiterName, label: config.name || '',
        rule: `moving ${settings.interval} ${UNIT_LABELS[settings.frequency]}`,
        last: lastReport, local: counters.total(), redisDown: base.isDown()
      })
    });
  }

  RED.nodes.registerType('redkern-flowctl-meter', MeterNode);
}

module.exports = { registerMeter, topGroups, MAX_WINDOW_SECONDS };
