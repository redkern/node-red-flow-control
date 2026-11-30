'use strict';

const { randomUUID } = require('node:crypto');
const kit = require('@redkern/node-red-kit');
const { setupNode } = require('./base.js');
const { stateKey } = require('../keys.js');
const { withRedis, meta, readMeta, codeError, every } = require('../common.js');
const { serializeMsg, deserializeMsg } = require('../serialize.js');
const { short } = require('../format.js');

const DEFAULT_RETRY_ON = 'timeout,ECONNRESET,ECONNREFUSED,EPIPE,EAI_AGAIN,429,5xx';
const HISTORY = 5;

/** FLC-RTY-4: codes and statuses that are worth another attempt. */
function createClassifier(list) {
  const rules = list.map((item) => item.trim()).filter(Boolean).map((item) => item.toLowerCase());
  return function classify(msg) {
    const error = msg.error && typeof msg.error === 'object' ? msg.error : null;
    const code = error && typeof error.code === 'string' ? error.code.toLowerCase() : '';
    const statusRaw = msg.statusCode ?? error?.statusCode ?? error?.status;
    const status = Number.isInteger(Number(statusRaw)) && statusRaw !== null && statusRaw !== '' ? Number(statusRaw) : null;
    const message = error && typeof error.message === 'string' ? error.message.toLowerCase() : '';
    if (!code && status === null) return { retryable: true, code: null };
    for (const rule of rules) {
      if (rule === 'timeout' && (/time(d)?out/.test(code) || /timed out|timeout/.test(message))) return { retryable: true, code: code || 'timeout' };
      if (/^[1-5]xx$/.test(rule) && status !== null && Math.floor(status / 100) === Number(rule[0])) return { retryable: true, code: String(status) };
      if (/^\d{3}$/.test(rule) && status === Number(rule)) return { retryable: true, code: rule };
      if (code && rule === code) return { retryable: true, code };
    }
    return { retryable: false, code: code || (status !== null ? String(status) : null) };
  };
}

/** FLC-RTY-5: Retry-After header (seconds or HTTP date) or the retryAfterMs a limit node left. */
function retryAfterOf(msg) {
  const fromLimit = readMeta(msg).limit?.retryAfterMs;
  const headers = msg.headers && typeof msg.headers === 'object' ? msg.headers : null;
  const raw = headers ? (headers['retry-after'] ?? headers['Retry-After']) : undefined;
  let fromHeader;
  if (raw !== undefined && raw !== null && raw !== '') {
    const text = String(raw).trim();
    if (/^\d+$/.test(text)) fromHeader = Number(text) * 1000;
    else {
      const date = Date.parse(text);
      if (!Number.isNaN(date)) fromHeader = Math.max(0, date - Date.now());
    }
  }
  if (fromHeader !== undefined) return fromHeader;
  return Number.isFinite(fromLimit) && fromLimit > 0 ? fromLimit : undefined;
}

/** Exponential full-jitter delay for a given attempt, through kit backoff (KIT-RES-1). */
function delayFor(attempt, initialMs, maxMs) {
  const ceiling = Math.min(maxMs, initialMs * 2 ** Math.min(attempt - 1, 30));
  return kit.backoff({ initial: ceiling, max: ceiling, jitter: 'full' }).next();
}

function registerRetry(RED, palette) {
  const { registry } = palette;

  /** FLC-RTY-1..7: retry with backoff that survives restarts, then the dlq output. */
  function RetryNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const base = setupNode(RED, palette, node, config, {
      kind: 'retry',
      counters: ['scheduled', 'retry', 'dlq'],
      schema: {
        maxAttempts: { type: 'int', default: 5, min: 1, max: 100 },
        initialMs: { type: 'int', default: 2000, min: 1, max: 86400000 },
        maxMs: { type: 'int', default: 60000, min: 1, max: 86400000 },
        retryOn: { type: 'str', default: DEFAULT_RETRY_ON },
        maxMsgBytes: { type: 'int', default: 262144, min: 1024, max: 516096 },
        visibilityMs: { type: 'int', default: 30000, min: 1000, max: 3600000 },
        pollMs: { type: 'int', default: 1000, min: 100, max: 60000 },
        batch: { type: 'int', default: 50, min: 1, max: 1000 }
      }
    });
    const { t, k, opts, cfg, counters, labels, limiterName } = base;
    const classify = createClassifier((opts?.retryOn || DEFAULT_RETRY_ON).split(','));
    const queueKey = cfg && limiterName ? stateKey(cfg.prefix, limiterName, 'retry') : null;
    const queue = (backend) => backend.coord.delayedQueue(queueKey, { visibilityMs: opts.visibilityMs });
    const pending = { scheduled: 0, ready: 0, processing: 0 };

    function result(value) {
      counters.inc(value);
      registry.inc('redkern_flowctl_retry_total', { ...labels, result: value });
    }

    function toDlq(msg, send, reason) {
      const info = meta(msg).retry || {};
      info.reason = reason;
      meta(msg).retry = info;
      result('dlq');
      send([null, msg]);
    }

    base.onInput(async (msg, send) => {
      if (opts.maxMs < opts.initialMs) throw codeError('FLC_CONFIG_INVALID', 'max delay must not be below the initial delay');
      const previous = readMeta(msg).retry;
      const attempt = (Number.isSafeInteger(previous?.attempt) ? previous.attempt : 0) + 1;
      const errors = Array.isArray(previous?.errors) ? previous.errors.slice(-(HISTORY - 1)) : [];
      const { retryable, code } = classify(msg);
      const errorMessage = msg.error && typeof msg.error.message === 'string' ? msg.error.message : (msg.statusCode ? `HTTP ${msg.statusCode}` : 'failure');
      errors.push({ attempt, at: new Date().toISOString(), code, message: errorMessage.slice(0, 500) });
      const info = { name: limiterName, attempt, maxAttempts: opts.maxAttempts, nextAt: null, errors };
      meta(msg).retry = info;
      if (!retryable) return toDlq(msg, send, 'not_retryable');
      if (attempt >= opts.maxAttempts) return toDlq(msg, send, 'max_attempts');

      const hinted = retryAfterOf(msg);
      const delay = hinted !== undefined ? Math.min(hinted, opts.maxMs) : delayFor(attempt, opts.initialMs, opts.maxMs);
      info.nextAt = Date.now() + delay;
      const failedError = msg.error;
      delete msg.error;
      const { json, dropped } = serializeMsg(msg);
      if (dropped.length) k.log.warn(`retry drops non-serializable msg fields: ${dropped.slice(0, 10).join(', ')}`, { key: 'FLC_RETRY_DROPPED' });
      if (Buffer.byteLength(json) > opts.maxMsgBytes) {
        msg.error = failedError;
        info.nextAt = null;
        return toDlq(msg, send, 'too_large');
      }
      try {
        await withRedis(cfg, (backend) => queue(backend).add(randomUUID().replace(/-/g, ''), info.nextAt, json));
        base.noteRedis(true);
      } catch (error) {
        msg.error = failedError;
        if (error.code !== 'FLC_REDIS_DOWN') throw error;
        base.noteRedis(false, error);
        if (base.policy === 'fail-closed') throw error;
        info.nextAt = null;
        meta(msg).degraded = true;
        return toDlq(msg, send, 'redis_down');
      }
      result('scheduled');
    }, { concurrency: 32, maxQueue: 3200 });

    let polling = false;
    async function poll() {
      if (polling || k.signal.aborted) return;
      const backend = cfg.backend();
      if (!backend || !backend.ready()) return;
      polling = true;
      try {
        // FLC-RTY-3: atomic claim with visibility timeout on any pod; ack after send.
        const items = await withRedis(cfg, (b) => queue(b).claim(opts.batch));
        for (const item of items) {
          if (k.signal.aborted) break;
          let msg;
          try {
            msg = deserializeMsg(item.data);
          } catch (error) {
            k.log.error(`retry item ${item.id} is not valid JSON; dropped`, { key: 'FLC_RETRY_CORRUPT' });
            await withRedis(cfg, (b) => queue(b).ack(item.id, item.token));
            continue;
          }
          msg._msgid = RED.util.generateId();
          node.send([msg, null]);
          result('retry');
          const acked = await withRedis(cfg, (b) => queue(b).ack(item.id, item.token));
          if (!acked) k.log.warn(`retry item ${item.id} was reclaimed before ack; it may be sent twice`, { key: 'FLC_RETRY_ACK_LATE' });
        }
      } catch (error) {
        if (error.code === 'FLC_REDIS_DOWN') base.noteRedis(false, error);
        else k.log.error(error, { key: error.code || 'FLC_RETRY_POLL' });
      } finally {
        polling = false;
      }
    }

    async function refreshStats() {
      try {
        Object.assign(pending, await withRedis(cfg, (b) => queue(b).stats()));
        registry.set('redkern_flowctl_retry_pending', labels, pending.scheduled + pending.processing);
      } catch { /* status shows the outage */ }
    }

    if (palette.rk.enabled && cfg && !cfg.configError && opts && queueKey) {
      every(opts.pollMs, () => { k.track(poll(), { label: 'retry poll', key: 'FLC_RETRY_POLL' }); }, k.signal);
      every(5000, () => { k.track(refreshStats(), { label: 'retry stats' }); }, k.signal);
    }

    base.startTicker(() => {
      counters.rates();
      if (!pending.scheduled && !pending.processing) return ['ok', t('idle')];
      return [pending.scheduled > 0 ? 'warn' : 'ok', t('retryQueue', { delayed: short(pending.scheduled), ready: short(pending.ready) })];
    });
    base.register({
      describe: async () => ({
        kind: 'retry', id: node.id, name: limiterName, label: config.name || '',
        rule: `${opts.maxAttempts} attempts · exp ${opts.initialMs / 1000} s..${opts.maxMs / 1000} s + jitter`,
        pending: await withRedis(cfg, (b) => queue(b).stats()).catch(() => null),
        local: counters.total(), redisDown: base.isDown()
      })
    });
  }

  RED.nodes.registerType('redkern-flowctl-retry', RetryNode);
}

module.exports = { registerRetry, createClassifier, retryAfterOf, delayFor, DEFAULT_RETRY_ON };
