'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, createFakeBackend } = require('./helpers.js');
const { createClassifier, retryAfterOf, delayFor, DEFAULT_RETRY_ON } = require('../../lib/nodes/retry.js');
const { serializeMsg, deserializeMsg } = require('../../lib/serialize.js');

const outputs = [{ id: 'again', type: 'helper' }, { id: 'dlq', type: 'helper' }, { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] }, { id: 'caught', type: 'helper' }];
function retry(extra) {
  return { id: 'rt', type: 'redkern-flowctl-retry', config: 'cfg1', limiter: 'push', initialMs: 10, maxMs: 40, pollMs: 100, wires: [['again'], ['dlq']], ...extra };
}

test('FLC-RTY-1 FLC-RTY-3 retries come back on the retry output, after maxAttempts the msg goes to dlq with 5 errors', async () => {
  const ctx = await load([retry(), ...outputs]);
  try {
    const out = collect(['again', 'dlq']);
    const rt = ctx.helper.getNode('rt');
    ctx.helper.getNode('again').on('input', (msg) => {
      msg.error = { message: 'socket hang up', code: 'ECONNRESET' };
      rt.receive(msg);
    });
    rt.receive({ payload: { id: 1 }, error: { message: 'socket hang up', code: 'ECONNRESET' } });
    await waitFor(() => out.dlq.length === 1, 8000);
    assert.equal(out.again.length, 4);
    const info = out.dlq[0].redkern.flowctl.retry;
    assert.equal(info.attempt, 5);
    assert.equal(info.reason, 'max_attempts');
    assert.equal(info.errors.length, 5);
    assert.deepEqual(info.errors.map((error) => error.attempt), [1, 2, 3, 4, 5]);
    assert.deepEqual(out.dlq[0].payload, { id: 1 });
  } finally {
    await ctx.unload();
  }
});

test('FLC-RTY-2 FLC-RTY-3 the delay lives in the queue: a new pod (node) picks the msg up after a restart', async () => {
  const backend = createFakeBackend();
  const first = await load([retry({ pollMs: 60000 }), ...outputs], { backend });
  first.helper.getNode('rt').receive({ payload: Buffer.from('abc'), error: { code: 'ETIMEDOUT', message: 'timeout' } });
  await waitFor(async () => true);
  await new Promise((resolve) => setTimeout(resolve, 50));
  await first.unload();
  const second = await load([retry({ pollMs: 100 }), ...outputs], { backend });
  try {
    const out = collect(['again']);
    await waitFor(() => out.again.length === 1, 3000);
    assert.ok(Buffer.isBuffer(out.again[0].payload));
    assert.equal(out.again[0].payload.toString(), 'abc');
    assert.equal(out.again[0].redkern.flowctl.retry.attempt, 1);
    assert.equal(out.again[0].error, undefined, 'failed error moves to the history');
  } finally {
    await second.unload();
  }
});

test('FLC-RTY-2 too large msg goes to dlq at once with reason too_large; req/res are dropped', async () => {
  const ctx = await load([retry({ maxMsgBytes: 1024 }), ...outputs]);
  try {
    const out = collect(['dlq']);
    ctx.helper.getNode('rt').receive({ payload: 'x'.repeat(5000), error: { code: 'ECONNRESET', message: 'reset' } });
    await waitFor(() => out.dlq.length === 1);
    assert.equal(out.dlq[0].redkern.flowctl.retry.reason, 'too_large');
  } finally {
    await ctx.unload();
  }
  const { json, dropped } = serializeMsg({ payload: 1, req: {}, res: {}, fn: () => 1 });
  assert.deepEqual(JSON.parse(json), { payload: 1 });
  assert.deepEqual(dropped.sort(), ['fn', 'req', 'res']);
  const buffer = deserializeMsg(serializeMsg({ payload: { data: Buffer.from([1, 2]) } }).json);
  assert.deepEqual([...buffer.payload.data], [1, 2]);
});

test('FLC-RTY-4 classification: 400 goes to dlq at once, 503 and timeouts retry', async () => {
  const classify = createClassifier(DEFAULT_RETRY_ON.split(','));
  assert.equal(classify({ statusCode: 400 }).retryable, false);
  assert.equal(classify({ statusCode: 503 }).retryable, true);
  assert.equal(classify({ statusCode: 429 }).retryable, true);
  assert.equal(classify({ error: { code: 'ETIMEDOUT' } }).retryable, true);
  assert.equal(classify({ error: { code: 'ECONNREFUSED' } }).retryable, true);
  assert.equal(classify({ error: { code: 'EINVAL' } }).retryable, false);
  const ctx = await load([retry(), ...outputs]);
  try {
    const out = collect(['dlq', 'again']);
    ctx.helper.getNode('rt').receive({ payload: 1, statusCode: 400 });
    await waitFor(() => out.dlq.length === 1);
    assert.equal(out.dlq[0].redkern.flowctl.retry.reason, 'not_retryable');
    assert.equal(out.again.length, 0);
  } finally {
    await ctx.unload();
  }
});

test('FLC-RTY-5 Retry-After and limit retryAfterMs take priority over backoff, capped at max', () => {
  assert.equal(retryAfterOf({ headers: { 'retry-after': '7' } }), 7000);
  assert.equal(retryAfterOf({ redkern: { flowctl: { limit: { retryAfterMs: 1234 } } } }), 1234);
  assert.equal(retryAfterOf({}), undefined);
  for (let attempt = 1; attempt < 10; attempt += 1) {
    const delay = delayFor(attempt, 2000, 60000);
    assert.ok(delay >= 0 && delay <= Math.min(60000, 2000 * 2 ** (attempt - 1)));
  }
});

test('FLC-RTY-6 FLC-RTY-7 dlq is a plain output; trace context survives the queue', async () => {
  const ctx = await load([retry({ maxAttempts: 2 }), ...outputs]);
  try {
    const out = collect(['again', 'dlq']);
    const trace = { traceparent: '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01', startedAt: 1, origin: 'kafka:x' };
    ctx.helper.getNode('rt').receive({ payload: 1, redkern: { trace }, error: { code: 'ECONNRESET', message: 'x' } });
    await waitFor(() => out.again.length === 1, 3000);
    assert.deepEqual(out.again[0].redkern.trace, trace);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-4 retry is fail-closed by default; fail-open sends to dlq with reason redis_down', async () => {
  const backend = createFakeBackend();
  const ctx = await load([retry(), { ...retry({ onRedisDown: 'fail-open' }), id: 'rt2', limiter: 'push2' }, ...outputs], { backend });
  try {
    backend.setDown(true);
    const out = collect(['caught', 'dlq']);
    ctx.helper.getNode('rt').receive({ payload: 1, error: { code: 'ECONNRESET', message: 'x' } });
    ctx.helper.getNode('rt2').receive({ payload: 2, error: { code: 'ECONNRESET', message: 'x' } });
    await waitFor(() => out.caught.length === 1 && out.dlq.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_REDIS_DOWN');
    assert.equal(out.dlq[0].redkern.flowctl.retry.reason, 'redis_down');
  } finally {
    await ctx.unload();
  }
});
