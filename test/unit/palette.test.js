'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, helper } = require('./helpers.js');
const { createRegistry } = require('../../lib/metrics.js');
const keys = require('../../lib/keys.js');
const { resolvePolicy } = require('../../lib/common.js');

test('FLC-CFG-2 key layout redkern:flc:{name}:kind:key with one hash tag', () => {
  assert.equal(keys.stateKey('redkern:flc', 'trip', 'dup', 't1'), 'redkern:flc:{trip}:dup:t1');
  assert.throws(() => keys.stateKey('redkern:flc', 'bad{name}', 'dup', 'x'), /Limiter name/);
});

test('FLC-CFG-3 key from msg path, string and template; long keys hashed; no JSONata', () => {
  const msg = { payload: { riderId: 42, city: 'kyiv' } };
  assert.equal(keys.createKeyResolver('msg', 'payload.riderId')(msg), '42');
  assert.equal(keys.createKeyResolver('str', 'rider:{{payload.riderId}}:{{payload.city}}')(msg), 'rider:42:kyiv');
  assert.equal(keys.createKeyResolver('str', 'global-provider')(msg), 'global-provider');
  assert.match(keys.normalizeEntity('x'.repeat(201)), /^sha1:[0-9a-f]{40}$/);
  assert.equal(keys.normalizeEntity('x'.repeat(200)), 'x'.repeat(200));
  assert.match(keys.normalizeEntity('has{brace}'), /^sha1:/);
  assert.throws(() => keys.createKeyResolver('str', 'a:{{$string(payload)}}'), /dotted/);
  assert.throws(() => keys.createKeyResolver('str', 'rider:{{payload.none}}')(msg), (error) => error.code === 'FLC_KEY_EMPTY');
  assert.throws(() => keys.createKeyResolver('msg', 'payload.none')(msg), (error) => error.code === 'FLC_KEY_EMPTY');
});

test('FLC-CFG-4 policy: node setting, then config, then the node kind default', () => {
  assert.equal(resolvePolicy('dedupe', 'config', 'kind'), 'fail-closed');
  assert.equal(resolvePolicy('limit', 'config', 'kind'), 'fail-open');
  assert.equal(resolvePolicy('limit', 'config', 'fail-closed'), 'fail-closed');
  assert.equal(resolvePolicy('dedupe', 'fail-open', 'fail-closed'), 'fail-open');
  assert.equal(resolvePolicy('meter', 'config', 'kind'), 'fail-open');
  assert.equal(resolvePolicy('acquire', 'config', 'kind'), 'fail-closed');
  assert.equal(resolvePolicy('retry', 'config', 'kind'), 'fail-closed');
});

test('FLC-MET-1 metrics render Prometheus text 0.0.4 without entity keys as labels', () => {
  const registry = createRegistry();
  registry.inc('redkern_flowctl_dedupe_total', { node: 'n1', result: 'new' }, 3);
  registry.observe('redkern_flowctl_limit_delay_seconds', { node: 'n1' }, 0.2);
  registry.set('redkern_flowctl_semaphore_in_use', { node: 'n2' }, 2);
  const text = registry.render();
  assert.match(text, /redkern_flowctl_dedupe_total\{node="n1",result="new"\} 3/);
  assert.match(text, /redkern_flowctl_limit_delay_seconds_bucket\{node="n1",le="0.25"\} 1/);
  assert.match(text, /# TYPE redkern_flowctl_redis_errors_total counter/);
  for (const name of ['dedupe_total', 'commit_total', 'limit_total', 'limit_delay_seconds', 'semaphore_in_use', 'semaphore_wait_seconds',
    'semaphore_lost_lease_total', 'retry_total', 'retry_pending', 'meter_rate', 'redis_errors_total']) {
    assert.match(text, new RegExp(`# TYPE redkern_flowctl_${name} `));
  }
  registry.removeNode('n1');
  assert.doesNotMatch(registry.render(), /node="n1"/);
});

test('FLC-MET-1 node metrics reach the registry through dedupe traffic', async () => {
  const ctx = await load([
    { id: 'dd', type: 'redkern-flowctl-dedupe', config: 'cfg1', limiter: 'm', key: 'payload', keyType: 'msg', wires: [['a'], ['b']] },
    { id: 'a', type: 'helper' }, { id: 'b', type: 'helper' }
  ]);
  try {
    const out = collect(['a', 'b']);
    ctx.helper.getNode('dd').receive({ payload: 'k' });
    ctx.helper.getNode('dd').receive({ payload: 'k' });
    await waitFor(() => out.a.length + out.b.length === 2);
    const { initializePalette } = require('../../lib/palette.js');
    const text = initializePalette(ctx.RED).registry.render();
    assert.match(text, /redkern_flowctl_dedupe_total\{node="dd",result="new"\} 1/);
    assert.match(text, /redkern_flowctl_dedupe_total\{node="dd",result="duplicate"\} 1/);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CTL-2 REDKERN_FLOWCTL_ENABLED=false sends every msg to catch with FLC_DISABLED', async () => {
  process.env.REDKERN_FLOWCTL_ENABLED = 'false';
  let ctx;
  try {
    ctx = await loadDisabled();
    const out = collect(['caught', 'a']);
    ctx.getNode('dd').receive({ payload: 'k' });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_DISABLED');
    assert.equal(out.a.length, 0);
  } finally {
    delete process.env.REDKERN_FLOWCTL_ENABLED;
    await helper.unload();
  }
});

async function loadDisabled() {
  const flowctl = require('../../nodes/flowctl.js');
  const catchNode = require('@node-red/nodes/core/common/25-catch.js');
  await helper.load([catchNode, flowctl], [
    { id: 'f1', type: 'tab' },
    { id: 'cfg1', type: 'redkern-flowctl-config', redisHost: 'localhost', z: 'f1' },
    { id: 'dd', type: 'redkern-flowctl-dedupe', z: 'f1', config: 'cfg1', limiter: 'x', key: 'payload', keyType: 'msg', wires: [['a'], []] },
    { id: 'ctch', type: 'catch', z: 'f1', scope: null, wires: [['caught']] },
    { id: 'a', type: 'helper', z: 'f1' }, { id: 'caught', type: 'helper', z: 'f1' }
  ]);
  return helper;
}

test('FLC-CFG-1 node without config node reports FLC_CONFIG_MISSING to catch', async () => {
  const ctx = await load([
    { id: 'dd', type: 'redkern-flowctl-dedupe', limiter: 'x', key: 'payload', keyType: 'msg', wires: [['a'], []] },
    { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] }, { id: 'a', type: 'helper' }, { id: 'caught', type: 'helper' }
  ]);
  try {
    const out = collect(['caught']);
    ctx.helper.getNode('dd').receive({ payload: 'k' });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_CONFIG_MISSING');
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-2 invalid Redis configuration never falls back to another prefix or fail-open', async () => {
  const ctx = await load([
    { id: 'bad-prefix', type: 'redkern-flowctl-config', redisHost: 'localhost', keyPrefix: 'bad{prefix}' },
    { id: 'bad-timeout', type: 'redkern-flowctl-config', redisHost: 'localhost', commandTimeoutMs: -1 },
    ...['bad-prefix', 'bad-timeout'].map((config, index) => ({
      id: `lim${index}`, type: 'redkern-flowctl-limit', config, limiter: 'x',
      onRedisDown: 'fail-open', wires: [['a'], []]
    })),
    { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] },
    { id: 'a', type: 'helper' }, { id: 'caught', type: 'helper' }
  ]);
  try {
    const out = collect(['caught', 'a']);
    ctx.helper.getNode('lim0').receive({ payload: 1 });
    ctx.helper.getNode('lim1').receive({ payload: 2 });
    await waitFor(() => out.caught.length === 2);
    assert.deepEqual(out.caught.map((msg) => msg.error.code), ['FLC_CONFIG_INVALID', 'FLC_CONFIG_INVALID']);
    assert.equal(out.a.length, 0);
    assert.equal(ctx.backend.calls.total, 0);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-5 every decision of dedupe, limit and acquire is one backend call per msg', async () => {
  const { createFakeBackend } = require('../../testing.js');
  const backend = createFakeBackend();
  const ctx = await load([
    { id: 'dd', type: 'redkern-flowctl-dedupe', config: 'cfg1', limiter: 'n1', key: 'payload', keyType: 'msg', wires: [['lim'], []] },
    { id: 'lim', type: 'redkern-flowctl-limit', config: 'cfg1', limiter: 'n2', rate: 1000, burst: 1000, wires: [['acq'], []] },
    { id: 'acq', type: 'redkern-flowctl-acquire', config: 'cfg1', limiter: 'n3', max: 100, wires: [['a'], []] },
    { id: 'a', type: 'helper' }
  ], { backend });
  try {
    const out = collect(['a']);
    const before = backend.calls.total;
    ctx.helper.getNode('dd').receive({ payload: 'one' });
    await waitFor(() => out.a.length === 1);
    assert.equal(backend.calls.total - before, 3);
  } finally {
    await ctx.unload();
  }
});
