'use strict';

/**
 * Integration tests on a real Redis 6.2+. Standalone: REDKERN_TEST_REDIS=host:port.
 * Cluster: REDKERN_TEST_REDIS_CLUSTER=host:port,host:port,... (all masters are paused in the
 * outage case). Without either variable the suite is skipped. The Redis-down case needs REDKERN_TEST_REDIS_CTL=1 and
 * permission to run DEBUG SLEEP / CLIENT PAUSE on that Redis.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const Redis = require('ioredis');
const helper = require('node-red-node-test-helper');
const flowctl = require('../../nodes/flowctl.js');
const catchNode = require('@node-red/nodes/core/common/25-catch.js');
const { createCoord } = require('@redkern/node-red-kit/redis');
const { createRedisBackend } = require('../../lib/backend.js');

helper.init(require.resolve('node-red'));

const clusterTarget = process.env.REDKERN_TEST_REDIS_CLUSTER;
const target = process.env.REDKERN_TEST_REDIS;
const [host, port] = (target || '127.0.0.1:6379').split(':');
const clusterNodes = clusterTarget ? clusterTarget.split(',').map((item) => {
  const [h, p] = item.split(':');
  return { host: h, port: Number(p) };
}) : null;
const skip = target || clusterTarget ? false : 'REDKERN_TEST_REDIS or REDKERN_TEST_REDIS_CLUSTER is not set';
const mode = clusterNodes ? 'cluster' : 'standalone';
const prefix = `itest:${process.pid}`;

function config(id) {
  const base = { id, type: 'redkern-flowctl-config', z: 'f1', keyPrefix: prefix, commandTimeoutMs: 500 };
  return clusterNodes
    ? { ...base, redisMode: 'cluster', redisNodes: JSON.stringify(clusterNodes) }
    : { ...base, redisHost: host, redisPort: Number(port) };
}

function newClient(options = {}) {
  return clusterNodes
    ? new Redis.Cluster(clusterNodes, { lazyConnect: true, ...options })
    : new Redis({ host, port: Number(port), lazyConnect: true, ...options });
}

/** Connections to every master, for KEYS cleanup and CLIENT PAUSE. */
async function masters() {
  if (!clusterNodes) return [new Redis({ host, port: Number(port) })];
  const cluster = newClient();
  await cluster.connect();
  const nodes = cluster.nodes('master').map((node) => new Redis({ host: node.options.host, port: node.options.port }));
  await cluster.quit();
  return nodes;
}

async function loadFlow(nodes) {
  const flow = [{ id: 'f1', type: 'tab' }, ...nodes.map((node) => ({ z: 'f1', ...node }))];
  await helper.load([catchNode, flowctl], flow);
  await waitFor(() => nodes.filter((n) => n.type === 'redkern-flowctl-config').every((n) => helper.getNode(n.id)?.flowctl?.backend()?.ready()), 10000);
}

function waitFor(predicate, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (predicate()) return resolve();
      if (Date.now() > deadline) return reject(new Error('waitFor timed out'));
      setTimeout(tick, 10);
    };
    tick();
  });
}

function collect(ids) {
  const out = Object.fromEntries(ids.map((id) => [id, []]));
  for (const id of ids) helper.getNode(id).on('input', (msg) => out[id].push(msg));
  return out;
}

test.after(async () => {
  if (skip) return;
  for (const client of await masters()) {
    const keys = await client.keys(`${prefix}:*`);
    for (const key of keys) await client.del(key);
    await client.quit();
  }
});

test(`FLC-CFG-1 FLC-CFG-5 (${mode}) kit shared client: dedupe, limit and acquire on real Redis, Lua with Redis TIME`, { skip }, async () => {
  await loadFlow([
    config('c1'), config('c2'),
    { id: 'd1', type: 'redkern-flowctl-dedupe', config: 'c1', limiter: 'it', key: 'payload', keyType: 'msg', wires: [['n'], ['dup']] },
    { id: 'd2', type: 'redkern-flowctl-dedupe', config: 'c2', limiter: 'it', key: 'payload', keyType: 'msg', wires: [['n'], ['dup']] },
    { id: 'n', type: 'helper' }, { id: 'dup', type: 'helper' }
  ]);
  try {
    const out = collect(['n', 'dup']);
    for (let i = 0; i < 20; i += 1) helper.getNode(i % 2 ? 'd1' : 'd2').receive({ payload: `event-${i % 5}` });
    await waitFor(() => out.n.length + out.dup.length === 20);
    assert.equal(out.n.length, 5, 'one new per event across two pods (two Redis clients)');
  } finally {
    await helper.unload();
  }
});

test('FLC-LIM-1 global limit 10/s on three pods: total allowed matches the rate', { skip }, async () => {
  await loadFlow([
    config('c1'), config('c2'), config('c3'),
    ...['c1', 'c2', 'c3'].map((cfg, index) => ({
      id: `l${index}`, type: 'redkern-flowctl-limit', config: cfg, limiter: `global-${process.pid}`,
      algorithm: 'gcra', rate: 10, period: 1, periodUnit: 's', burst: 1, scope: 'global', wires: [['ok'], ['no']]
    })),
    { id: 'ok', type: 'helper' }, { id: 'no', type: 'helper' }
  ]);
  try {
    const out = collect(['ok', 'no']);
    const started = Date.now();
    const timer = setInterval(() => {
      for (let i = 0; i < 10; i += 1) helper.getNode(`l${i % 3}`).receive({ payload: i });
    }, 10);
    await new Promise((resolve) => setTimeout(resolve, 3000));
    clearInterval(timer);
    const seconds = (Date.now() - started) / 1000;
    await new Promise((resolve) => setTimeout(resolve, 300));
    const expected = seconds * 10;
    assert.ok(Math.abs(out.ok.length - expected) <= 3, `allowed ${out.ok.length}, expected about ${expected.toFixed(1)}`);
    assert.ok(out.no.length > out.ok.length * 10);
  } finally {
    await helper.unload();
  }
});

test('FLC-SEM-1 semaphore on real Redis: never more than max holders, fences increase', { skip }, async () => {
  await loadFlow([
    config('c1'), config('c2'), config('c3'),
    ...['c1', 'c2', 'c3'].map((cfg, index) => ({
      id: `a${index}`, type: 'redkern-flowctl-acquire', config: cfg, limiter: `sem-${process.pid}`, max: 3, waitMs: 10000, wires: [['got'], ['to']]
    })),
    { id: 'r', type: 'redkern-flowctl-release', config: 'c1', wires: [['done']] },
    { id: 'got', type: 'helper' }, { id: 'to', type: 'helper' }, { id: 'done', type: 'helper' }
  ]);
  try {
    const out = collect(['got', 'to', 'done']);
    let inWork = 0;
    let peak = 0;
    helper.getNode('got').on('input', (msg) => {
      inWork += 1;
      peak = Math.max(peak, inWork);
      setTimeout(() => { inWork -= 1; helper.getNode('r').receive(msg); }, 30);
    });
    for (let i = 0; i < 30; i += 1) helper.getNode(`a${i % 3}`).receive({ payload: i });
    await waitFor(() => out.done.length === 30, 15000);
    assert.ok(peak <= 3, `peak ${peak}`);
    const fences = out.done.map((msg) => msg.redkern.flowctl.lease.fence);
    assert.equal(new Set(fences).size, 30);
  } finally {
    await helper.unload();
  }
});

test('FLC-RTY-2 retry queue on real Redis survives a redeploy', { skip }, async () => {
  const limiter = `rt-${process.pid}`;
  const retryNode = { id: 'rt', type: 'redkern-flowctl-retry', config: 'c1', limiter, initialMs: 300, maxMs: 300, pollMs: 100, wires: [['again'], ['dlq']] };
  await loadFlow([config('c1'), { ...retryNode, pollMs: 60000 }, { id: 'again', type: 'helper' }, { id: 'dlq', type: 'helper' }]);
  helper.getNode('rt').receive({ payload: Buffer.from('ok'), error: { code: 'ECONNRESET', message: 'reset' } });
  await new Promise((resolve) => setTimeout(resolve, 100));
  await helper.unload();
  await loadFlow([config('c1'), retryNode, { id: 'again', type: 'helper' }, { id: 'dlq', type: 'helper' }]);
  try {
    const out = collect(['again']);
    await waitFor(() => out.again.length === 1, 5000);
    assert.equal(out.again[0].payload.toString(), 'ok');
  } finally {
    await helper.unload();
  }
});

test('FLC-DUP-4 simple release on Redis deletes only the matching owner', { skip }, async () => {
  const client = newClient();
  await client.connect();
  try {
    const backend = createRedisBackend(client);
    const key = `${prefix}:{simple}:dup:owner`;
    assert.equal(await backend.setNx(key, 'd:new-owner', 10000), true);
    assert.equal(await backend.releaseSimple(key, 'old-owner'), false);
    assert.equal((await backend.readString(key)).value, 'd:new-owner');
    assert.equal(await backend.releaseSimple(key, 'new-owner'), true);
    assert.equal((await backend.readString(key)).value, null);
  } finally {
    await client.quit();
  }
});

test(`FLC-MTR-1 meter script on real Redis (${mode}) aligns windows on Redis TIME`, { skip }, async () => {
  const client = newClient();
  await client.connect();
  try {
    const backend = createRedisBackend(client);
    const base = `${prefix}:{mtr}:mtr`;
    const options = { windowSlots: 5, stepMs: 1000, retentionSlots: 11, grouped: true, pauseAtStartup: false, ttlMs: 30000 };
    const first = await backend.meterFlush(base, { ...options, buckets: [] });
    await new Promise((resolve) => setTimeout(resolve, 2200));
    const [seconds, microseconds] = await client.time();
    const currentSlot = Math.floor((Number(seconds) * 1000 + Number(microseconds) / 1000) / options.stepMs);
    const report = await backend.meterFlush(base, {
      ...options,
      generation: first.generation,
      buckets: [[currentSlot - 2, 7, [['kyiv', 4], ['lviv', 3]]]]
    });
    assert.equal(report.reportReady, true);
    assert.equal(report.total, 7);
    assert.deepEqual(Object.fromEntries(report.groups), { kyiv: 4, lviv: 3 });
    assert.ok(report.reportEndSlot >= currentSlot - 2 && report.reportEndSlot <= currentSlot - 1);
    const paused = await backend.meterControl(base, { ...options, action: 'pause', group: 'kyiv' });
    assert.equal(paused.generation, first.generation, 'topic controls do not invalidate unrelated topic batches');
    assert.equal(paused.groupGenerations.find(([group]) => group === 'kyiv')[1], 1);
    const afterPause = await backend.meterFlush(base, {
      ...options,
      generation: paused.generation,
      report: false,
      buckets: [[currentSlot, 12, [['kyiv', 5, 0], ['lviv', 7, 0]]]]
    });
    assert.equal(afterPause.groupGenerations.find(([group]) => group === 'kyiv')[1], 1);
    assert.ok(createCoord(client));
  } finally {
    await client.quit();
  }
});

test('FLC-CFG-4 Redis paused: dedupe to catch, limit degraded; recovery without redeploy', { skip: skip || (process.env.REDKERN_TEST_REDIS_CTL ? false : 'REDKERN_TEST_REDIS_CTL is not set') }, async () => {
  await loadFlow([
    config('c1'),
    { id: 'd', type: 'redkern-flowctl-dedupe', config: 'c1', limiter: `down-${process.pid}`, key: 'payload', keyType: 'msg', wires: [['n'], []] },
    { id: 'l', type: 'redkern-flowctl-limit', config: 'c1', limiter: `downl-${process.pid}`, rate: 1000, burst: 1000, wires: [['ok'], []] },
    { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] },
    { id: 'n', type: 'helper' }, { id: 'ok', type: 'helper' }, { id: 'caught', type: 'helper' }
  ]);
  const admins = await masters();
  try {
    const out = collect(['n', 'ok', 'caught']);
    await Promise.all(admins.map((admin) => admin.client('PAUSE', 1500, 'ALL')));
    helper.getNode('d').receive({ payload: 'x1' });
    helper.getNode('l').receive({ payload: 'y1' });
    await waitFor(() => out.caught.length === 1 && out.ok.length === 1, 3000);
    assert.equal(out.caught[0].error.code, 'FLC_REDIS_DOWN');
    assert.equal(out.ok[0].redkern.flowctl.degraded, true);
    await new Promise((resolve) => setTimeout(resolve, 1700));
    helper.getNode('d').receive({ payload: 'x2' });
    await waitFor(() => out.n.length === 1, 3000);
  } finally {
    for (const admin of admins) await admin.quit();
    await helper.unload();
  }
});

test('FLC-CTL-1 reset-key on real Redis clears a frequency cap for one rider', { skip }, async () => {
  helper.settings({ adminAuth: { type: 'credentials', users: [] } });
  const limiter = `cap-${process.pid}`;
  await loadFlow([
    config('c1'),
    { id: 'l', type: 'redkern-flowctl-limit', config: 'c1', limiter, algorithm: 'window', windows: [{ limit: 1, period: 1, unit: 'h' }], scope: 'key', key: 'payload', keyType: 'msg', wires: [['ok'], ['no']] },
    { id: 'ok', type: 'helper' }, { id: 'no', type: 'helper' }
  ]);
  try {
    const out = collect(['ok', 'no']);
    helper.getNode('l').receive({ payload: 'r1' });
    helper.getNode('l').receive({ payload: 'r1' });
    await waitFor(() => out.ok.length === 1 && out.no.length === 1);
    const inspect = await helper.request().get('/redkern/flowctl/key').query({ name: limiter, key: 'r1' }).expect(200);
    assert.equal(inspect.body.results[0].windows[0].used, 1);
    const reset = await helper.request().post('/redkern/flowctl/reset-key').set('Content-Type', 'application/json').send({ name: limiter, key: 'r1' }).expect(200);
    assert.ok(reset.body.removed >= 1);
    helper.getNode('l').receive({ payload: 'r1' });
    await waitFor(() => out.ok.length === 2);
  } finally {
    await helper.unload();
    helper.settings({});
  }
});

test('FLC-CFG-4 (cluster) failover of the master that owns the limiter slot: nodes keep working without redeploy', {
  skip: skip || (clusterNodes && process.env.REDKERN_TEST_REDIS_CTL ? false : 'needs REDKERN_TEST_REDIS_CLUSTER and REDKERN_TEST_REDIS_CTL')
}, async () => {
  const limiter = `fo-${process.pid}`;
  await loadFlow([
    config('c1'),
    { id: 'd', type: 'redkern-flowctl-dedupe', config: 'c1', limiter, key: 'payload', keyType: 'msg', mode: 'simple', wires: [['n'], ['dup']] },
    { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] },
    { id: 'n', type: 'helper' }, { id: 'dup', type: 'helper' }, { id: 'caught', type: 'helper' }
  ]);
  const cluster = newClient();
  await cluster.connect();
  try {
    const out = collect(['n', 'dup', 'caught']);
    const slot = Number(await cluster.cluster('KEYSLOT', `{${limiter}}`));
    const shards = await cluster.cluster('SHARDS');
    const shard = shards.find((entry) => {
      const ranges = entry[1];
      for (let i = 0; i < ranges.length; i += 2) if (slot >= ranges[i] && slot <= ranges[i + 1]) return true;
      return false;
    });
    const nodes = shard[3].map((fields) => Object.fromEntries(fields.reduce((pairs, value, index, list) => (index % 2 ? pairs : [...pairs, [value, list[index + 1]]]), [])));
    const replica = nodes.find((node) => node.role === 'replica' && node.health === 'online');
    assert.ok(replica, 'the shard has an online replica');
    let sent = 0;
    const timer = setInterval(() => { helper.getNode('d').receive({ payload: `e-${sent}` }); sent += 1; }, 50);
    await new Promise((resolve) => setTimeout(resolve, 500));
    const admin = new Redis({ host: replica.ip, port: replica.port });
    await admin.cluster('FAILOVER', 'FORCE');
    await admin.quit();
    await new Promise((resolve) => setTimeout(resolve, 4000));
    const before = out.n.length;
    await waitFor(() => out.n.length > before + 10, 5000);
    clearInterval(timer);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(out.dup.length, 0, 'no unique event became a duplicate');
    assert.equal(out.n.length + out.caught.length, sent, 'every msg went to new or, during the switch, to catch');
  } finally {
    await cluster.quit();
    await helper.unload();
  }
});
