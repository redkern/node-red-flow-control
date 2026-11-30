'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, sleep, createFakeBackend } = require('./helpers.js');

const outputs = [
  { id: 'got', type: 'helper' }, { id: 'timeout', type: 'helper' }, { id: 'released', type: 'helper' },
  { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] }, { id: 'caught', type: 'helper' }
];
function acquire(id, extra) {
  return { id, type: 'redkern-flowctl-acquire', config: 'cfg1', limiter: 'snowflake', max: 3, wires: [['got'], ['timeout']], ...extra };
}
const release = { id: 'rel', type: 'redkern-flowctl-release', config: 'cfg1', wires: [['released']] };

test('FLC-SEM-1 FLC-SEM-2 three slots across three pods, 30 concurrent requests: never more than 3, fences unique', async () => {
  const backend = createFakeBackend();
  const ctx = await load([acquire('a1', { waitMs: 5000 }), acquire('a2', { waitMs: 5000 }), acquire('a3', { waitMs: 5000 }), release, ...outputs], { backend });
  try {
    const out = collect(['got', 'timeout', 'released']);
    let inWork = 0;
    let peak = 0;
    const fences = new Set();
    ctx.helper.getNode('got').on('input', (msg) => {
      inWork += 1;
      peak = Math.max(peak, inWork);
      fences.add(msg.redkern.flowctl.lease.fence);
      setTimeout(() => { inWork -= 1; ctx.helper.getNode('rel').receive(msg); }, 20);
    });
    for (let i = 0; i < 30; i += 1) ctx.helper.getNode(`a${(i % 3) + 1}`).receive({ payload: i });
    await waitFor(() => out.got.length === 30, 10000);
    await waitFor(() => out.released.length === 30, 5000);
    assert.ok(peak <= 3, `peak ${peak}`);
    assert.equal(fences.size, 30, 'fencing token increases per acquire');
    assert.equal(out.timeout.length, 0);
  } finally {
    await ctx.unload();
  }
});

test('FLC-MET-2 semaphore exports its capacity alongside cluster usage', async () => {
  const ctx = await load([acquire('a1', { max: 1 }), ...outputs]);
  try {
    const out = collect(['got']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.got.length === 1);
    const { initializePalette } = require('../../lib/palette.js');
    const metrics = initializePalette(ctx.RED).registry.render();
    assert.match(metrics, /redkern_flowctl_semaphore_capacity\{node="a1"\} 1/);
    assert.match(metrics, /redkern_flowctl_semaphore_in_use\{node="a1"\} 1/);
  } finally {
    await ctx.unload();
  }
});

test('FLC-SEM-2 waitMs 0: no free slot goes to timeout at once; maxWaiting overflow is queue_full', async () => {
  const ctx = await load([acquire('a1', { max: 1 }), acquire('a2', { max: 1, waitMs: 2000, maxWaiting: 1 }), release, ...outputs]);
  try {
    const out = collect(['got', 'timeout']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.got.length === 1);
    ctx.helper.getNode('a1').receive({ payload: 2 });
    await waitFor(() => out.timeout.length === 1);
    assert.equal(out.timeout[0].redkern.flowctl.lease.reason, 'no_slot');
    ctx.helper.getNode('a2').receive({ payload: 3 });
    ctx.helper.getNode('a2').receive({ payload: 4 });
    await waitFor(() => out.timeout.length === 2);
    assert.equal(out.timeout[1].redkern.flowctl.lease.reason, 'queue_full');
    ctx.helper.getNode('rel').receive(out.got[0]);
    await waitFor(() => out.got.length === 2);
  } finally {
    await ctx.unload();
  }
});

test('FLC-SEM-3 lease is renewed while held, so it outlives leaseMs', async () => {
  const ctx = await load([acquire('a1', { max: 1, leaseMs: 1000 }), release, ...outputs]);
  try {
    const out = collect(['got', 'timeout']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.got.length === 1);
    await sleep(1600);
    ctx.helper.getNode('a1').receive({ payload: 2 });
    await waitFor(() => out.timeout.length === 1);
  } finally {
    await ctx.unload();
  }
});

test('FLC-SEM-4 release of an expired lease counts lost_lease and passes msg; msg without lease passes with warning', async () => {
  const clock = { t: 1_800_000_000_000, now() { return this.t; } };
  const backend = createFakeBackend({ clock });
  const ctx = await load([acquire('a1', { max: 1, leaseMs: 1000 }), release, ...outputs], { backend });
  try {
    const out = collect(['got', 'released']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.got.length === 1);
    clock.t += 5000;
    ctx.helper.getNode('rel').receive(out.got[0]);
    await waitFor(() => out.released.length === 1);
    assert.equal(out.released[0].redkern.flowctl.lease.lost, true);
    ctx.helper.getNode('rel').receive({ payload: 'no lease' });
    await waitFor(() => out.released.length === 2);
  } finally {
    await ctx.unload();
  }
});

test('FLC-SEM-5 on close renewals stop and the slot frees within leaseMs', async () => {
  const backend = createFakeBackend();
  const ctx = await load([acquire('a1', { max: 1, leaseMs: 1000 }), acquire('a2', { max: 1, leaseMs: 1000 }), release, ...outputs], { backend });
  try {
    const out = collect(['got', 'timeout']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.got.length === 1);
    await new Promise((resolve) => ctx.helper.getNode('a1').close(false).then(resolve, resolve));
    await sleep(1200);
    ctx.helper.getNode('a2').receive({ payload: 2 });
    await waitFor(() => out.got.length === 2);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-4 acquire is fail-closed by default', async () => {
  const backend = createFakeBackend();
  const ctx = await load([acquire('a1'), release, ...outputs], { backend });
  try {
    backend.setDown(true);
    const out = collect(['caught']);
    ctx.helper.getNode('a1').receive({ payload: 1 });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_REDIS_DOWN');
  } finally {
    await ctx.unload();
  }
});
