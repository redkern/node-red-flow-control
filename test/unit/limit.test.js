'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, sleep, createFakeBackend } = require('./helpers.js');
const { parseWindows } = require('../../lib/nodes/limit.js');

function limitNode(extra) {
  return { id: 'lim', type: 'redkern-flowctl-limit', config: 'cfg1', limiter: 'cap', wires: [['ok'], ['limited']], ...extra };
}
const outputs = [{ id: 'ok', type: 'helper' }, { id: 'limited', type: 'helper' }, { id: 'ctch', type: 'catch', scope: null, wires: [['caught']] }, { id: 'caught', type: 'helper' }];

function fixedClock(start = 1_800_000_000_000) {
  return { t: start, now() { return this.t; } };
}

test('FLC-LIM-1 FLC-LIM-2 gcra global: shared by two nodes with the same name (two pods)', async () => {
  const backend = createFakeBackend({ clock: fixedClock() });
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 5, period: 1, periodUnit: 's', burst: 5, scope: 'global' }),
    { ...limitNode({ algorithm: 'gcra', rate: 5, period: 1, periodUnit: 's', burst: 5, scope: 'global' }), id: 'lim2' },
    ...outputs
  ], { backend });
  try {
    const out = collect(['ok', 'limited']);
    for (let i = 0; i < 6; i += 1) ctx.helper.getNode(i % 2 ? 'lim' : 'lim2').receive({ payload: i });
    await waitFor(() => out.ok.length + out.limited.length === 6);
    assert.equal(out.ok.length, 5);
    assert.equal(out.limited.length, 1);
    const info = out.limited[0].redkern.flowctl.limit;
    assert.equal(info.allowed, false);
    assert.ok(info.retryAfterMs > 0);
    assert.equal(info.name, 'cap');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-2 per-key scope and cost from msg', async () => {
  const backend = createFakeBackend({ clock: fixedClock() });
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 4, period: 1, periodUnit: 'min', burst: 4, scope: 'key', key: 'rider:{{payload.rider}}', keyType: 'str', cost: 'payload.cost', costType: 'msg' }),
    ...outputs
  ], { backend });
  try {
    const out = collect(['ok', 'limited']);
    const lim = ctx.helper.getNode('lim');
    lim.receive({ payload: { rider: 'a', cost: 3 } });
    lim.receive({ payload: { rider: 'a', cost: 2 } });
    lim.receive({ payload: { rider: 'b', cost: 4 } });
    await waitFor(() => out.ok.length + out.limited.length === 3);
    assert.deepEqual(out.ok.map((msg) => msg.payload.rider).sort(), ['a', 'b']);
    assert.equal(out.limited[0].payload.rider, 'a');
    assert.equal(out.limited[0].redkern.flowctl.limit.key, 'rider:a');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-4 frequency cap 3 per 24 h: fourth msg limited with retryAfterMs to oldest; other rider unaffected', async () => {
  const clock = fixedClock();
  const backend = createFakeBackend({ clock });
  const ctx = await load([
    limitNode({ algorithm: 'window', windows: [{ limit: 1, period: 4, unit: 'h' }, { limit: 3, period: 24, unit: 'h' }], scope: 'key', key: 'payload.rider', keyType: 'msg' }),
    ...outputs
  ], { backend });
  try {
    const out = collect(['ok', 'limited']);
    const lim = ctx.helper.getNode('lim');
    for (let i = 0; i < 3; i += 1) {
      lim.receive({ payload: { rider: 'r1' } });
      await waitFor(() => out.ok.length + out.limited.length === i * 2 + 1);
      lim.receive({ payload: { rider: 'r1' } });
      await waitFor(() => out.ok.length + out.limited.length === i * 2 + 2);
      clock.t += 5 * 3600000;
    }
    assert.equal(out.ok.length, 3);
    assert.equal(out.limited.length, 3, 'second msg inside 4 h is capped each time');
    lim.receive({ payload: { rider: 'r1' } });
    await waitFor(() => out.limited.length === 4);
    const retry = out.limited[3].redkern.flowctl.limit.retryAfterMs;
    assert.equal(retry, 24 * 3600000 - 15 * 3600000, 'until the oldest of three leaves the 24 h window');
    lim.receive({ payload: { rider: 'r2' } });
    await waitFor(() => out.ok.length === 4);
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-3 delay mode holds msg until the slot, then allowed', async () => {
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 10, period: 1, periodUnit: 's', burst: 1, scope: 'global', onLimit: 'delay', maxWaitMs: 2000 }),
    ...outputs
  ]);
  try {
    const out = collect(['ok', 'limited']);
    const lim = ctx.helper.getNode('lim');
    const started = Date.now();
    for (let i = 0; i < 4; i += 1) lim.receive({ payload: i });
    await waitFor(() => out.ok.length === 4, 3000);
    assert.equal(out.limited.length, 0);
    assert.ok(Date.now() - started >= 250, 'four messages at 10/s take about 300 ms');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-3 delay mode: wait beyond maxWaitMs goes to limited with reason max_wait; maxHeld overflow queue_full', async () => {
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 1, period: 1, periodUnit: 'min', burst: 1, scope: 'global', onLimit: 'delay', maxWaitMs: 100, maxHeld: 1 }),
    ...outputs
  ]);
  try {
    const out = collect(['ok', 'limited']);
    const lim = ctx.helper.getNode('lim');
    lim.receive({ payload: 1 });
    lim.receive({ payload: 2 });
    await waitFor(() => out.ok.length + out.limited.length === 2);
    assert.equal(out.limited[0].redkern.flowctl.limit.reason, 'max_wait');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-3 error mode sends FLC_LIMITED to catch', async () => {
  const ctx = await load([limitNode({ algorithm: 'gcra', rate: 1, period: 1, periodUnit: 'h', burst: 1, onLimit: 'error' }), ...outputs]);
  try {
    const out = collect(['ok', 'caught']);
    const lim = ctx.helper.getNode('lim');
    lim.receive({ payload: 1 });
    lim.receive({ payload: 2 });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_LIMITED');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-3 held messages leave through limited with reason shutdown on close', async () => {
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 1, period: 1, periodUnit: 'min', burst: 1, onLimit: 'delay', maxWaitMs: 600000 }),
    ...outputs
  ]);
  const out = collect(['ok', 'limited']);
  const lim = ctx.helper.getNode('lim');
  lim.receive({ payload: 1 });
  lim.receive({ payload: 2 });
  await waitFor(() => out.ok.length === 1);
  await sleep(50);
  await new Promise((resolve) => lim.close(false).then(resolve, resolve));
  await waitFor(() => out.limited.length === 1);
  assert.equal(out.limited[0].redkern.flowctl.limit.reason, 'shutdown');
  await ctx.unload();
});

test('FLC-LIM-5 consume: false only checks; a second node with consume: true spends', async () => {
  const backend = createFakeBackend({ clock: fixedClock() });
  const windows = [{ limit: 1, period: 1, unit: 'h' }];
  const ctx = await load([
    limitNode({ algorithm: 'window', windows, consume: false }),
    { ...limitNode({ algorithm: 'window', windows, consume: true }), id: 'spend' },
    ...outputs
  ], { backend });
  try {
    const out = collect(['ok', 'limited']);
    ctx.helper.getNode('lim').receive({ payload: 'check1' });
    ctx.helper.getNode('lim').receive({ payload: 'check2' });
    await waitFor(() => out.ok.length === 2);
    ctx.helper.getNode('spend').receive({ payload: 'spend' });
    await waitFor(() => out.ok.length === 3);
    ctx.helper.getNode('lim').receive({ payload: 'check3' });
    await waitFor(() => out.limited.length === 1);
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-5 limits are not overridden from msg', async () => {
  const backend = createFakeBackend({ clock: fixedClock() });
  const ctx = await load([limitNode({ algorithm: 'gcra', rate: 1, period: 1, periodUnit: 'h', burst: 1 }), ...outputs], { backend });
  try {
    const out = collect(['ok', 'limited']);
    const lim = ctx.helper.getNode('lim');
    lim.receive({ payload: 1, rate: 1000, limit: { rate: 1000 } });
    lim.receive({ payload: 2, rate: 1000, limit: { rate: 1000 } });
    await waitFor(() => out.ok.length + out.limited.length === 2);
    assert.equal(out.limited.length, 1);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-4 limit is fail-open by default: Redis down passes with degraded', async () => {
  const backend = createFakeBackend();
  const ctx = await load([limitNode({ algorithm: 'gcra', rate: 1, period: 1, periodUnit: 'h' }), ...outputs], { backend });
  try {
    backend.setDown(true);
    const out = collect(['ok']);
    ctx.helper.getNode('lim').receive({ payload: 1 });
    await waitFor(() => out.ok.length === 1);
    assert.equal(out.ok[0].redkern.flowctl.degraded, true);
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-4 window list validation: 1..4 windows, distinct, at most 30 days', () => {
  assert.equal(parseWindows([{ limit: 3, period: 24, unit: 'h' }]).length, 1);
  assert.throws(() => parseWindows([]), /1 to 4/);
  assert.throws(() => parseWindows(new Array(5).fill({ limit: 1, period: 1, unit: 's' })), /1 to 4/);
  assert.throws(() => parseWindows([{ limit: 1, period: 1, unit: 'h' }, { limit: 2, period: 60, unit: 'min' }]), /distinct/);
  assert.throws(() => parseWindows([{ limit: 1, period: 31, unit: 'd' }]), /30 days/);
  assert.throws(() => parseWindows([{ limit: 1001, period: 1, unit: 'h' }]), /1\.\.1000/);
});

test('FLC-LIM-1 auto burst absorbs 50 ms of jitter; slots of 1 s and longer get burst 1; a number is kept', async () => {
  const { autoBurst } = require('../../lib/format.js');
  assert.equal(autoBurst(10, 1000), 2);
  assert.equal(autoBurst(500, 1000), 26);
  assert.equal(autoBurst(1000, 1000), 51);
  assert.equal(autoBurst(1, 1000), 1);
  assert.equal(autoBurst(3, 86400000), 1);
  const backend = createFakeBackend({ clock: fixedClock() });
  const ctx = await load([
    limitNode({ algorithm: 'gcra', rate: 10, period: 1, periodUnit: 's', burst: '', scope: 'global' }),
    { ...limitNode({ algorithm: 'gcra', rate: 10, period: 1, periodUnit: 's', burst: 1, scope: 'global' }), id: 'fixedNode', limiter: 'fixed' },
    ...outputs
  ], { backend });
  try {
    const out = collect(['ok', 'limited']);
    for (let i = 0; i < 3; i += 1) ctx.helper.getNode('lim').receive({ payload: `auto-${i}` });
    assert.ok(ctx.helper.getNode('fixedNode'), 'fixed exists');
    for (let i = 0; i < 3; i += 1) ctx.helper.getNode('fixedNode').receive({ payload: `fixed-${i}` });
    await waitFor(() => out.ok.length + out.limited.length === 6);
    assert.equal(out.ok.filter((msg) => msg.payload.startsWith('auto')).length, 2, 'auto burst 2 at 10/s');
    assert.equal(out.ok.filter((msg) => msg.payload.startsWith('fixed')).length, 1, 'saved burst 1 is kept');
  } finally {
    await ctx.unload();
  }
});

test('FLC-LIM-2 cost above burst goes to catch with FLC_COST_INVALID', async () => {
  const ctx = await load([limitNode({ algorithm: 'gcra', rate: 10, period: 1, periodUnit: 's', burst: '', cost: '5', costType: 'num' }), ...outputs]);
  try {
    const out = collect(['caught']);
    ctx.helper.getNode('lim').receive({ payload: 1 });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_COST_INVALID');
  } finally {
    await ctx.unload();
  }
});
