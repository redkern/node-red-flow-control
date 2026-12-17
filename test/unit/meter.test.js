'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, sleep, createFakeBackend, helper } = require('./helpers.js');
const { createVirtualClock } = require('../../testing.js');
const { topGroups } = require('../../lib/nodes/meter.js');

function meter(id, extra) {
  return { id, type: 'redkern-flowctl-meter', config: 'cfg1', limiter: 'rides', window: '1s', wires: [['report'], ['pass']], ...extra };
}
const outputs = [{ id: 'report', type: 'helper' }, { id: 'pass', type: 'helper' }];

test('FLC-MTR-1 FLC-MTR-2 three pods at 100 msg/s: one report per window with about 300/s', async () => {
  helper.settings({ adminAuth: { type: 'credentials', users: [] } });
  const ctx = await load([meter('m1'), meter('m2'), meter('m3'), ...outputs]);
  try {
    const out = collect(['report', 'pass']);
    const nodes = ['m1', 'm2', 'm3'].map((id) => ctx.helper.getNode(id));
    const startedAt = Date.now();
    const timer = setInterval(() => { for (const node of nodes) for (let i = 0; i < 10; i += 1) node.receive({ payload: i }); }, 100);
    await sleep(1200);
    const callsAtStart = ctx.backend.calls.total;
    await sleep(2100);
    assert.ok(ctx.backend.calls.total - callsAtStart <= 9, 'one Redis backend request per pod per second, with scheduling tolerance');
    await sleep(900);
    clearInterval(timer);
    const stoppedAt = Date.now();
    await waitFor(() => out.report.some((msg) => Date.parse(msg.payload.to) >= stoppedAt), 8000);
    const windows = out.report.map((msg) => msg.payload.from);
    assert.equal(new Set(windows).size, windows.length, 'one report per window');
    const full = out.report
      .filter((msg) => Date.parse(msg.payload.from) >= startedAt && Date.parse(msg.payload.to) <= stoppedAt)
      .map((msg) => msg.payload.count);
    assert.ok(full.length >= 2, `full windows ${full.length}`);
    for (const count of full) assert.ok(count >= 240 && count <= 360, `count ${count}`);
    assert.equal(out.report[0].payload.window, '1s');
    const list = await ctx.helper.request().get('/redkern/flowctl/limiters').expect(200);
    assert.ok(list.body.limiters.some((item) => item.last && item.last.window === '1s'));
    assert.ok(out.pass.length >= 1000, 'every msg passes through');
    assert.equal(out.pass[0].payload, 0);
    assert.equal(out.pass[0].redkern, undefined, 'msg passes unchanged');
  } finally {
    await ctx.unload();
    helper.settings({});
  }
});

test('FLC-MTR-2 msg-speed output preserves original topics and cluster controls', async () => {
  helper.settings({ adminAuth: { type: 'credentials', users: [] } });
  const ctx = await load([
    meter('m1', { frequency: 'sec', interval: 1, reportFormat: 'msg-speed', topicDependent: true }),
    ...outputs
  ]);
  let north;
  let active;
  let resumed;
  let southAfterReset;
  try {
    const out = collect(['report', 'pass']);
    const node = ctx.helper.getNode('m1');
    north = setInterval(() => node.receive({ payload: 'event', topic: 'north' }), 20);
    await waitFor(() => out.report.some((msg) => msg.topic === 'north'), 6000);
    clearInterval(north);
    const firstNorth = out.report.find((msg) => msg.topic === 'north');
    assert.equal(typeof firstNorth.payload, 'number');
    assert.equal(firstNorth.frequency, 'sec');
    assert.equal(firstNorth.interval, 1);
    assert.equal(firstNorth.intervalAndFrequency, '1 sec');
    const list = await ctx.helper.request().get('/redkern/flowctl/limiters').expect(200);
    assert.equal(list.body.limiters[0].last.window, '1s');
    node.receive({ payload: 'event without topic' });
    await waitFor(() => out.report.some((msg) => msg.topic === 'all_topics'), 4000);

    node.receive({ speed_pause: true, topic: 'north' });
    await waitFor(() => out.pass.some((msg) => msg.speed_pause === true));
    const northBeforePause = out.report.filter((msg) => msg.topic === 'north').length;
    active = setInterval(() => {
      node.receive({ payload: 'event', topic: 'north' });
      node.receive({ payload: 'event', topic: 'south' });
    }, 20);
    await sleep(2400);
    clearInterval(active);
    assert.equal(out.report.filter((msg) => msg.topic === 'north').length, northBeforePause, 'paused topic is suppressed');
    assert.ok(out.report.some((msg) => msg.topic === 'south'), 'other topics keep reporting');

    node.receive({ speed_resume: true, topic: 'north' });
    resumed = setInterval(() => node.receive({ payload: 'event', topic: 'north' }), 20);
    await waitFor(() => out.report.filter((msg) => msg.topic === 'north').length > northBeforePause, 6000);
    clearInterval(resumed);
    const pausePass = out.pass.find((msg) => msg.speed_pause === true);
    assert.equal(pausePass.topic, 'north', 'control message passes through unchanged');
    assert.equal(pausePass.redkern, undefined);

    const northBeforeReset = out.report.filter((msg) => msg.topic === 'north').length;
    node.receive({ speed_reset: true, topic: 'north' });
    await waitFor(() => out.pass.some((msg) => msg.speed_reset === true));
    southAfterReset = setInterval(() => node.receive({ payload: 'event', topic: 'south' }), 20);
    await sleep(3200);
    assert.equal(out.report.filter((msg) => msg.topic === 'north').length, northBeforeReset, 'topic reset removes only that topic history');
    assert.ok(out.report.filter((msg) => msg.topic === 'south').length > 0, 'unreset topic continues reporting');
  } finally {
    clearInterval(north);
    clearInterval(active);
    clearInterval(resumed);
    clearInterval(southAfterReset);
    await ctx.unload();
    helper.settings({});
  }
});

test('FLC-MTR-2 startup estimation extrapolates counts and ignore suppresses immature windows', async () => {
  const estimationClock = createVirtualClock(Date.now());
  const estimationBackend = createFakeBackend({ clock: estimationClock });
  const estimationCtx = await load([
    meter('m1', { frequency: 'sec', interval: 10, reportFormat: 'msg-speed', estimation: true }),
    ...outputs
  ], { backend: estimationBackend });
  try {
    const out = collect(['report']);
    const node = estimationCtx.helper.getNode('m1');
    for (let i = 0; i < 5; i += 1) node.receive({ payload: i });
    await sleep(1100);
    estimationClock.advance(5000);
    await waitFor(() => out.report.length > 0, 2500);
    assert.ok(out.report[0].payload > 5, `estimated count ${out.report[0].payload}`);
  } finally {
    await estimationCtx.unload();
  }

  const ignoreClock = createVirtualClock(Date.now());
  const ignoreBackend = createFakeBackend({ clock: ignoreClock });
  const ignoreCtx = await load([
    meter('m1', { frequency: 'sec', interval: 10, reportFormat: 'msg-speed', ignore: true }),
    ...outputs
  ], { backend: ignoreBackend });
  try {
    const out = collect(['report']);
    const node = ignoreCtx.helper.getNode('m1');
    await sleep(1100);
    ignoreClock.advance(5000);
    await sleep(1100);
    assert.equal(out.report.length, 0, 'startup report stays suppressed');
    for (let i = 0; i < 5; i += 1) node.receive({ payload: i });
    ignoreClock.advance(7000);
    await waitFor(() => out.report.length > 0, 2500);
    assert.equal(typeof out.report[0].payload, 'number');
  } finally {
    await ignoreCtx.unload();
  }
});

test('FLC-MTR-3 grouping: top 20 groups and the rest in other', async () => {
  const entries = Array.from({ length: 25 }, (_, index) => [`g${index}`, 100 - index]);
  const top = topGroups(entries);
  assert.equal(Object.keys(top).length, 21);
  assert.equal(top.g0, 100);
  assert.equal(top.other, 80 + 79 + 78 + 77 + 76);
  const ctx = await load([meter('m1', { groupBy: 'payload.city', groupByType: 'msg' }), ...outputs]);
  try {
    const out = collect(['report']);
    const node = ctx.helper.getNode('m1');
    const timer = setInterval(() => { node.receive({ payload: { city: 'kyiv' } }); node.receive({ payload: { city: 'lviv' } }); }, 50);
    await waitFor(() => out.report.some((msg) => msg.payload.groups && msg.payload.groups.kyiv), 6000);
    clearInterval(timer);
  } finally {
    await ctx.unload();
  }
});

test('FLC-MTR-4 Redis down: the pod counts itself and marks the report degraded', async () => {
  const backend = createFakeBackend();
  const ctx = await load([meter('m1'), ...outputs], { backend });
  try {
    backend.setDown(true);
    const out = collect(['report']);
    const node = ctx.helper.getNode('m1');
    const timer = setInterval(() => node.receive({ payload: 1 }), 20);
    await waitFor(() => out.report.length >= 1, 5000);
    clearInterval(timer);
    assert.equal(out.report[0].payload.degraded, true);
  } finally {
    await ctx.unload();
  }
});
