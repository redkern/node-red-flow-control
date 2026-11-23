'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, sleep, createFakeBackend } = require('./helpers.js');
const { topGroups } = require('../../lib/nodes/meter.js');

function meter(id, extra) {
  return { id, type: 'redkern-flowctl-meter', config: 'cfg1', limiter: 'rides', window: '1s', wires: [['report'], ['pass']], ...extra };
}
const outputs = [{ id: 'report', type: 'helper' }, { id: 'pass', type: 'helper' }];

test('FLC-MTR-1 FLC-MTR-2 three pods at 100 msg/s: one report per window with about 300/s', async () => {
  const ctx = await load([meter('m1'), meter('m2'), meter('m3'), ...outputs]);
  try {
    const out = collect(['report', 'pass']);
    const nodes = ['m1', 'm2', 'm3'].map((id) => ctx.helper.getNode(id));
    const startedAt = Date.now();
    const timer = setInterval(() => { for (const node of nodes) for (let i = 0; i < 10; i += 1) node.receive({ payload: i }); }, 100);
    await sleep(4200);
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
    assert.ok(out.pass.length >= 1000, 'every msg passes through');
    assert.equal(out.pass[0].payload, 0);
    assert.equal(out.pass[0].redkern, undefined, 'msg passes unchanged');
  } finally {
    await ctx.unload();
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
