'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, sleep, createFakeBackend } = require('./helpers.js');

function flow(extra = {}, commitExtra = {}) {
  return [
    { id: 'dd', type: 'redkern-flowctl-dedupe', config: 'cfg1', limiter: 'trip', key: 'payload.tripId', keyType: 'msg', wires: [['newOut'], ['dupOut']], ...extra },
    { id: 'cm', type: 'redkern-flowctl-commit', config: 'cfg1', action: 'done', wires: [], ...commitExtra },
    { id: 'cr', type: 'redkern-flowctl-commit', config: 'cfg1', action: 'release', wires: [] },
    { id: 'newOut', type: 'helper' },
    { id: 'dupOut', type: 'helper' },
    { id: 'ctch', type: 'catch', scope: null, uncaught: false, wires: [['caught']] },
    { id: 'caught', type: 'helper' }
  ];
}

test('FLC-DUP-1 FLC-DUP-2 claim: first new, second in-flight, after commit done', async () => {
  const ctx = await load(flow());
  try {
    const out = collect(['newOut', 'dupOut']);
    const dd = ctx.helper.getNode('dd');
    dd.receive({ payload: { tripId: 't1' } });
    await waitFor(() => out.newOut.length === 1);
    const claimed = out.newOut[0];
    assert.equal(claimed.redkern.flowctl.dedupe.state, 'new');
    assert.equal(claimed.redkern.flowctl.dedupe.key, 't1');
    assert.equal(claimed.payload.tripId, 't1', 'payload untouched');
    dd.receive({ payload: { tripId: 't1' } });
    await waitFor(() => out.dupOut.length === 1);
    assert.equal(out.dupOut[0].redkern.flowctl.dedupe.reason, 'in-flight');
    ctx.helper.getNode('cm').receive(claimed);
    await sleep(30);
    dd.receive({ payload: { tripId: 't1' } });
    await waitFor(() => out.dupOut.length === 2);
    assert.equal(out.dupOut[1].redkern.flowctl.dedupe.reason, 'done');
  } finally {
    await ctx.unload();
  }
});

test('FLC-DUP-3 release lets a redelivery run again', async () => {
  const ctx = await load(flow());
  try {
    const out = collect(['newOut', 'dupOut']);
    const dd = ctx.helper.getNode('dd');
    dd.receive({ payload: { tripId: 't2' } });
    await waitFor(() => out.newOut.length === 1);
    ctx.helper.getNode('cr').receive(out.newOut[0]);
    await sleep(30);
    dd.receive({ payload: { tripId: 't2' } });
    await waitFor(() => out.newOut.length === 2);
    assert.equal(out.dupOut.length, 0);
  } finally {
    await ctx.unload();
  }
});

test('FLC-DUP-1 simple mode: SET NX, first new, rest duplicate', async () => {
  const ctx = await load(flow({ mode: 'simple' }));
  try {
    const out = collect(['newOut', 'dupOut']);
    const dd = ctx.helper.getNode('dd');
    for (let i = 0; i < 3; i += 1) dd.receive({ payload: { tripId: 's1' } });
    await waitFor(() => out.newOut.length + out.dupOut.length === 3);
    assert.equal(out.newOut.length, 1);
    assert.equal(out.dupOut.length, 2);
  } finally {
    await ctx.unload();
  }
});

test('acceptance timing is opt-in and records the Redis request duration', async () => {
  const previous = process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING;
  try {
    delete process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING;
    const ctx = await load(flow({ mode: 'simple' }));
    try {
      const out = collect(['newOut']);
      ctx.helper.getNode('dd').receive({ payload: { tripId: 'timing-off' } });
      await waitFor(() => out.newOut.length === 1);
      assert.equal(out.newOut[0].redkern.flowctl.redisRequestMs, undefined);
    } finally {
      await ctx.unload();
    }

    process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING = '1';
    const timedCtx = await load(flow({ mode: 'simple' }));
    try {
      const out = collect(['newOut']);
      timedCtx.helper.getNode('dd').receive({ payload: { tripId: 'timing-on' } });
      await waitFor(() => out.newOut.length === 1);
      assert.ok(Number.isFinite(out.newOut[0].redkern.flowctl.redisRequestMs));
      assert.ok(out.newOut[0].redkern.flowctl.redisRequestMs >= 0);
    } finally {
      await timedCtx.unload();
    }
  } finally {
    if (previous === undefined) delete process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING;
    else process.env.REDKERN_FLOWCTL_ACCEPTANCE_TIMING = previous;
  }
});

test('FLC-DUP-4 simple release cannot delete a newer owner after expiry', async () => {
  const clock = { t: 1_800_000_000_000, now() { return this.t; } };
  const ctx = await load(flow({ mode: 'simple', doneTtlMs: 1000 }), { backend: createFakeBackend({ clock }) });
  try {
    const out = collect(['newOut', 'dupOut']);
    const dd = ctx.helper.getNode('dd');
    const release = ctx.helper.getNode('cr');
    const warnings = [];
    release.on('call:warn', (call) => warnings.push(String(call.args[0])));
    dd.receive({ payload: { tripId: 's1' } });
    await waitFor(() => out.newOut.length === 1);
    clock.t += 1500;
    dd.receive({ payload: { tripId: 's1' } });
    await waitFor(() => out.newOut.length === 2);
    release.receive(out.newOut[0]);
    await waitFor(() => warnings.some((line) => line.includes('conflict')));
    dd.receive({ payload: { tripId: 's1' } });
    await waitFor(() => out.dupOut.length === 1);
    release.receive(out.newOut[1]);
    await sleep(30);
    dd.receive({ payload: { tripId: 's1' } });
    await waitFor(() => out.newOut.length === 3);
  } finally {
    await ctx.unload();
  }
});

test('FLC-DUP-4 FLC-DUP-5 commit after pendingTtl expired is a conflict; next delivery is processed again', async () => {
  const clock = { t: 1_800_000_000_000, now() { return this.t; } };
  const backend = createFakeBackend({ clock });
  const ctx = await load(flow({ pendingTtlMs: 1000 }), { backend });
  try {
    const out = collect(['newOut', 'dupOut']);
    const dd = ctx.helper.getNode('dd');
    dd.receive({ payload: { tripId: 'c1' } });
    await waitFor(() => out.newOut.length === 1);
    clock.t += 1500;
    dd.receive({ payload: { tripId: 'c1' } });
    await waitFor(() => out.newOut.length === 2);
    const warnings = [];
    const cm = ctx.helper.getNode('cm');
    cm.on('call:warn', (call) => warnings.push(String(call.args[0])));
    cm.receive(out.newOut[0]);
    await waitFor(() => warnings.some((line) => line.includes('conflict')));
  } finally {
    await ctx.unload();
  }
});

test('FLC-DUP-2 two pods, same event within 1 s: exactly one new', async () => {
  const backend = createFakeBackend();
  const ctx = await load([
    ...flow(),
    { id: 'dd2', type: 'redkern-flowctl-dedupe', config: 'cfg1', limiter: 'trip', key: 'payload.tripId', keyType: 'msg', wires: [['newOut'], ['dupOut']] }
  ], { backend });
  try {
    const out = collect(['newOut', 'dupOut']);
    ctx.helper.getNode('dd').receive({ payload: { tripId: 'p1' } });
    ctx.helper.getNode('dd2').receive({ payload: { tripId: 'p1' } });
    await waitFor(() => out.newOut.length + out.dupOut.length === 2);
    assert.equal(out.newOut.length, 1);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-3 empty key goes to catch with FLC_KEY_EMPTY', async () => {
  const ctx = await load(flow());
  try {
    const out = collect(['caught']);
    ctx.helper.getNode('dd').receive({ payload: {} });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_KEY_EMPTY');
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-4 dedupe fail-closed by default: Redis down goes to catch with FLC_REDIS_DOWN', async () => {
  const backend = createFakeBackend();
  const ctx = await load(flow(), { backend });
  try {
    backend.setDown(true);
    const out = collect(['caught', 'newOut']);
    ctx.helper.getNode('dd').receive({ payload: { tripId: 'x' } });
    await waitFor(() => out.caught.length === 1);
    assert.equal(out.caught[0].error.code, 'FLC_REDIS_DOWN');
    assert.equal(out.newOut.length, 0);
    backend.setDown(false);
    ctx.helper.getNode('dd').receive({ payload: { tripId: 'x' } });
    await waitFor(() => out.newOut.length === 1);
  } finally {
    await ctx.unload();
  }
});

test('FLC-CFG-4 dedupe fail-open passes with degraded: true', async () => {
  const backend = createFakeBackend();
  const ctx = await load(flow({ onRedisDown: 'fail-open' }), { backend });
  try {
    backend.setDown(true);
    const out = collect(['newOut']);
    ctx.helper.getNode('dd').receive({ payload: { tripId: 'y' } });
    await waitFor(() => out.newOut.length === 1);
    assert.equal(out.newOut[0].redkern.flowctl.degraded, true);
  } finally {
    await ctx.unload();
  }
});
