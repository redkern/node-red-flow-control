'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, collect, waitFor, helper } = require('./helpers.js');

test('FLC-CTL-1 admin routes: limiters, key inspect, reset-key and release-lease with audit; JSON required for writes', async () => {
  helper.settings({ adminAuth: { type: 'credentials', users: [] } });
  const ctx = await load([
    { id: 'lim', type: 'redkern-flowctl-dedupe', config: 'cfg1', limiter: 'cap', mode: 'simple', key: 'payload', keyType: 'msg', wires: [['ok'], ['no']] },
    { id: 'acq', type: 'redkern-flowctl-acquire', config: 'cfg1', limiter: 'sf', max: 2, wires: [['got'], []] },
    { id: 'ok', type: 'helper' }, { id: 'no', type: 'helper' }, { id: 'got', type: 'helper' }
  ]);
  try {
    const out = collect(['ok', 'no', 'got']);
    const lim = ctx.helper.getNode('lim');
    lim.receive({ payload: 'r1' });
    lim.receive({ payload: 'r1' });
    ctx.helper.getNode('acq').receive({ payload: 1 });
    await waitFor(() => out.ok.length === 1 && out.no.length === 1 && out.got.length === 1);

    const list = await helper.request().get('/redkern/flowctl/limiters').expect(200);
    assert.deepEqual(list.body.limiters.map((item) => item.kind).sort(), ['dedupe', 'semaphore']);
    const inspected = await helper.request().get('/redkern/flowctl/key').query({ name: 'cap', key: 'r1' }).expect(200);
    assert.equal(inspected.body.results[0].state, 'done');

    const holders = await helper.request().get('/redkern/flowctl/limiters').expect(200);
    const sem = holders.body.limiters.find((item) => item.kind === 'semaphore');
    assert.equal(sem.inUse, 1);

    await helper.request().post('/redkern/flowctl/reset-key').type('form').send({ name: 'cap', key: 'r1' }).expect(415);
    const warnings = [];
    const original = ctx.RED.log.warn;
    ctx.RED.log.warn = (line) => { warnings.push(String(line)); return original.call(ctx.RED.log, line); };
    const reset = await helper.request().post('/redkern/flowctl/reset-key').set('Content-Type', 'application/json').send({ name: 'cap', key: 'r1' }).expect(200);
    assert.equal(reset.body.removed, 1);
    lim.receive({ payload: 'r1' });
    await waitFor(() => out.ok.length === 2);

    const holder = out.got[0].redkern.flowctl.lease.token;
    const released = await helper.request().post('/redkern/flowctl/release-lease').set('Content-Type', 'application/json').send({ name: 'sf', holder }).expect(200);
    assert.equal(released.body.released, true);
    ctx.RED.log.warn = original;
    assert.ok(warnings.some((line) => line.includes('audit') && line.includes('reset-key')));
    assert.ok(warnings.some((line) => line.includes('audit') && line.includes('release-lease')));

    await helper.request().get('/redkern/flowctl/key').query({ name: 'nope' }).expect(404);
  } finally {
    await ctx.unload();
    helper.settings({});
  }
});
