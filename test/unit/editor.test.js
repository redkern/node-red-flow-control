'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { createTranslator, FALLBACK } = require('../../lib/i18n.js');

const html = fs.readFileSync(path.join(__dirname, '../../nodes/flowctl.html'), 'utf8');
const script = html.match(/<script type="text\/javascript">([\s\S]*?)<\/script>/)[1];
const catalog = JSON.parse(fs.readFileSync(path.join(__dirname, '../../nodes/locales/en-US/flowctl.json'), 'utf8'));

function lookup(key) {
  return key.split('.').reduce((value, part) => (value ? value[part] : undefined), catalog);
}

/** Runs the editor script against a minimal RED with the given nodes on the canvas. */
function loadEditor(nodes) {
  const defs = {};
  const events = {};
  const tabs = [];
  const RED = {
    _: (key, vars) => {
      const text = lookup(key.split(':')[1]) || key;
      return text.replace(/__([a-zA-Z]+)__/g, (_, name) => (vars && vars[name] !== undefined ? vars[name] : ''));
    },
    nodes: {
      registerType: (type, def) => { defs[type] = def; },
      eachNode: (fn) => nodes.forEach(fn)
    },
    validators: { number: () => () => true, regex: (re) => (v) => re.test(v) },
    events: { on: (name, fn) => { (events[name] ||= []).push(fn); } },
    sidebar: { addTab: (tab) => tabs.push(tab) }
  };
  const $ = () => new Proxy(function () {}, { get: () => $ , apply: () => $() });
  vm.runInNewContext(script, { RED, $, console });
  return { defs, events, tabs };
}

function node(type, extra) {
  return { id: extra.id, type, z: 'tab1', ...extra };
}

function problemsOf(target, canvas) {
  const { defs } = loadEditor(canvas);
  const result = defs[target.type].defaults.limiter.validate.call(target, target.limiter, {});
  return result === true ? [] : String(result).split('; ');
}

test('FLC-DUP-6 FLC-UI-2 claim without commit on the tab and pendingTtl >= doneTtl are flagged', () => {
  const dedupe = node('redkern-flowctl-dedupe', { id: 'd', limiter: 'trip', mode: 'claim', pendingTtlMs: 60000, doneTtlMs: 1000 });
  const issues = problemsOf(dedupe, [dedupe]);
  assert.ok(issues.some((text) => text.includes('commit')));
  assert.ok(issues.some((text) => text.includes('pending TTL')));
  const commit = node('redkern-flowctl-commit', { id: 'c', limiter: 'trip' });
  const fixed = { ...dedupe, doneTtlMs: 86400000 };
  assert.deepEqual(problemsOf(fixed, [fixed, commit]), []);
  const simple = { ...dedupe, mode: 'simple', doneTtlMs: 86400000 };
  assert.deepEqual(problemsOf(simple, [simple]), []);
});

test('FLC-SEM-5 FLC-UI-2 acquire without release and a lease under 1 s are flagged', () => {
  const acquire = node('redkern-flowctl-acquire', { id: 'a', limiter: 'sf', leaseMs: 500 });
  const issues = problemsOf(acquire, [acquire]);
  assert.ok(issues.some((text) => text.includes('release')));
  assert.ok(issues.some((text) => text.includes('1000 ms')));
  const release = node('redkern-flowctl-release', { id: 'r', limiter: 'sf' });
  assert.deepEqual(problemsOf({ ...acquire, leaseMs: 60000 }, [acquire, release]), []);
});

test('FLC-UI-2 windows over 30 days and one name on two kinds are flagged', () => {
  const limit = node('redkern-flowctl-limit', { id: 'l', limiter: 'x', algorithm: 'window', windows: [{ limit: 1, period: 31, unit: 'd' }] });
  const meter = node('redkern-flowctl-meter', { id: 'm', limiter: 'x' });
  const issues = problemsOf(limit, [limit, meter]);
  assert.ok(issues.some((text) => text.includes('30 days')));
  assert.ok(issues.some((text) => text.includes('another kind')));
});

test('FLC-UI-1 default labels describe the rule', () => {
  const { defs } = loadEditor([]);
  const label = (type, props) => defs[type].label.call(props);
  assert.equal(label('redkern-flowctl-limit', { algorithm: 'window', scope: 'key', key: 'rider:{{payload.riderId}}', windows: [{ limit: 3, period: 24, unit: 'h' }] }), '3 / rider / 24h');
  assert.equal(label('redkern-flowctl-acquire', { limiter: 'snowflake', max: 3 }), 'snowflake · 3');
  assert.equal(label('redkern-flowctl-retry', { limiter: 'push', maxAttempts: 5 }), 'push · 5x exp');
  assert.equal(label('redkern-flowctl-meter', { limiter: 'rides-in', window: '1min' }), 'rides-in · 1 min');
  assert.equal(label('redkern-flowctl-limit', { name: 'custom' }), 'custom');
  assert.equal(defs['redkern-flowctl-limit'].labelStyle.call({}), 'node_label_italic');
  for (const [type, def] of Object.entries(defs)) {
    if (type === 'redkern-flowctl-config') continue;
    assert.ok(def.paletteLabel.length <= 14, type);
    assert.equal(def.color, '#B9DC8E');
    assert.equal(def.category, 'redkern flow-control');
  }
  const uk = JSON.parse(fs.readFileSync(path.join(__dirname, '../../nodes/locales/uk/flowctl.json'), 'utf8'));
  assert.deepEqual(Object.keys(uk.flowctl).sort(), Object.keys(catalog.flowctl).sort(), 'uk catalog has every section');
});

test('FLC-UI-3 sidebar "flow control" with fa-filter appears once flow-control nodes exist', () => {
  const { events, tabs } = loadEditor([]);
  assert.equal(tabs.length, 0);
  events['nodes:add'].forEach((fn) => fn({ type: 'redkern-flowctl-limit' }));
  events['nodes:add'].forEach((fn) => fn({ type: 'redkern-flowctl-meter' }));
  assert.equal(tabs.length, 1);
  assert.equal(tabs[0].iconClass, 'fa fa-filter');
  assert.equal(tabs[0].id, 'redkern-flowctl');
});

test('FLC-UI-4 status texts fit 20 characters with typical numbers', () => {
  const t = createTranslator({ _: (key) => key });
  const samples = [
    t('dedupe', { rate: '139', dup: '0.4%' }), t('capped', { ok: '98%', capped: '1.1k' }), t('leases', { used: 2, max: 3, waiting: 1 }),
    t('retryQueue', { delayed: '46', ready: '8' }), t('redisDownClosed'), t('redisDownOpen'), t('meterAll', { count: '5.4k', window: '1min' })
  ];
  for (const text of samples) assert.ok(text.length <= 20, `${text} (${text.length})`);
  assert.equal(Object.keys(FALLBACK).sort().join(), Object.keys(catalog.flowctl.status).sort().join(), 'catalog and fallback agree');
});
