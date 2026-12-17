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
function loadEditor(nodes, initialInputs = {}, sidebarData = null) {
  const defs = {};
  const events = {};
  const tabs = [];
  const inputs = { ...initialInputs };
  const RED = {
    _: (key, vars) => {
      const text = lookup(key.split(':')[1]) || key;
      return text.replace(/__([a-zA-Z]+)__/g, (_, name) => (vars && vars[name] !== undefined ? vars[name] : ''));
    },
    nodes: {
      registerType: (type, def) => { defs[type] = def; },
      eachNode: (fn) => nodes.forEach(fn),
      node: (id) => nodes.find((n) => n.id === id) || null
    },
    validators: { number: () => () => true, regex: (re) => (v) => re.test(v) },
    events: { on: (name, fn) => { (events[name] ||= []).push(fn); } },
    sidebar: { addTab: (tab) => tabs.push(tab) },
    actions: { add: (name, fn) => { actions[name] = fn; } },
    view: {
      selection: () => ({ nodes: selected }), reveal: (id) => revealed.push(id), select: (id) => { selected = nodes.filter((n) => n.id === id); },
      redraw: () => {}, annotations: { register: (id, opts) => { annotations[id] = opts; } }
    },
    contextMenu: { show: (opts) => menus.push(opts) },
    notify: (text) => notes.push(text)
  };
  const annotations = {};
  const menus = [];
  const actions = {};
  const revealed = [];
  const notes = [];
  const texts = [];
  let selected = [];
  const $ = (selector) => {
    let proxy;
    proxy = new Proxy(function () {}, {
      get: (_, property) => property === 'text'
        ? (value) => { texts.push(value); return proxy; }
        : property === 'val'
        ? function (value) {
          if (arguments.length) {
            inputs[selector] = value;
            return proxy;
          }
          return inputs[selector];
        }
        : () => proxy,
      apply: () => proxy
    });
    return proxy;
  };
  $.getJSON = () => ({ then: (success) => success(sidebarData) });
  const document = {
    createElementNS: () => ({
      listeners: {}, children: [], setAttribute() {}, appendChild(child) { this.children.push(child); },
      addEventListener(name, fn) { this.listeners[name] = fn; }
    })
  };
  vm.runInNewContext(script, { RED, $, console, setTimeout, setInterval: () => 1, document });
  return { defs, events, tabs, actions, revealed, notes, texts, annotations, menus, inputs, select: (id) => { selected = nodes.filter((n) => n.id === id); } };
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
  assert.equal(label('redkern-flowctl-meter', { limiter: 'rides-in', window: '10s' }), 'rides-in · 10 sec');
  assert.equal(label('redkern-flowctl-limit', { name: 'custom' }), 'custom');
  assert.equal(defs['redkern-flowctl-limit'].labelStyle.call({}), 'node_label_italic');
  for (const [type, def] of Object.entries(defs)) {
    if (type === 'redkern-flowctl-config') continue;
    assert.ok(def.paletteLabel.length <= 14, type);
    assert.equal(def.color, '#B9DC8E');
    assert.equal(def.category, 'redkern flow-control');
  }
  assert.equal(fs.existsSync(path.join(__dirname, '../../nodes/locales/uk/flowctl.json')), false, 'Ukrainian editor catalog is not shipped');
});

test('FLC-UI meter migrates saved legacy windows to the new interval fields', () => {
  const legacy = node('redkern-flowctl-meter', { id: 'm', window: '10s' });
  const editor = loadEditor([legacy], {
    '#node-input-frequency': 'min',
    '#node-input-interval': 1,
    '#node-input-window': '10s'
  });
  const def = editor.defs['redkern-flowctl-meter'];
  def.oneditprepare.call(legacy);
  assert.equal(editor.inputs['#node-input-frequency'], 'sec');
  assert.equal(editor.inputs['#node-input-interval'], 10);
  def.oneditsave.call(legacy);
  assert.equal(editor.inputs['#node-input-window'], '', 'new config no longer relies on legacy window');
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

test('FLC-UI-3 sidebar displays the meter count and window', () => {
  const meter = node('redkern-flowctl-meter', { id: 'm', limiter: 'rides' });
  const editor = loadEditor([meter], {}, {
    instance: 'pod',
    limiters: [{ kind: 'meter', id: 'm', name: 'rides', rule: 'moving 1 min', last: { count: 0, window: '1min' }, local: { msgs: 3, reports: 136 } }]
  });
  editor.events['nodes:add'].forEach((fn) => fn(meter));
  editor.tabs[0].onchange();
  assert.ok(editor.texts.includes('0 / 1min · msgs 3 · reports 136'));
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

test('FLC-UI-5 reveal-linked jumps like a link call: dedupe to commit and back, across tabs, cycling', () => {
  const dedupe = node('redkern-flowctl-dedupe', { id: 'd', limiter: 'trip' });
  const commitDone = node('redkern-flowctl-commit', { id: 'c1', limiter: 'trip' });
  const commitFromMsg = node('redkern-flowctl-commit', { id: 'c2', limiter: '' });
  const otherTab = node('redkern-flowctl-commit', { id: 'c3', limiter: 'trip', z: 'tab2' });
  const foreign = node('redkern-flowctl-commit', { id: 'c4', limiter: 'other' });
  const shared = node('redkern-flowctl-dedupe', { id: 'd2', limiter: 'trip', z: 'tab2' });
  const editor = loadEditor([dedupe, commitDone, commitFromMsg, otherTab, foreign, shared]);
  const reveal = editor.actions['redkern-flowctl:reveal-linked'];
  assert.equal(typeof reveal, 'function');
  editor.select('d');
  for (let i = 0; i < 5; i += 1) reveal();
  assert.deepEqual(editor.revealed, ['c1', 'c2', 'c3', 'd2', 'd'], 'same tab pair first, then commit from msg, other tab, shared state, back to start');
  editor.select('c1');
  reveal();
  assert.equal(editor.revealed.at(-1), 'd', 'from a commit to its dedupe');
  assert.ok(!editor.revealed.includes('c4'), 'a commit of another limiter is not linked');
  const acquire = node('redkern-flowctl-acquire', { id: 'a', limiter: '' });
  const release = node('redkern-flowctl-release', { id: 'r', limiter: '' });
  const lonely = node('redkern-flowctl-limit', { id: 'l', limiter: '' });
  const sem = loadEditor([acquire, release, lonely]);
  sem.select('r');
  sem.actions['redkern-flowctl:reveal-linked']();
  assert.deepEqual(sem.revealed, ['a'], 'release without limiter pairs with the acquire on its tab (limiter = node ID)');
  sem.select('l');
  sem.actions['redkern-flowctl:reveal-linked']();
  assert.deepEqual(sem.revealed, ['a']);
  assert.equal(sem.notes.length, 1, 'nothing linked: a notice, no jump');
});

test('FLC-UI-5 link badge on the node: shown only when linked, click jumps or offers a menu', () => {
  const dedupe = node('redkern-flowctl-dedupe', { id: 'd', limiter: 'trip', name: '<b>trip</b>' });
  const commit = node('redkern-flowctl-commit', { id: 'c', limiter: 'trip' });
  const lonely = node('redkern-flowctl-limit', { id: 'l', limiter: '' });
  const config = { id: 'cfg', type: 'redkern-flowctl-config' };
  const one = loadEditor([dedupe, commit, lonely, config]);
  const badge = one.annotations['redkern-flowctl-linked'];
  assert.equal(badge.type, 'badge');
  assert.equal(badge.filter(config), false, 'no badge on the config node');
  assert.equal(badge.filter(dedupe), true);
  assert.equal(badge.show(dedupe), true);
  assert.equal(badge.show(lonely), false, 'nothing linked, no badge');
  assert.equal(badge.tooltip, undefined, 'redrawable badges do not use Node-RED delayed tooltips');
  const click = { clientX: 10, clientY: 20, preventDefault() {}, stopPropagation() { this.stopped = true; } };
  const el = badge.element(dedupe);
  assert.match(el.children[0].textContent, /1/, 'localized hint is attached as an SVG title');
  el.listeners.mousedown(click);
  assert.ok(click.stopped, 'the canvas does not drag or select the node');
  el.listeners.mouseup(click);
  assert.deepEqual(one.revealed, ['c'], 'one linked node: straight jump');

  const second = node('redkern-flowctl-commit', { id: 'c2', limiter: 'trip', z: 'tab2' });
  const many = loadEditor([dedupe, commit, second]);
  many.annotations['redkern-flowctl-linked'].element(dedupe).listeners.mouseup(click);
  assert.equal(many.revealed.length, 0);
  assert.equal(many.menus.length, 1);
  assert.equal(many.menus[0].options.length, 3, 'several linked nodes: a menu, same tab first, a separator before the other tab');
  assert.equal(many.menus[0].options[1], null);
  assert.match(many.menus[0].options[2].label, /^tab2 .*\|.* redkern-flowctl-commit$/, 'flow | node');
  many.menus[0].options[2].onselect();
  assert.deepEqual(many.revealed, ['c2']);
  const back = many.annotations['redkern-flowctl-linked'].element(commit);
  back.listeners.mouseup(click);
  assert.ok(many.menus[1].options.some((o) => o && o.label.endsWith('&lt;b&gt;trip&lt;/b&gt;')), 'labels are escaped');
});

test('FLC-UI-5 core link call gets the badge: jumps to its static link in target', () => {
  const linkIn = { id: 'in1', type: 'link in', z: 'tab2', name: 'bonus handler' };
  const call = { id: 'lc', type: 'link call', z: 'tab1', linkType: 'static', links: ['in1'] };
  const dynamic = { id: 'ld', type: 'link call', z: 'tab1', linkType: 'dynamic', links: [] };
  const broken = { id: 'lb', type: 'link call', z: 'tab1', linkType: 'static', links: ['gone'] };
  const editor = loadEditor([linkIn, call, dynamic, broken]);
  const badge = editor.annotations['redkern-flowctl-linked'];
  assert.equal(badge.filter(call), true);
  assert.equal(badge.show(call), true);
  assert.equal(badge.show(dynamic), false, 'dynamic target comes from msg: no badge');
  assert.equal(badge.show(broken), false, 'missing target: no badge');
  const badgeElement = badge.element(call);
  assert.match(badgeElement.children[0].textContent, /bonus handler/);
  const click = { clientX: 0, clientY: 0, preventDefault() {}, stopPropagation() {} };
  badgeElement.listeners.mouseup(click);
  assert.deepEqual(editor.revealed, ['in1']);
  assert.equal(editor.menus.length, 0);
  editor.select('lc');
  editor.actions['redkern-flowctl:reveal-linked']();
  assert.deepEqual(editor.revealed, ['in1', 'in1'], 'the editor action works on a link call too');
  editor.select('in1');
  editor.actions['redkern-flowctl:reveal-linked']();
  assert.deepEqual(editor.revealed, ['in1', 'in1', 'lc'], 'again on the link in: back to the link call');
});

test('FLC-UI-5 core link in gets the badge: count of callers, menu grouped by tab', () => {
  const target = { id: 'in1', type: 'link in', z: 'tab1', name: 'bonus handler', links: ['out1'] };
  const out1 = { id: 'out1', type: 'link out', z: 'tab1', name: 'from rider', mode: 'link', links: ['in1'] };
  const outOnlyInTarget = { id: 'out2', type: 'link out', z: 'tab3', name: 'legacy', mode: 'link', links: [] };
  target.links.push('out2');
  const returnOut = { id: 'ret', type: 'link out', z: 'tab1', mode: 'return', links: ['in1'] };
  const callB = { id: 'cb', type: 'link call', z: 'tab2', name: 'b call', linkType: 'static', links: ['in1'] };
  const callA = { id: 'ca', type: 'link call', z: 'tab2', name: 'a call', linkType: 'static', links: ['in1'] };
  const callHere = { id: 'ch', type: 'link call', z: 'tab1', name: 'here', linkType: 'static', links: ['in1'] };
  const dynamic = { id: 'cd', type: 'link call', z: 'tab1', linkType: 'dynamic', links: [] };
  const unused = { id: 'in2', type: 'link in', z: 'tab1', links: [] };
  const editor = loadEditor([target, out1, outOnlyInTarget, returnOut, callB, callA, callHere, dynamic, unused]);
  const badge = editor.annotations['redkern-flowctl-linked'];
  assert.equal(badge.filter(target), true);
  assert.equal(badge.show(target), true);
  assert.equal(badge.show(unused), false, 'nobody calls it: no badge');
  const el = badge.element(target);
  assert.match(el.children[0].textContent, /5/);
  assert.equal(el.children.length, 4, 'title, icon and count');
  assert.equal(el.children[3].textContent, '5');
  assert.equal(badge.refresh(target), false, 'count unchanged: no rebuild');
  const click = { clientX: 0, clientY: 0, preventDefault() {}, stopPropagation() {} };
  el.listeners.mouseup(click);
  const options = editor.menus[0].options;
  const labels = [...options].map((o) => (o === null ? '|' : o.label.replace(/<[^>]+>/g, '')));
  assert.deepEqual(labels, ['tab1 | from rider', 'tab1 | here', '|', 'tab2 | a call', 'tab2 | b call', '|', 'tab3 | legacy'], 'flow | node, this tab first, separators between tabs, sorted');
  assert.equal(options[3].icon, 'fa fa-share', 'link call icon');
  assert.equal(options[6].icon, 'fa fa-sign-out', 'link out icon');
  options[3].onselect();
  assert.deepEqual(editor.revealed, ['ca']);

  const single = { id: 'in3', type: 'link in', z: 'tab1', links: [] };
  const onlyCall = { id: 'oc', type: 'link call', z: 'tab2', linkType: 'static', links: ['in3'] };
  const one = loadEditor([single, onlyCall]);
  const oneBadge = one.annotations['redkern-flowctl-linked'];
  const oneEl = oneBadge.element(single);
  assert.equal(oneEl.children.length, 3, 'one caller: title and icon, no count');
  oneEl.listeners.mouseup(click);
  assert.deepEqual(one.revealed, ['oc'], 'one caller: straight jump');
});

test('FLC-UI-5 texts fall back to English when the editor has an older catalog', () => {
  const linkIn = { id: 'in1', type: 'link in', z: 'tab1', links: [] };
  const a = { id: 'a', type: 'link call', z: 'tab1', linkType: 'static', links: ['in1'] };
  const b = { id: 'b', type: 'link call', z: 'tab1', linkType: 'static', links: ['in1'] };
  const saved = catalog.flowctl.linked;
  delete catalog.flowctl.linked;
  try {
    const editor = loadEditor([linkIn, a, b]);
    const badge = editor.annotations['redkern-flowctl-linked'];
    assert.equal(badge.element(linkIn).children[0].textContent, '2 incoming, click to pick', 'no raw key like flowctl.linked.callers');
  } finally {
    catalog.flowctl.linked = saved;
  }
});

test('FLC-UI-5 core link out gets the badge: its link in targets, count and menu by flow', () => {
  const inA = { id: 'inA', type: 'link in', z: 'tab1', name: 'here', links: ['out'] };
  const inB = { id: 'inB', type: 'link in', z: 'tab2', name: 'bonuses', links: [] };
  const inC = { id: 'inC', type: 'link in', z: 'tab3', name: 'push', links: ['out'] };
  const out = { id: 'out', type: 'link out', z: 'tab1', mode: 'link', links: ['inA', 'inB'] };
  const single = { id: 'one', type: 'link out', z: 'tab1', mode: 'link', links: ['inB'] };
  const ret = { id: 'ret', type: 'link out', z: 'tab1', mode: 'return', links: [] };
  const editor = loadEditor([inA, inB, inC, out, single, ret]);
  const badge = editor.annotations['redkern-flowctl-linked'];
  assert.equal(badge.filter(out), true);
  assert.equal(badge.show(ret), false, 'return mode goes back to the caller: no badge');
  const el = badge.element(out);
  assert.match(el.children[0].textContent, /3 targets/);
  assert.equal(el.children[3].textContent, '3', 'targets from both sides of the link, counted once');
  assert.match(badge.element(single).children[0].textContent, /Go to bonuses/);
  const click = { clientX: 0, clientY: 0, preventDefault() {}, stopPropagation() {} };
  el.listeners.mouseup(click);
  const labels = [...editor.menus[0].options].map((o) => (o === null ? '|' : o.label.replace(/<[^>]+>/g, '')));
  assert.deepEqual(labels, ['tab1 | here', '|', 'tab2 | bonuses', '|', 'tab3 | push']);
  assert.equal(editor.menus[0].options[0].icon, 'fa fa-sign-in');
  badge.element(single).listeners.mouseup(click);
  assert.deepEqual(editor.revealed, ['inB'], 'one target: straight jump');
});
