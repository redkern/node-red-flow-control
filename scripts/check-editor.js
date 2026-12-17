'use strict';

// Kit standard, section 8.1: colour, icons, palette labels, port labels, help, catalog keys.
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.join(__dirname, '..');
const COLOR = '#B9DC8E';
const problems = [];
const html = fs.readFileSync(path.join(root, 'nodes/flowctl.html'), 'utf8');
const help = fs.readFileSync(path.join(root, 'nodes/locales/en-US/flowctl.html'), 'utf8');
const catalog = JSON.parse(fs.readFileSync(path.join(root, 'nodes/locales/en-US/flowctl.json'), 'utf8'));
const directRegistrations = [...html.matchAll(/RED\.nodes\.registerType\(["'][^"']+["'],\s*\{/g)];
if (directRegistrations.length !== 8) problems.push(`Flow Library requires 8 direct RED.nodes.registerType("type", { ... }) registrations; found ${directRegistrations.length}`);
if (/RED\.nodes\.registerType\([^,\n]+,\s*base\(/.test(html)) problems.push('Flow Library cannot index runtime nodes wrapped in base(...)');
if (/icon:\s*nodeIcon\(/.test(html)) problems.push('Flow Library cannot index dynamic icon names');
const literalIcons = [...html.matchAll(/icon:\s*"redkern-flowctl-[^"]+\.svg"/g)];
if (literalIcons.length !== 7) problems.push(`Flow Library requires 7 literal runtime icon names; found ${literalIcons.length}`);
const script = html.match(/<script type="text\/javascript">([\s\S]*?)<\/script>/)[1];
if (!/^\s*\(function \(\) \{\s*"use strict";/.test(script)) problems.push('editor code must be a strict-mode IIFE');

const defs = {};
const usedKeys = new Set();
const RED = {
  _: (key) => { usedKeys.add(key.split(':')[1]); return key; },
  nodes: { registerType: (type, def) => { defs[type] = def; }, eachNode: () => {} },
  validators: { number: () => () => true, regex: () => () => true },
  events: { on: () => {} },
  sidebar: { addTab: () => {} }
};
const $ = () => new Proxy(function () {}, { get: () => $, apply: () => $() });
vm.runInNewContext(script, { RED, $ });

function lookup(key) { return key.split('.').reduce((value, part) => (value ? value[part] : undefined), catalog); }
for (const match of script.matchAll(/\bt\("([a-zA-Z.]+)"/g)) usedKeys.add(`flowctl.${match[1]}`);
for (const match of html.matchAll(/data-i18n="(?:\[[a-z]+\])?([a-zA-Z.]+)"/g)) usedKeys.add(match[1]);
for (const key of usedKeys) if (!key.endsWith('.') && lookup(key) === undefined) problems.push(`catalog has no key ${key}`);

for (const [type, def] of Object.entries(defs)) {
  if (!new RegExp(`data-template-name="${type}"`).test(html)) problems.push(`${type}: no edit template`);
  if (!new RegExp(`data-help-name="${type}"`).test(help)) problems.push(`${type}: no help`);
  if (def.category === 'config') continue;
  if (def.color !== COLOR) problems.push(`${type}: colour ${def.color} is not ${COLOR}`);
  if (!def.paletteLabel || def.paletteLabel.length > 14) problems.push(`${type}: paletteLabel must be set and at most 14 characters`);
  const icon = path.join(root, 'nodes/icons', def.icon || '');
  if (!def.icon || !fs.existsSync(icon)) problems.push(`${type}: icon file missing`);
  else {
    const svg = fs.readFileSync(icon, 'utf8');
    if (!/viewBox="0 0 40 60"/.test(svg)) problems.push(`${type}: icon viewBox must be 0 0 40 60`);
    for (const colour of svg.matchAll(/(?:fill|stroke)="([^"]+)"/g)) if (!['#fff', '#ffffff', 'white', 'none'].includes(colour[1].toLowerCase())) problems.push(`${type}: icon colour ${colour[1]}`);
  }
  const outputs = def.outputs || 0;
  for (let i = 0; i < outputs; i += 1) {
    const label = typeof def.outputLabels === 'function' ? def.outputLabels.call({}, i) : def.outputLabels?.[i];
    if (!label) problems.push(`${type}: output ${i} has no label`);
  }
  if (def.inputs && !def.inputLabels) problems.push(`${type}: input has no label`);
  const section = help.split(`data-help-name="${type}"`)[1].split('</script>')[0];
  for (const heading of ['Details', 'References']) if (!section.includes(`<h3>${heading}</h3>`)) problems.push(`${type}: help lacks ${heading}`);
  if (def.inputs && !section.includes('<h3>Inputs</h3>')) problems.push(`${type}: help lacks Inputs`);
  if (outputs && !section.includes('<h3>Outputs</h3>')) problems.push(`${type}: help lacks Outputs`);
}
if (problems.length) {
  console.error(problems.join('\n'));
  process.exit(1);
}
console.log(`check-editor: ${Object.keys(defs).length} types ok`);
