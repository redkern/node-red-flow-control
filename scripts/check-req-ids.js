'use strict';

// Kit standard, section 8: every requirement in docs/spec.md with this package's prefix has a
// test whose name carries its ID, or a [CI] / [лінт] / [рев'ю] tag.
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const prefix = require(path.join(root, 'package.json')).redkern?.reqPrefix;
if (!prefix) {
  console.error('package.json has no redkern.reqPrefix');
  process.exit(1);
}
const spec = fs.readFileSync(path.join(root, 'docs/spec.md'), 'utf8');
const item = new RegExp(`^\\s*[-*+•]\\s+(${prefix}-[A-Za-z0-9]+-[A-Za-z0-9]+)\\.(.*)$`);
const requirements = new Map();
const problems = [];
for (const line of spec.split('\n')) {
  const match = line.match(item);
  if (!match) continue;
  const [, id, rest] = match;
  if (!/^[A-Z]+-[A-Z]+-[0-9]+$/.test(id)) problems.push(`${id}: ID does not match ^[A-Z]+-[A-Z]+-[0-9]+$`);
  if (requirements.has(id)) problems.push(`${id}: duplicate requirement`);
  requirements.set(id, /`?\[(CI|лінт|рев'ю)\]`?/.test(rest));
}

function testFiles(dir) {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    return entry.isDirectory() ? testFiles(full) : entry.name.endsWith('.test.js') ? [full] : [];
  });
}
const names = [];
for (const file of testFiles(path.join(root, 'test'))) {
  const source = fs.readFileSync(file, 'utf8');
  for (const match of source.matchAll(/\btest\(\s*(['"`])(.*?)\1/g)) names.push(match[2]);
}
for (const [id, tagged] of requirements) {
  const tested = names.some((name) => new RegExp(`\\b${id}\\b`).test(name));
  if (!tested && !tagged) problems.push(`${id}: no test with the ID in its name and no [CI]/[лінт]/[рев'ю] tag`);
}
if (problems.length) {
  console.error(problems.join('\n'));
  process.exit(1);
}
console.log(`check-req-ids: ${requirements.size} ${prefix} requirements, all covered`);
