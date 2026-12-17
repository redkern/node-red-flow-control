'use strict';

// Kit standard, section 8: tarball whitelist, metadata, CHANGELOG entry, testing subpath not used by nodes.
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const root = path.join(__dirname, '..');
const pkg = require(path.join(root, 'package.json'));
const problems = [];
const repo = pkg.name.replace('@redkern/', '');
if (pkg.repository?.url !== `git+https://github.com/redkern/${repo}.git`) problems.push('repository.url must be git+https://github.com/redkern/<repo>.git');
if (pkg.publishConfig?.access !== 'public') problems.push('publishConfig.access must be public');
if (pkg.engines?.node !== '>=22') problems.push('engines.node must be >=22');
if (pkg['node-red']?.version !== '>=4.1.0 <6.0.0') problems.push('node-red.version must be >=4.1.0 <6.0.0');
if (!pkg.keywords?.includes('node-red')) problems.push('keywords must include node-red');
const nodeEntries = Object.entries(pkg['node-red']?.nodes || {});
if (nodeEntries.length !== 1) problems.push('node-red.nodes must contain one module entrypoint, not one entry per runtime node type');
if (nodeEntries[0]?.[0] !== 'redkern-flowctl') problems.push('node-red.nodes entrypoint must be named redkern-flowctl');
if (nodeEntries[0]?.[1] !== 'nodes/flowctl.js') problems.push('node-red.nodes entrypoint must be nodes/flowctl.js');
for (const field of ['dependencies', 'peerDependencies']) if (pkg[field]?.['node-red']) problems.push(`node-red must not be in ${field}`);
const changelog = fs.readFileSync(path.join(root, 'CHANGELOG.md'), 'utf8');
if (!changelog.includes(`## ${pkg.version}`)) problems.push(`CHANGELOG.md has no entry for ${pkg.version}`);

const packed = JSON.parse(execFileSync('npm', ['pack', '--dry-run', '--json', '--ignore-scripts'], { cwd: root, encoding: 'utf8' }));
const files = packed[0].files.map((file) => file.path);
const allowed = /^(package\.json|README\.md|CHANGELOG\.md|LICENSE|SECURITY\.md|testing\.js|nodes\/.+|lib\/.+|examples\/.+\.json)$/;
for (const file of files) {
  if (!allowed.test(file)) problems.push(`unexpected file in tarball: ${file}`);
  if (/ \d+\.[a-z]+$/.test(file) || /(^|\/)(tests?|\.github|docs)\//.test(file) || /(^|\/)\.env/.test(file)) problems.push(`forbidden file in tarball: ${file}`);
}
for (const file of files.filter((name) => /^(nodes|lib)\/.+\.js$/.test(name))) {
  const source = fs.readFileSync(path.join(root, file), 'utf8');
  if (/require\(['"][^'"]*testing['"]\)|node-red-kit\/testing/.test(source)) problems.push(`${file} imports a testing subpath (KIT-TEST-4)`);
  if (/require\(['"](node-red|@node-red\/[^'"]+)['"]\)/.test(source)) problems.push(`${file} requires node-red internals (KIT-ARCH-4)`);
}
if (problems.length) {
  console.error(problems.join('\n'));
  process.exit(1);
}
console.log(`check-pack: ${files.length} files, metadata ok`);
