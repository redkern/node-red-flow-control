'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { spawn } = require('node:child_process');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const { acceptanceFailed } = require('../../scripts/multi-runtime-acceptance.js');

test('acceptance gate requires each runtime to meet the rate and provide timing', () => {
  const instance = {
    offeredTarget: 100, skipped: 0, completed: 100, errors: 0, inFlight: 0,
    decisionSamples: 100, redisRequestSamples: 100, redisRequestP99Ms: 1
  };
  const phase = {
    durationS: 600, offeredTarget: 300, offeredDeviationPct: 0, skipped: 0, completed: 300, errors: 0, inFlight: 0,
    decisionSamples: 300, redisRequestSamples: 300, redisRequestP99Ms: 1,
    instances: Array.from({ length: 3 }, () => ({ ...instance }))
  };
  const report = {
    dedupe: { ...structuredClone(phase), statusCounts: { 200: 300 } },
    limit: { ...structuredClone(phase), statusCounts: { 429: 300 } },
    acquire: { ...structuredClone(phase), statusCounts: { 200: 300 } },
    release: { leases: 1, completed: 1, errors: 0, statusCounts: { 200: 1 }, decisionSamples: 1, redisRequestSamples: 1, redisRequestP99Ms: 1 }
  };
  assert.equal(acceptanceFailed(report), false);
  report.dedupe.durationS = 599;
  assert.equal(acceptanceFailed(report), true);
  report.dedupe.durationS = 600;
  const limitDurationS = report.limit.durationS;
  delete report.limit.durationS;
  assert.equal(acceptanceFailed(report), true);
  report.limit.durationS = limitDurationS;
  report.dedupe.instances[0].skipped = 2;
  assert.equal(acceptanceFailed(report), true);
  report.dedupe.instances[0].skipped = 0;
  report.release.redisRequestP99Ms = null;
  assert.equal(acceptanceFailed(report), true);
});

test('acceptance runner counts each runtime independently and rejects missing timing', { timeout: 30000 }, async () => {
  const keys = new Set();
  let omitTiming = false;
  let loseLease = false;
  let resetRelease = false;
  const servers = Array.from({ length: 3 }, () => http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    let status = 200;
    let body = {};
    if (url.pathname.startsWith('/accept/dedupe/')) {
      if (!url.pathname.endsWith('/__ready__')) {
        if (keys.has(url.pathname)) status = 409;
        keys.add(url.pathname);
      }
    } else if (url.pathname === '/accept/limit') {
      status = 429;
    } else if (url.pathname.startsWith('/accept/acquire/')) {
      body = { name: 'sem', token: url.pathname, fence: 1 };
    } else if (url.pathname === '/accept/release') {
      if (resetRelease) {
        resetRelease = false;
        res.destroy();
        return;
      }
      body = { released: true, lost: loseLease };
      loseLease = false;
    } else {
      status = 404;
    }
    res.statusCode = status;
    res.setHeader('content-type', 'application/json');
    res.setHeader('x-flowctl-decision-ms', '2');
    if (!omitTiming) res.setHeader('x-flowctl-redis-request-ms', '1');
    res.end(JSON.stringify(body));
  }));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'flowctl-acceptance-test-'));
  try {
    await Promise.all(servers.map((server) => new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))));
    const bases = servers.map((server) => `127.0.0.1:${server.address().port}`).join(',');
    async function run(name) {
      const report = path.join(dir, `${name}.json`);
      const child = spawn(process.execPath, [path.join(__dirname, '../../scripts/multi-runtime-acceptance.js')], {
        env: { ...process.env, ACCEPT_BASES: bases, ACCEPT_RATE: '100', ACCEPT_DURATION_S: '2', ACCEPT_REPORT: report },
        stdio: ['ignore', 'pipe', 'pipe']
      });
      let stderr = '';
      child.stdout.resume();
      child.stderr.on('data', (chunk) => { stderr += chunk; });
      const code = await new Promise((resolve, reject) => {
        child.on('error', reject);
        child.on('close', resolve);
      });
      return { code, stderr, report: JSON.parse(await fs.readFile(report, 'utf8')) };
    }
    const good = await run('good');
    assert.equal(good.code, 1, good.stderr);
    assert.equal(good.report.dedupe.durationS, 2);
    for (const phase of [good.report.dedupe, good.report.limit, good.report.acquire]) {
      assert.equal(phase.instances.length, 3);
      for (const instance of phase.instances) {
        assert.equal(instance.sent + instance.missedCapacity + instance.missedScheduler, instance.offeredTarget);
        assert.equal(instance.sent, instance.completed);
        assert.equal(instance.redisRequestSamples, instance.completed);
      }
    }
    assert.equal(good.report.dedupe.statusCounts['409'], undefined);
    assert.ok(good.report.release.completed > 0);
    assert.equal(good.report.release.instances.length, 3);

    omitTiming = true;
    loseLease = true;
    const missing = await run('missing');
    assert.equal(missing.code, 1, missing.stderr);
    assert.equal(missing.report.dedupe.instances[0].redisRequestSamples, 0);
    assert.equal(missing.report.dedupe.instances[0].redisRequestP99Ms, null);
    assert.equal(missing.report.release.errors, 1);
    assert.deepEqual(missing.report.release.errorCounts, { 'invalid release response': 1 });
    assert.equal(missing.report.release.instances.reduce((total, instance) => total + instance.errors, 0), 1);

    omitTiming = false;
    resetRelease = true;
    const reset = await run('reset');
    assert.equal(reset.code, 1, reset.stderr);
    assert.equal(reset.report.release.errors, 1);
    assert.equal(reset.report.release.errorCounts.ECONNRESET, 1);
    const resetSamples = reset.report.release.instances.flatMap((instance) => instance.errorSamples);
    assert.equal(resetSamples.length, 1);
    assert.equal(resetSamples[0].error, 'ECONNRESET');
    assert.equal(typeof resetSamples[0].reusedSocket, 'boolean');
  } finally {
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
    await fs.rm(dir, { recursive: true, force: true });
  }
});
