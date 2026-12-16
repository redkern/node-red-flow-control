'use strict';

const fs = require('node:fs');
const http = require('node:http');
const { randomUUID } = require('node:crypto');
const { performance } = require('node:perf_hooks');

const durationS = Number(process.env.ACCEPT_DURATION_S || 600);
const offeredPerInstance = Number(process.env.ACCEPT_RATE || 1000);
const bases = (process.env.ACCEPT_BASES || '127.0.0.1:36081,127.0.0.1:36082,127.0.0.1:36083')
  .split(',')
  .map((value) => `http://${value}`);
if (!Number.isSafeInteger(durationS) || durationS < 1 ||
    !Number.isSafeInteger(offeredPerInstance) || offeredPerInstance < 1 ||
    bases.some((base) => !new URL(base).hostname)) {
  throw new Error('ACCEPT_DURATION_S, ACCEPT_RATE and ACCEPT_BASES must be valid');
}
const maxP99Ms = 25;
const minimumAcceptanceDurationS = 600;
const maxInFlightPerInstance = 400;
const maxErrorSamples = 50;
const requestAgent = new http.Agent({
  keepAlive: true,
  maxSockets: maxInFlightPerInstance,
  maxFreeSockets: 64,
  timeout: 3000 // Keep free sockets below Node-RED's 5s keep-alive timeout.
});

function recordError(target, error, details = {}) {
  target.errors += 1;
  target.errorCounts[error] = (target.errorCounts[error] || 0) + 1;
  if (target.errorSamples.length < maxErrorSamples) {
    const { at, ...metadata } = details;
    target.errorSamples.push({
      at: at || new Date().toISOString(),
      error,
      ...metadata
    });
  }
}

function timingHeader(value) {
  if (typeof value !== 'string' || value.trim() === '') return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
}

function request(method, url, body) {
  const started = process.hrtime.bigint();
  return new Promise((resolve) => {
    let finished = false;
    function finish(result) {
      if (finished) return;
      finished = true;
      resolve(result);
    }
    function fail(error) {
      const socket = req.socket;
      finish({
        ms: Number(process.hrtime.bigint() - started) / 1e6,
        status: 0,
        error: error.code || error.message,
        errorAt: new Date().toISOString(),
        reusedSocket: Boolean(req.reusedSocket),
        socket: socket ? {
          localAddress: socket.localAddress || null,
          localPort: socket.localPort || null,
          remoteAddress: socket.remoteAddress || null,
          remotePort: socket.remotePort || null
        } : null
      });
    }
    const target = new URL(url);
    const req = http.request({
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port,
      path: `${target.pathname}${target.search}`,
      method,
      agent: requestAgent,
      headers: body ? { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) } : undefined,
      timeout: 5000
    }, (res) => {
      const chunks = [];
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('error', fail);
      res.on('aborted', () => fail(new Error('response aborted')));
      res.on('end', () => {
        const decisionHeader = res.headers['x-flowctl-decision-ms'];
        const redisRequestHeader = res.headers['x-flowctl-redis-request-ms'];
        finish({
          ms: Number(process.hrtime.bigint() - started) / 1e6,
          status: res.statusCode,
          decisionMs: timingHeader(decisionHeader),
          redisRequestMs: timingHeader(redisRequestHeader),
          body: Buffer.concat(chunks).toString('utf8')
        });
      });
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', fail);
    if (body) req.write(body);
    req.end();
  });
}

function percentile(values, p) {
  if (!values.length) return null;
  values.sort((a, b) => a - b);
  return values[Math.max(0, Math.ceil((p / 100) * values.length) - 1)];
}

async function waitForRuntimes() {
  for (let attempt = 0; attempt < 60; attempt += 1) {
    const checks = await Promise.all(bases.map((base) => request('GET', `${base}/accept/dedupe/__ready__`)));
    if (checks.every((check) => check.status === 200 || check.status === 409)) return;
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  throw new Error('Node-RED runtimes did not become ready');
}

async function runKind(kind, durationS, send) {
  const started = performance.now();
  const bucketMs = 10;
  const buckets = durationS * 100;
  const runtimes = bases.map((base) => ({
    base, sent: 0, completed: 0, errors: 0, errorCounts: {}, inFlight: 0,
    errorSamples: [], missedScheduler: 0, missedCapacity: 0, statusCounts: {},
    httpLatencies: [], decisionLatencies: [], redisRequestLatencies: []
  }));
  let lastBucket = -1;
  process.stdout.write(`phase=${kind} started durationS=${durationS} offered=${offeredPerInstance * bases.length}/s maxInFlightPerInstance=${maxInFlightPerInstance}\n`);
  await new Promise((resolve) => {
    const timer = setInterval(() => {
      const current = Math.min(buckets, Math.floor((performance.now() - started) / bucketMs));
      for (let bucket = lastBucket + 1; bucket <= current && bucket < buckets; bucket += 1) {
        const count = Math.floor((bucket + 1) * offeredPerInstance / 100) -
          Math.floor(bucket * offeredPerInstance / 100);
        runtimes.forEach((runtime, index) => {
          if (bucket < current) {
            runtime.missedScheduler += count;
            return;
          }
          for (let i = 0; i < count; i += 1) {
            if (runtime.inFlight >= maxInFlightPerInstance) {
              runtime.missedCapacity += 1;
              continue;
            }
            const sequence = bucket * Math.ceil(offeredPerInstance / 100) + i + 1;
            runtime.sent += 1;
            runtime.inFlight += 1;
            Promise.resolve().then(() => send(sequence, index)).then((result) => {
              runtime.httpLatencies.push(result.ms);
              if (Number.isFinite(result.decisionMs) && result.decisionMs >= 0) runtime.decisionLatencies.push(result.decisionMs);
              if (Number.isFinite(result.redisRequestMs) && result.redisRequestMs >= 0) runtime.redisRequestLatencies.push(result.redisRequestMs);
              const status = String(result.status);
              runtime.statusCounts[status] = (runtime.statusCounts[status] || 0) + 1;
              if (result.status > 0 && result.status < 500) runtime.completed += 1;
              else {
                const error = result.error || `HTTP ${result.status}`;
                recordError(runtime, error, {
                  at: result.errorAt,
                  sequence,
                  durationMs: +result.ms.toFixed(2),
                  reusedSocket: result.reusedSocket,
                  socket: result.socket
                });
              }
            }, (error) => {
              const reason = error.code || error.message || String(error);
              recordError(runtime, reason, { sequence });
            }).finally(() => { runtime.inFlight -= 1; });
          }
        });
      }
      lastBucket = current;
      if (current >= buckets) {
        clearInterval(timer);
        resolve();
      }
    }, 2);
  });
  const deadline = performance.now() + 30000;
  while (runtimes.some((runtime) => runtime.inFlight > 0) && performance.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const summarize = (values) => {
    const value = percentile(values, 99);
    return value === null ? null : +value.toFixed(2);
  };
  const instances = runtimes.map(({ httpLatencies, decisionLatencies, redisRequestLatencies, ...runtime }) => ({
    ...runtime,
    offeredTarget: offeredPerInstance * durationS,
    skipped: runtime.missedScheduler + runtime.missedCapacity,
    decisionSamples: decisionLatencies.length,
    redisRequestSamples: redisRequestLatencies.length,
    httpP99Ms: summarize(httpLatencies),
    decisionP99Ms: summarize(decisionLatencies),
    redisRequestP99Ms: summarize(redisRequestLatencies)
  }));
  const offered = offeredPerInstance * bases.length * durationS;
  const sent = instances.reduce((total, runtime) => total + runtime.sent, 0);
  const completed = instances.reduce((total, runtime) => total + runtime.completed, 0);
  const errors = instances.reduce((total, runtime) => total + runtime.errors, 0);
  const inFlight = instances.reduce((total, runtime) => total + runtime.inFlight, 0);
  const statusCounts = {};
  for (const runtime of instances) {
    for (const [status, count] of Object.entries(runtime.statusCounts)) statusCounts[status] = (statusCounts[status] || 0) + count;
  }
  const offeredDeviation = offered ? Math.abs(sent - offered) / offered : 0;
  return {
    kind,
    durationS,
    offeredTarget: offered,
    sent,
    skipped: Math.max(0, offered - sent),
    sentRatePerSecond: +(sent / durationS).toFixed(2),
    completedRatePerSecond: +(completed / durationS).toFixed(2),
    maxInFlightPerInstance,
    offeredDeviationPct: +(offeredDeviation * 100).toFixed(3),
    completed,
    errors,
    statusCounts,
    inFlight,
    decisionSamples: instances.reduce((total, item) => total + item.decisionSamples, 0),
    redisRequestSamples: instances.reduce((total, item) => total + item.redisRequestSamples, 0),
    httpP99Ms: summarize(runtimes.flatMap((item) => item.httpLatencies)),
    decisionP99Ms: summarize(runtimes.flatMap((item) => item.decisionLatencies)),
    redisRequestP99Ms: summarize(runtimes.flatMap((item) => item.redisRequestLatencies)),
    instances,
    maxP99Ms
  };
}

async function main() {
  await waitForRuntimes();
  const runId = randomUUID();
  const acquiredLeases = [];
  const dedupe = await runKind('dedupe', durationS, async (n, index) => {
    const base = bases[index];
    return request('GET', `${base}/accept/dedupe/a-${runId}-${index}-${n}`);
  });
  const limit = await runKind('limit', durationS, async (n, index) => {
    const base = bases[index];
    return request('GET', `${base}/accept/limit`);
  });
  const acquire = await runKind('acquire', durationS, async (n, index) => {
    const base = bases[index];
    const result = await request('GET', `${base}/accept/acquire/h-${runId}-${index}-${n}`);
    if (result.status === 200 && acquiredLeases.length < 10000) {
      try {
        const lease = JSON.parse(result.body);
        if (!lease || typeof lease !== 'object' || typeof lease.token !== 'string') throw new Error('invalid lease');
        acquiredLeases.push(lease);
      } catch {
        return { ...result, status: 0, error: 'invalid acquire lease response' };
      }
    }
    return result;
  });
  const releaseStarted = process.hrtime.bigint();
  const releaseHttpLatencies = [];
  const releaseDecisionLatencies = [];
  const releaseRedisRequestLatencies = [];
  const releaseStatusCounts = {};
  const releaseErrorCounts = {};
  const releaseInstances = bases.map((base) => ({
    base, completed: 0, errors: 0, errorCounts: {}, errorSamples: []
  }));
  let releaseCompleted = 0;
  let releaseErrors = 0;
  const releaseConcurrency = 100;
  let releaseIndex = 0;
  while (releaseIndex < acquiredLeases.length) {
    const batch = acquiredLeases.slice(releaseIndex, releaseIndex + releaseConcurrency);
    const batchStart = releaseIndex;
    releaseIndex += batch.length;
    await Promise.all(batch.map(async (lease, offset) => {
      const runtimeIndex = (batchStart + offset) % bases.length;
      const base = bases[runtimeIndex];
      const runtime = releaseInstances[runtimeIndex];
      const result = await request('POST', `${base}/accept/release`, JSON.stringify(lease));
      releaseHttpLatencies.push(result.ms);
      if (Number.isFinite(result.decisionMs)) releaseDecisionLatencies.push(result.decisionMs);
      if (Number.isFinite(result.redisRequestMs)) releaseRedisRequestLatencies.push(result.redisRequestMs);
      const status = String(result.status);
      releaseStatusCounts[status] = (releaseStatusCounts[status] || 0) + 1;
      if (result.status === 200) {
        try {
          const released = JSON.parse(result.body);
          if (!released || released.released !== true || released.lost === true) throw new Error('lease was not released');
          releaseCompleted += 1;
          runtime.completed += 1;
        } catch (error) {
          releaseErrors += 1;
          releaseErrorCounts['invalid release response'] = (releaseErrorCounts['invalid release response'] || 0) + 1;
          recordError(runtime, 'invalid release response', { durationMs: +result.ms.toFixed(2), status: result.status });
          process.stderr.write(`release response invalid: ${error.message}\n`);
        }
      } else {
        releaseErrors += 1;
        const error = result.error || `HTTP ${result.status}`;
        releaseErrorCounts[error] = (releaseErrorCounts[error] || 0) + 1;
        recordError(runtime, error, {
          at: result.errorAt,
          durationMs: +result.ms.toFixed(2),
          status: result.status,
          reusedSocket: result.reusedSocket,
          socket: result.socket
        });
      }
      return result;
    }));
  }
  const releaseMs = Number(process.hrtime.bigint() - releaseStarted) / 1e9;
  const release = {
    kind: 'release',
    leases: acquiredLeases.length,
    completed: releaseCompleted,
    errors: releaseErrors,
    errorCounts: releaseErrorCounts,
    instances: releaseInstances,
    statusCounts: releaseStatusCounts,
    durationS: +releaseMs.toFixed(3),
    decisionSamples: releaseDecisionLatencies.length,
    redisRequestSamples: releaseRedisRequestLatencies.length,
    httpP99Ms: releaseHttpLatencies.length ? +percentile(releaseHttpLatencies, 99).toFixed(2) : null,
    decisionP99Ms: releaseDecisionLatencies.length ? +percentile(releaseDecisionLatencies, 99).toFixed(2) : null,
    redisRequestP99Ms: releaseRedisRequestLatencies.length ? +percentile(releaseRedisRequestLatencies, 99).toFixed(2) : null,
    maxP99Ms
  };
  const report = {
    runId,
    runtimes: bases.length,
    sameAz: process.env.ACCEPT_SAME_AZ || 'unknown',
    generator: process.env.ACCEPT_GENERATOR || 'unknown',
    runtimePlacement: process.env.ACCEPT_RUNTIME_PLACEMENT || 'unknown',
    redis: process.env.ACCEPT_REDIS || 'unknown',
    redisTopology: process.env.ACCEPT_REDIS_TOPOLOGY || 'unknown',
    redisKeyPrefix: process.env.ACCEPT_KEY_PREFIX || 'unknown',
    endpoints: bases,
    httpKeepAlive: requestAgent.keepAlive,
    runtimeVersions: process.env.ACCEPT_RUNTIME_VERSIONS || 'unknown',
    latencyMeasurements: {
      redisRequest: 'opt-in timing around the Redis client operation via process.hrtime.bigint()',
      flowControlDecision: 'server-side timing around each Flow Control node (Date.now millisecond resolution)',
      http: 'generator-side end-to-end HTTP response timing'
    },
    ratePerInstance: offeredPerInstance,
    dedupe,
    limit,
    acquire,
    release
  };
  fs.writeFileSync(process.env.ACCEPT_REPORT || 'multi-runtime-acceptance-report.json', `${JSON.stringify(report, null, 2)}\n`);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  requestAgent.destroy();
  if (acceptanceFailed({ dedupe, limit, acquire, release })) process.exitCode = 1;
}

function acceptanceFailed({ dedupe, limit, acquire, release }) {
  return [dedupe, limit, acquire].some((item) =>
    !Number.isFinite(item.durationS) ||
    item.durationS < minimumAcceptanceDurationS ||
    item.offeredDeviationPct > 1 ||
    item.errors > 0 ||
    item.inFlight > 0 ||
    item.skipped > item.offeredTarget * 0.01 ||
    item.decisionSamples < item.completed ||
    item.redisRequestSamples < item.completed ||
    item.redisRequestP99Ms === null ||
    item.redisRequestP99Ms > maxP99Ms ||
    item.instances.some((instance) =>
      instance.skipped > instance.offeredTarget * 0.01 ||
      instance.completed < instance.offeredTarget * 0.99 ||
      instance.errors > 0 ||
      instance.inFlight > 0 ||
      instance.decisionSamples < instance.completed ||
      instance.redisRequestSamples < instance.completed ||
      instance.redisRequestP99Ms === null ||
      instance.redisRequestP99Ms > maxP99Ms
    )
  ) || dedupe.statusCounts['200'] !== dedupe.completed ||
    (limit.statusCounts['200'] || 0) + (limit.statusCounts['429'] || 0) !== limit.completed ||
    (acquire.statusCounts['200'] || 0) + (acquire.statusCounts['429'] || 0) !== acquire.completed ||
    release.leases === 0 || release.errors > 0 || release.completed !== release.leases ||
    release.statusCounts['200'] !== release.completed ||
    release.decisionSamples < release.completed ||
    release.redisRequestSamples < release.completed || release.redisRequestP99Ms === null ||
    release.redisRequestP99Ms > maxP99Ms;
}

if (require.main === module) {
  main().catch((error) => {
    process.stderr.write(`${error.stack || error}\n`);
    process.exitCode = 1;
  });
}

module.exports = { acceptanceFailed };
