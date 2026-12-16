'use strict';

/**
 * Acceptance load test (docs/spec.md, criterion 1, and FLC-NFR-2).
 *
 * Global limit 10/s, offered load 1000 msg/s spread over 3 clients for the first half and
 * 6 clients for the second half, all in one process. This tests Redis coordination,
 * not actual runtime instances, Node-RED overhead, HPA, or the 1000 msg/s per-instance requirement.
 * Passes when the offered load and allowed total are within 1% of their targets
 * and p99 latency of a Redis decision stays within 25 ms.
 *
 *   REDKERN_TEST_REDIS=127.0.0.1:6379 LOAD_DURATION_S=600 npm run test:load
 */

const Redis = require('ioredis');
const { createCoord } = require('@redkern/node-red-kit/redis');

const [host, port] = (process.env.REDKERN_TEST_REDIS || '127.0.0.1:6379').split(':');
const durationS = Number(process.env.LOAD_DURATION_S || 600);
const offered = Number(process.env.LOAD_RATE || 1000);
const rate = Number(process.env.LOAD_LIMIT || 10);
const tls = process.env.REDKERN_TEST_REDIS_TLS === '1' ? {} : undefined;
const maxP99Ms = 25;
// Default is the node's auto burst (FLC-LIM-1); LOAD_BURST=1 shows the slots a fixed
// burst 1 loses to arrival jitter. The allowed total is rate × T + burst.
const { autoBurst } = require('../lib/format.js');
const burst = Number(process.env.LOAD_BURST || autoBurst(rate, 1000));
const key = `load:{global-${process.pid}}:gcra:global`;

async function client() {
  const client = new Redis({ host, port: Number(port), ...(tls ? { tls } : {}), lazyConnect: true, enableOfflineQueue: false, enableAutoPipelining: true, retryStrategy: () => null });
  client.on('error', () => {});
  await client.connect();
  return { client, coord: createCoord(client) };
}

function percentile(values, p) {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
}

async function main() {
  const clients = [await client(), await client(), await client()];
  let allowed = 0;
  let denied = 0;
  let errors = 0;
  let inFlight = 0;
  const latencies = [];
  const started = Date.now();
  const half = started + (durationS * 1000) / 2;
  let scaled = false;
  let sent = 0;

  await new Promise((resolve) => {
    const tickMs = 2;
    const timer = setInterval(async () => {
      const now = Date.now();
      if (!scaled && now >= half) {
        scaled = true;
        for (let i = 0; i < 3; i += 1) clients.push(await client());
        process.stdout.write(`scaled out to ${clients.length} clients\n`);
      }
      if (now - started >= durationS * 1000) {
        clearInterval(timer);
        resolve();
        return;
      }
      // Catch up with the wall clock, so timer drift does not lower the offered rate.
      const count = Math.floor((offered * (now - started)) / 1000) - sent;
      for (let i = 0; i < count; i += 1) {
        const target = clients[sent % clients.length];
        sent += 1;
        const t0 = process.hrtime.bigint();
        inFlight += 1;
        target.coord.gcra(key, { rate, periodMs: 1000, burst }).then((result) => {
          latencies.push(Number(process.hrtime.bigint() - t0) / 1e6);
          if (latencies.length > 200000) latencies.splice(0, 100000);
          if (result.allowed) allowed += 1;
          else denied += 1;
        }, () => { errors += 1; }).finally(() => { inFlight -= 1; });
      }
    }, tickMs);
  });
  const drainDeadline = Date.now() + 30000;
  while (inFlight > 0 && Date.now() < drainDeadline) await new Promise((resolve) => setTimeout(resolve, 10));
  const elapsed = durationS;
  const expected = rate * elapsed + burst;
  const deviation = Math.abs(allowed - expected) / expected;
  const offeredDeviation = Math.abs(sent - offered * elapsed) / (offered * elapsed);
  const p99 = percentile(latencies, 99);
  const report = { durationS: elapsed, offered: sent, offeredDeviationPct: +(offeredDeviation * 100).toFixed(3), allowed, denied, errors, inFlight, expected: Math.round(expected), deviationPct: +(deviation * 100).toFixed(3), burst, p99Ms: +p99.toFixed(2), maxP99Ms, clients: clients.length };
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  for (const item of clients) await item.client.quit();
  if (deviation > 0.01 || offeredDeviation > 0.01 || errors > 0 || inFlight > 0 || !latencies.length || p99 > maxP99Ms) process.exitCode = 1;
}

main().catch((error) => {
  process.stderr.write(`${error.stack || error}\n`);
  process.exitCode = 1;
});
