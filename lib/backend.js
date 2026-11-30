'use strict';

const { createCoord, defineScripts } = require('@redkern/node-red-kit/redis');

/**
 * The palette talks to Redis only through this backend: every decision goes through
 * coord (FLC-CFG-5); the few non-coord commands (simple dedupe SET NX, meter counters,
 * sidebar stats, admin inspect/reset) are listed here so the fake backend in
 * ../testing.js can mirror them one for one.
 */

const METER_SCRIPT = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local input = cjson.decode(ARGV[1])
local ttl = input.ttlMs
for _, bucket in ipairs(input.buckets) do
  local key = KEYS[1] .. ':' .. bucket[1]
  if bucket[2] > 0 then
    redis.call('INCRBY', key, bucket[2])
    redis.call('PEXPIRE', key, ttl)
  end
  if #bucket[3] > 0 then
    for _, pair in ipairs(bucket[3]) do redis.call('HINCRBY', key .. ':g', pair[1], pair[2]) end
    redis.call('PEXPIRE', key .. ':g', ttl)
  end
end
local out = { now, -1 }
if input.report ~= '' then
  local key = KEYS[1] .. ':' .. input.report
  out[2] = tonumber(redis.call('GET', key) or '0')
  local groups = redis.call('HGETALL', key .. ':g')
  for i = 1, #groups do out[#out + 1] = groups[i] end
end
return out
`;

const RELEASE_SIMPLE_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

function createRedisBackend(client) {
  const coord = createCoord(client);
  defineScripts(client, {
    redkernFlowctlMeter: { lua: METER_SCRIPT, numberOfKeys: 1 },
    redkernFlowctlReleaseSimple: { lua: RELEASE_SIMPLE_SCRIPT, numberOfKeys: 1 }
  });

  return Object.freeze({
    coord,
    ready: () => client.status === 'ready',
    /** FLC-DUP-1 simple mode. */
    async setNx(key, value, ttlMs) {
      return await client.set(key, value, 'PX', ttlMs, 'NX') === 'OK';
    },
    async releaseSimple(key, token) {
      return Number(await client.redkernFlowctlReleaseSimple(key, `d:${token}`)) === 1;
    },
    /**
     * FLC-MTR-1: one script call per flush. Buckets are window starts in Redis time
     * (pod clock plus the offset learned from the previous call); the script answers with
     * Redis TIME and, when asked, the closed window to report.
     */
    async meterFlush(base, { buckets, reportStart, ttlMs }) {
      const input = {
        ttlMs,
        report: reportStart === undefined || reportStart < 0 ? '' : String(reportStart),
        buckets: buckets.map(([start, count, groups]) => [String(start), count, groups])
      };
      const [now, total, ...flat] = await client.redkernFlowctlMeter(base, JSON.stringify(input));
      const groups = [];
      for (let i = 0; i < flat.length; i += 2) groups.push([flat[i], Number(flat[i + 1])]);
      return { now: Number(now), total: Number(total), groups };
    },
    async statsFlush(key, fields, ttlMs) {
      const pipeline = client.pipeline();
      for (const [field, value] of Object.entries(fields)) if (value) pipeline.hincrby(key, field, value);
      pipeline.pexpire(key, ttlMs);
      const results = await pipeline.exec();
      for (const [error] of results || []) if (error) throw error;
    },
    async readStats(key) {
      const raw = await client.hgetall(key);
      return Object.fromEntries(Object.entries(raw || {}).map(([field, value]) => [field, Number(value)]));
    },
    async readString(key) {
      const [value, ttl] = await Promise.all([client.get(key), client.pttl(key)]);
      return { value, ttlMs: ttl };
    },
    async readZset(key) {
      const flat = await client.zrange(key, 0, -1, 'WITHSCORES');
      const out = [];
      for (let i = 0; i < flat.length; i += 2) out.push([flat[i], Number(flat[i + 1])]);
      return out;
    },
    async readHash(key) {
      return client.hgetall(key);
    },
    async del(...keys) {
      let removed = 0;
      for (const key of keys) removed += await client.del(key);
      return removed;
    }
  });
}

module.exports = { createRedisBackend, METER_SCRIPT };
