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
local base = KEYS[1]
local stateKey = base .. ':state'
local slotsKey = base .. ':slots'
local groupsKey = base .. ':known-groups'
local refsKey = base .. ':group-refs'
local pausedKey = base .. ':paused-groups'
local startsKey = base .. ':group-starts'
local groupGenKey = base .. ':group-generations'
local stepMs = tonumber(input.stepMs)
local nowSlot = math.floor(now / stepMs)
local windowSlots = tonumber(input.windowSlots)
local retentionSlots = tonumber(input.retentionSlots)
local firstRetainedSlot = nowSlot - retentionSlots + 1
local ttl = tonumber(input.ttlMs)
local maxGroups = 1000

if redis.call('HSETNX', stateKey, 'initialized', '1') == 1 then
  redis.call('HSET', stateKey, 'generation', 1, 'startedAt', now,
    'paused', input.pauseAtStartup and 1 or 0)
end

local function removeGroup(group)
  local field = 'g:' .. group
  local slots = redis.call('ZRANGE', slotsKey, 0, -1)
  for _, slot in ipairs(slots) do
    local bucketKey = base .. ':bucket:' .. slot
    if redis.call('HDEL', bucketKey, field) > 0 then
      local refs = tonumber(redis.call('HINCRBY', refsKey, group, -1))
      if refs <= 0 then
        redis.call('HDEL', refsKey, group)
        redis.call('SREM', groupsKey, group)
        redis.call('HDEL', startsKey, group)
      end
      if redis.call('HLEN', bucketKey) == 0 then
        redis.call('DEL', bucketKey)
        redis.call('ZREM', slotsKey, slot)
      end
    end
  end
  redis.call('SREM', pausedKey, group)
  redis.call('HDEL', startsKey, group)
end

local function clearAll()
  local slots = redis.call('ZRANGE', slotsKey, 0, -1)
  for _, slot in ipairs(slots) do redis.call('DEL', base .. ':bucket:' .. slot) end
  redis.call('DEL', slotsKey, groupsKey, refsKey, pausedKey, startsKey, groupGenKey)
  redis.call('HSET', stateKey, 'paused', 0, 'startedAt', now)
  redis.call('HINCRBY', stateKey, 'generation', 1)
end

local function expireSlots()
  local expired = redis.call('ZRANGEBYSCORE', slotsKey, '-inf', firstRetainedSlot - 1)
  for _, slot in ipairs(expired) do
    local bucketKey = base .. ':bucket:' .. slot
    local values = redis.call('HGETALL', bucketKey)
    for i = 1, #values, 2 do
      local field = values[i]
      if string.sub(field, 1, 2) == 'g:' then
        local group = string.sub(field, 3)
        local refs = tonumber(redis.call('HINCRBY', refsKey, group, -1))
        if refs <= 0 then
          redis.call('HDEL', refsKey, group)
          redis.call('SREM', groupsKey, group)
          redis.call('HDEL', startsKey, group)
        end
      end
    end
    redis.call('DEL', bucketKey)
    redis.call('ZREM', slotsKey, slot)
  end
end

local groupGenerationUpdates = {}
if input.action == 'reset' then
  if input.group and input.group ~= '' then
    removeGroup(input.group)
    redis.call('HINCRBY', groupGenKey, input.group, 1)
  else clearAll() end
elseif input.action == 'pause' then
  if input.group and input.group ~= '' then
    redis.call('SADD', pausedKey, input.group)
    redis.call('HINCRBY', groupGenKey, input.group, 1)
  else
    redis.call('HSET', stateKey, 'paused', 1)
    redis.call('HINCRBY', stateKey, 'generation', 1)
  end
elseif input.action == 'resume' then
  if input.group and input.group ~= '' then
    redis.call('SREM', pausedKey, input.group)
    redis.call('HINCRBY', groupGenKey, input.group, 1)
  else
    redis.call('HSET', stateKey, 'paused', 0)
    redis.call('DEL', pausedKey)
    redis.call('HINCRBY', stateKey, 'generation', 1)
  end
elseif input.action == 'flush' then
  local generation = tonumber(redis.call('HGET', stateKey, 'generation') or '1')
  local generationMatches = not input.generation or tonumber(input.generation) == generation
  local globallyPaused = redis.call('HGET', stateKey, 'paused') == '1'
  if generationMatches and not globallyPaused then
    for _, bucket in ipairs(input.buckets) do
      local slot = tonumber(bucket[1])
      if slot == nowSlot + 1 then slot = nowSlot end
      if slot >= firstRetainedSlot and slot <= nowSlot + 1 then
        local bucketKey = base .. ':bucket:' .. slot
        if input.grouped then
          for _, pair in ipairs(bucket[3]) do
            local group = pair[1]
            local count = tonumber(pair[2])
            local suppliedGeneration = tonumber(pair[3] or '0')
            local currentGeneration = tonumber(redis.call('HGET', groupGenKey, group) or '0')
            groupGenerationUpdates[group] = currentGeneration
            if suppliedGeneration == currentGeneration and count > 0 and redis.call('SISMEMBER', pausedKey, group) == 0 then
              if redis.call('SISMEMBER', groupsKey, group) == 0 and redis.call('SCARD', groupsKey) >= maxGroups - 1 then group = 'other' end
              local field = 'g:' .. group
              if not redis.call('ZSCORE', slotsKey, tostring(slot)) then redis.call('ZADD', slotsKey, slot, tostring(slot)) end
              if not redis.call('HGET', bucketKey, field) then
                redis.call('SADD', groupsKey, group)
                redis.call('HINCRBY', refsKey, group, 1)
                redis.call('HSETNX', startsKey, group, now)
              end
              redis.call('HINCRBY', bucketKey, field, count)
            end
          end
        elseif tonumber(bucket[2]) > 0 then
          if not redis.call('ZSCORE', slotsKey, tostring(slot)) then redis.call('ZADD', slotsKey, slot, tostring(slot)) end
          redis.call('HINCRBY', bucketKey, '_total', tonumber(bucket[2]))
        end
        if redis.call('EXISTS', bucketKey) == 1 then
          redis.call('PEXPIRE', bucketKey, ttl)
        end
      end
    end
  end
  expireSlots()
end
if input.group and input.group ~= '' then
  groupGenerationUpdates[input.group] = tonumber(redis.call('HGET', groupGenKey, input.group) or '0')
end

local reportTotal = 0
local reportGroups = {}
local reportedTo = now
local reportReady = 0
local reportEndSlot = nowSlot - 2
local globallyPaused = redis.call('HGET', stateKey, 'paused') == '1'
if input.action == 'flush' and input.report and not globallyPaused then
  local reportField = 'lastReport:' .. tostring(windowSlots)
  local lastReportSlot = tonumber(redis.call('HGET', stateKey, reportField) or '-1')
  local startedSlot = math.floor(tonumber(redis.call('HGET', stateKey, 'startedAt') or now) / stepMs)
  if reportEndSlot > lastReportSlot and reportEndSlot >= startedSlot then
    redis.call('HSET', stateKey, reportField, reportEndSlot)
    reportReady = 1
  else
    reportEndSlot = -1
  end
end
if reportReady == 1 then
  local reportFirstSlot = reportEndSlot - windowSlots + 1
  reportedTo = (reportEndSlot + 1) * stepMs
  local slots = redis.call('ZRANGEBYSCORE', slotsKey, reportFirstSlot, reportEndSlot)
  local totals = {}
  for _, slot in ipairs(slots) do
    local values = redis.call('HGETALL', base .. ':bucket:' .. slot)
    for i = 1, #values, 2 do
      local field = values[i]
      local count = tonumber(values[i + 1])
      if field == '_total' then
        reportTotal = reportTotal + count
      elseif string.sub(field, 1, 2) == 'g:' then
        local group = string.sub(field, 3)
        totals[group] = (totals[group] or 0) + count
        reportTotal = reportTotal + count
      end
    end
  end
  for group, count in pairs(totals) do
    reportGroups[#reportGroups + 1] = { group, count, tonumber(redis.call('HGET', startsKey, group) or now) }
  end
  table.sort(reportGroups, function(a, b)
    if a[2] == b[2] then return a[1] < b[1] end
    return a[2] > b[2]
  end)
end

for _, key in ipairs({ stateKey, slotsKey, groupsKey, refsKey, pausedKey, startsKey, groupGenKey }) do redis.call('PEXPIRE', key, ttl) end

local pausedGroups = redis.call('SMEMBERS', pausedKey)
local out = {
  now,
  reportTotal,
  tonumber(redis.call('HGET', stateKey, 'generation') or '1'),
  tonumber(redis.call('HGET', stateKey, 'startedAt') or now),
  redis.call('HGET', stateKey, 'paused') == '1' and 1 or 0,
  reportedTo,
  reportReady,
  reportEndSlot,
  #pausedGroups
}
for _, group in ipairs(pausedGroups) do out[#out + 1] = group end
local groupGenerationCount = 0
for _ in pairs(groupGenerationUpdates) do groupGenerationCount = groupGenerationCount + 1 end
out[#out + 1] = groupGenerationCount
for group, revision in pairs(groupGenerationUpdates) do
  out[#out + 1] = group
  out[#out + 1] = revision
end
out[#out + 1] = #reportGroups
for _, group in ipairs(reportGroups) do
  out[#out + 1] = group[1]
  out[#out + 1] = group[2]
  out[#out + 1] = group[3]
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
    /** Flushes per-second deltas and atomically claims/reports one complete cluster window. */
    async meterFlush(base, { buckets, generation, windowSlots, stepMs, retentionSlots, grouped, pauseAtStartup, ttlMs, report = true }) {
      const input = {
        action: 'flush',
        generation,
        windowSlots,
        stepMs,
        retentionSlots,
        grouped,
        pauseAtStartup,
        ttlMs,
        report,
        buckets: buckets.map(([second, count, groups]) => [String(second), count, groups])
      };
      return parseMeterResult(await client.redkernFlowctlMeter(base, JSON.stringify(input)));
    },
    /** Cluster-wide meter controls share the same Redis state as the report path. */
    async meterControl(base, { action, group, windowSlots, stepMs, retentionSlots, pauseAtStartup, ttlMs }) {
      const input = { action, group, windowSlots, stepMs, retentionSlots, pauseAtStartup, ttlMs, buckets: [] };
      return parseMeterResult(await client.redkernFlowctlMeter(base, JSON.stringify(input)));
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

function parseMeterResult(raw) {
  const [now, total, generation, startedAt, paused, reportedTo, reportReady, reportEndSlot, pausedCount, ...rest] = raw;
  const numPaused = Number(pausedCount);
  const pausedGroups = rest.slice(0, numPaused);
  const groupGenerationCount = Number(rest[numPaused] || 0);
  const groupGenerations = [];
  for (let i = 0; i < groupGenerationCount; i += 1) {
    const offset = numPaused + 1 + (i * 2);
    groupGenerations.push([rest[offset], Number(rest[offset + 1])]);
  }
  const groupCountOffset = numPaused + 1 + (groupGenerationCount * 2);
  const groupCount = Number(rest[groupCountOffset] || 0);
  const groups = [];
  for (let i = 0; i < groupCount; i += 1) {
    const offset = groupCountOffset + 1 + (i * 3);
    groups.push([rest[offset], Number(rest[offset + 1]), Number(rest[offset + 2])]);
  }
  return {
    now: Number(now),
    total: Number(total),
    generation: Number(generation),
    startedAt: Number(startedAt),
    paused: Number(paused) === 1,
    reportedTo: Number(reportedTo),
    reportReady: Number(reportReady) === 1,
    reportEndSlot: Number(reportEndSlot),
    pausedGroups,
    groupGenerations,
    groups
  };
}

module.exports = { createRedisBackend, METER_SCRIPT };
