'use strict';

const kit = require('@redkern/node-red-kit');
const { createRegistry, CONTENT_TYPE } = require('./metrics.js');

const DOMAIN = 'flowctl';
const SETTINGS_TYPE = 'redkern-flowctl-config';
const INTERNAL_PORT = 9556;
const palettes = new WeakMap();

function hasMetricsToken(RED) {
  const fromEnv = kit.readEnv('REDKERN_FLOWCTL_METRICS_TOKEN');
  if (typeof fromEnv === 'string' && fromEnv.trim() !== '') return true;
  const fromSettings = RED.settings?.redkernFlowctlConfigMetricsToken;
  return typeof fromSettings === 'string' && fromSettings.trim() !== '';
}

function badRequest(message, code = 'BAD_REQUEST') {
  return new kit.PublicError(400, message, { code });
}

async function settle(promise, ms) {
  try {
    return await kit.withTimeout(promise, ms);
  } catch (error) {
    return { error: error?.code || 'ERROR' };
  }
}

/** One palette context per RED runtime (KIT-ARCH-2). */
function initializePalette(RED) {
  const existing = palettes.get(RED);
  if (existing) return existing;
  const registry = createRegistry();
  const tokenListener = hasMetricsToken(RED);
  const rk = kit.init(RED, {
    domain: DOMAIN,
    settingsType: SETTINGS_TYPE,
    metrics: { contentType: CONTENT_TYPE, metrics: async () => registry.render() },
    ...(tokenListener ? {
      secrets: { metrics: { required: true } },
      internalServer: {
        port: INTERNAL_PORT,
        routes: [{
          method: 'GET',
          path: '/metrics',
          auth: { token: 'metrics' },
          handler: async (_request, response) => response.text(registry.render(), CONTENT_TYPE)
        }]
      }
    } : {})
  });

  const routes = [];
  const log = rk.plugin({ id: 'routes' }).log;

  function audit(request, action, details) {
    // FLC-CTL-1: who, what, when. kit 1.2.0 route facade does not expose req.user, so the
    // identity is the permission that let the call through; see docs/spec.md, open questions.
    const who = request.user?.username || `admin(${rk.names.permWrite})`;
    log.warn(`audit ${new Date().toISOString()} user=${who} action=${action} ${JSON.stringify(details)}`, { key: `AUDIT_${action}_${Date.now()}` });
  }

  function byName(entries, name, kinds) {
    return [...entries.values()].filter((entry) => entry.name === name && (!kinds || kinds.includes(entry.kind)));
  }

  routes.push(rk.createRouteRegistry({
    method: 'GET',
    path: '/limiters',
    permission: rk.names.permRead,
    handler: async (_request, response, entries) => {
      const limiters = await Promise.all([...entries.values()].map((entry) => settle(entry.describe(), 2000)));
      response.json({ instance: kit.instanceId(), limiters });
    }
  }));
  routes.push(rk.createRouteRegistry({
    method: 'GET',
    path: '/key',
    permission: rk.names.permRead,
    handler: async (request, response, entries) => {
      const { name, key } = request.query || {};
      if (typeof name !== 'string' || !name) throw badRequest('name is required');
      const matches = byName(entries, name).filter((entry) => typeof entry.inspect === 'function');
      if (!matches.length) throw new kit.PublicError(404, 'No limiter with this name on this instance', { code: 'NOT_FOUND' });
      const seen = new Set();
      const results = [];
      for (const entry of matches) {
        const signature = `${entry.kind}:${entry.configId}`;
        if (seen.has(signature)) continue;
        seen.add(signature);
        results.push(await settle(entry.inspect(typeof key === 'string' ? key : ''), 2000));
      }
      response.json({ name, key: key || null, results });
    }
  }));
  routes.push(rk.createRouteRegistry({
    method: 'POST',
    path: '/reset-key',
    permission: rk.names.permWrite,
    handler: async (request, response, entries) => {
      const { name, key } = request.body || {};
      if (typeof name !== 'string' || !name || typeof key !== 'string' || !key) throw badRequest('name and key are required');
      const matches = byName(entries, name, ['dedupe', 'limit']);
      if (!matches.length) throw new kit.PublicError(404, 'No dedupe or limit node with this name', { code: 'NOT_FOUND' });
      let removed = 0;
      const done = new Set();
      for (const entry of matches) {
        const signature = `${entry.kind}:${entry.configId}`;
        if (done.has(signature)) continue;
        done.add(signature);
        removed += await entry.reset(key);
      }
      audit(request, 'reset-key', { name, key, removed });
      response.json({ name, key, removed });
    }
  }));
  routes.push(rk.createRouteRegistry({
    method: 'POST',
    path: '/release-lease',
    permission: rk.names.permWrite,
    handler: async (request, response, entries) => {
      const { name, holder } = request.body || {};
      if (typeof name !== 'string' || !name || typeof holder !== 'string' || !holder) throw badRequest('name and holder are required');
      const matches = byName(entries, name, ['acquire']);
      if (!matches.length) throw new kit.PublicError(404, 'No acquire node with this name', { code: 'NOT_FOUND' });
      const released = await matches[0].releaseLease(holder);
      audit(request, 'release-lease', { name, holder, released });
      response.json({ name, holder, released });
    }
  }));

  const palette = {
    rk,
    registry,
    tokenListener,
    /** Adds a node to every admin route registry; returns the remover. */
    addEntry(id, entry) {
      for (const route of routes) route.add(id, entry);
      return () => {
        for (const route of routes) route.remove(id);
        registry.removeNode(id);
      };
    }
  };
  palettes.set(RED, palette);
  return palette;
}

module.exports = { initializePalette, DOMAIN, SETTINGS_TYPE, INTERNAL_PORT };
