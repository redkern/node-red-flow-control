'use strict';

const Redis = require('ioredis');
const { createRedisClient } = require('@redkern/node-red-kit/redis');
const { createRedisBackend } = require('../backend.js');
const { getBackendFactory } = require('../backend-factory.js');
const { checkPrefix } = require('../keys.js');

function parseNodes(value) {
  let nodes;
  try { nodes = JSON.parse(value); } catch {
    throw Object.assign(new Error('Redis Cluster nodes must be a JSON array of { host, port }'), { code: 'CONFIG_INVALID', name: 'ConfigError' });
  }
  if (!Array.isArray(nodes) || nodes.length === 0 || nodes.some((node) => !node || typeof node.host !== 'string' || !node.host.trim()
    || !Number.isInteger(node.port) || node.port < 1 || node.port > 65535)) {
    throw Object.assign(new Error('Redis Cluster nodes must contain valid hosts and ports'), { code: 'CONFIG_INVALID', name: 'ConfigError' });
  }
  return nodes.map(({ host, port }) => ({ host: host.trim(), port }));
}

/** FLC-CFG-1: shared-role Redis client of kit, prefix of keys, default policy without Redis. */
function registerConfig(RED, palette) {
  const { rk } = palette;

  function FlowctlConfig(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = rk.bind(node);
    const parsed = k.configure(config, {
      redisMode: { type: 'enum', values: ['standalone', 'cluster'], default: 'standalone' },
      redisHost: { type: 'str', default: '' },
      redisPort: { type: 'int', default: 6379, min: 1, max: 65535 },
      redisNodes: { type: 'str', default: '' },
      redisDb: { type: 'int', default: 0, min: 0 },
      redisTls: { type: 'bool', default: false },
      keyPrefix: { type: 'str', default: 'redkern:flc', min: 1, max: 100 },
      commandTimeoutMs: { type: 'int', default: 250, min: 10, max: 60000 },
      connectTimeoutMs: { type: 'int', default: 10000, min: 100, max: 120000 },
      onRedisDown: { type: 'enum', values: ['kind', 'fail-open', 'fail-closed'], default: 'kind' }
    });
    const options = parsed.ok ? parsed.value : {};
    let backend;
    let prefix = 'redkern:flc';
    let configError = parsed.ok ? null : 'Redis configuration is invalid';
    if (parsed.ok) {
      try { prefix = checkPrefix(options.keyPrefix); } catch (error) {
        configError = error.message;
        k.log.error(error, { key: error.code });
      }
    }

    node.flowctl = Object.freeze({
      id: node.id,
      configError,
      label: () => config.name || (options.redisMode === 'cluster' ? 'cluster' : `${options.redisHost}:${options.redisPort}`),
      prefix,
      commandTimeoutMs: options.commandTimeoutMs || 250,
      onRedisDown: options.onRedisDown || 'kind',
      backend: () => backend,
      /** Lease renewals of this config, shared by acquire and release nodes (FLC-SEM-3). */
      leases: new Map()
    });

    k.onClose(() => {
      for (const lease of node.flowctl.leases.values()) lease.stop();
      node.flowctl.leases.clear();
      backend = undefined;
    });

    const factory = getBackendFactory(RED);
    k.onStart(async (attempt) => {
      if (configError) throw Object.assign(new Error(configError), { code: 'CONFIG_INVALID', name: 'ConfigError' });
      if (factory) {
        backend = factory(node);
        return;
      }
      if (options.redisMode === 'standalone' && !options.redisHost) {
        throw Object.assign(new Error('Redis host is required'), { code: 'CONFIG_INVALID', name: 'ConfigError' });
      }
      const username = k.readSecret('username');
      const password = k.readSecret('password');
      const handle = createRedisClient({
        ioredis: Redis,
        domain: 'flowctl',
        configId: String(node.id).replace(/[^A-Za-z0-9_-]/g, '_').padEnd(8, '_'),
        role: 'shared',
        mode: options.redisMode,
        ...(options.redisMode === 'standalone'
          ? { host: options.redisHost, port: options.redisPort, db: options.redisDb }
          : { nodes: parseNodes(options.redisNodes) }),
        ...(options.redisTls ? { tls: {} } : {}),
        ...(username ? { username } : {}),
        ...(password ? { password } : {}),
        connectTimeout: options.connectTimeoutMs,
        commandTimeout: options.commandTimeoutMs,
        logger: k.log
      });
      attempt.onClose(() => {
        backend = undefined;
        return handle.close();
      }, { force: () => handle.force() });
      await handle.connect();
      backend = createRedisBackend(handle.client);
      k.status('ok', palette.t ? palette.t('connected') : 'connected');
    }, { startAlertMs: 30000 });
  }

  RED.nodes.registerType('redkern-flowctl-config', FlowctlConfig, {
    credentials: { username: { type: 'text' }, password: { type: 'password' } }
  });
}

/** Resolves the config node of a flow-control node; null makes the node report "not configured". */
function configOf(RED, id) {
  const configNode = id ? RED.nodes.getNode(id) : null;
  return configNode && configNode.flowctl ? configNode.flowctl : null;
}

module.exports = { registerConfig, configOf, parseNodes };
