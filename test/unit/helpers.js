'use strict';

const helper = require('node-red-node-test-helper');
const flowctl = require('../../nodes/flowctl.js');
const catchNode = require('@node-red/nodes/core/common/25-catch.js');
const { install, uninstall, createFakeBackend } = require('../../testing.js');

helper.init(require.resolve('node-red'));

const CONFIG = { id: 'cfg1', type: 'redkern-flowctl-config', name: 'test', redisHost: 'localhost', keyPrefix: 'redkern:flc' };

/**
 * Loads flows on a runtime whose config nodes use one shared fake backend,
 * the same way several pods share one Redis.
 */
async function load(flow, { backend = createFakeBackend(), credentials } = {}) {
  let RED;
  const wrapped = function (red) {
    RED = red;
    install(red, { backend });
    return flowctl(red);
  };
  const tab = { id: 'f1', type: 'tab', label: 'test' };
  const nodes = [CONFIG, ...flow].map((item) => (item.type === 'tab' || item.z ? item : { ...item, z: 'f1' }));
  await helper.load([catchNode, wrapped], [tab, ...nodes], credentials || {});
  await waitFor(() => RED.nodes.getNode('cfg1')?.flowctl?.backend());
  return { RED, backend, helper, unload: async () => { uninstall(RED); await helper.unload(); } };
}

function waitFor(predicate, timeoutMs = 3000, stepMs = 5) {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const tick = () => {
      let value;
      try { value = predicate(); } catch (error) { value = false; void error; }
      if (value) return resolve(value);
      if (Date.now() > deadline) return reject(new Error('waitFor timed out'));
      setTimeout(tick, stepMs);
    };
    tick();
  });
}

/** Collects messages arriving at helper nodes by id. */
function collect(ids) {
  const out = Object.fromEntries(ids.map((id) => [id, []]));
  for (const id of ids) helper.getNode(id).on('input', (msg) => out[id].push(msg));
  return out;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = { helper, load, waitFor, collect, sleep, CONFIG, createFakeBackend };
