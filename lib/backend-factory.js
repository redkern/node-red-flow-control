'use strict';

// Keyed by the RED object of one runtime, so two runtimes in one process stay apart (KIT-ARCH-1).
const factories = new WeakMap();

function setBackendFactory(RED, factory) {
  if (factory === undefined) factories.delete(RED);
  else factories.set(RED, factory);
}

function getBackendFactory(RED) {
  return factories.get(RED);
}

module.exports = { setBackendFactory, getBackendFactory };
