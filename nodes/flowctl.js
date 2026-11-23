'use strict';

const { initializePalette } = require('../lib/palette.js');
const { createTranslator } = require('../lib/i18n.js');
const { registerConfig } = require('../lib/nodes/config.js');
const { registerDedupe } = require('../lib/nodes/dedupe.js');
const { registerLimit } = require('../lib/nodes/limit.js');
const { registerSemaphore } = require('../lib/nodes/semaphore.js');
const { registerRetry } = require('../lib/nodes/retry.js');
const { registerMeter } = require('../lib/nodes/meter.js');

module.exports = function registerFlowControl(RED) {
  const palette = initializePalette(RED);
  palette.t = createTranslator(RED);
  registerConfig(RED, palette);
  registerDedupe(RED, palette);
  registerLimit(RED, palette);
  registerSemaphore(RED, palette);
  registerRetry(RED, palette);
  registerMeter(RED, palette);
};
