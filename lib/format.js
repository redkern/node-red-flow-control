'use strict';

const UNITS = Object.freeze({ s: 1000, min: 60000, h: 3600000, d: 86400000 });
const UNIT_LABEL = Object.freeze({ s: 's', min: 'min', h: 'h', d: 'd' });

function periodMs(count, unit) {
  const factor = UNITS[unit];
  if (!factor) throw Object.assign(new Error(`Unknown period unit ${unit}`), { code: 'FLC_CONFIG_INVALID' });
  return count * factor;
}

/** FLC-UI-4: big numbers shortened: 1.2k, 3.4M. */
function short(value) {
  const n = Number(value) || 0;
  const abs = Math.abs(n);
  if (abs >= 1e9) return `${trim(n / 1e9)}G`;
  if (abs >= 1e6) return `${trim(n / 1e6)}M`;
  if (abs >= 1e3) return `${trim(n / 1e3)}k`;
  if (abs >= 10 || Number.isInteger(n)) return String(Math.round(n));
  return trim(n);
}

function trim(n) {
  const fixed = Math.abs(n) >= 100 ? n.toFixed(0) : n.toFixed(1);
  return fixed.replace(/\.0$/, '');
}

function percent(part, total) {
  if (!total) return '0%';
  const value = (part / total) * 100;
  if (value > 0 && value < 0.1) return '<0.1%';
  return `${value >= 10 ? Math.round(value) : value.toFixed(1).replace(/\.0$/, '')}%`;
}

function duration(ms) {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  if (ms < 60000) return `${Math.round(ms / 1000)} s`;
  if (ms < 3600000) return `${Math.round(ms / 60000)} min`;
  if (ms < 86400000) return `${trim(ms / 3600000)} h`;
  return `${trim(ms / 86400000)} d`;
}

const JITTER_TOLERANCE_MS = 50;

/**
 * FLC-LIM-1: automatic GCRA burst. Burst N lets a msg arrive up to (N - 1) steps late
 * without losing its slot, so the burst covers 50 ms of arrival jitter. Steps of 1 s and
 * longer get burst 1: there the jitter is negligible and an extra slot would be a real
 * overshoot (2 per hour instead of 1).
 */
function autoBurst(rate, periodMs) {
  const step = periodMs / rate;
  if (step >= 1000) return 1;
  return 1 + Math.ceil(JITTER_TOLERANCE_MS / step);
}

module.exports = { autoBurst, JITTER_TOLERANCE_MS, UNITS, UNIT_LABEL, periodMs, short, percent, duration };
