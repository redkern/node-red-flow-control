'use strict';

/**
 * FLC-MET-1: Prometheus text 0.0.4 registry of the palette. Entity keys never become
 * labels: only node id and a closed set of results.
 */

const CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';
const BUCKETS = Object.freeze([0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60]);

const DEFINITIONS = Object.freeze({
  redkern_flowctl_dedupe_total: { type: 'counter', help: 'Dedupe decisions by result (new, duplicate, degraded, error).' },
  redkern_flowctl_commit_total: { type: 'counter', help: 'Commit actions by result (done, release, conflict, skipped, error).' },
  redkern_flowctl_limit_total: { type: 'counter', help: 'Limit decisions by result (allowed, limited, delayed, degraded, error).' },
  redkern_flowctl_limit_delay_seconds: { type: 'histogram', help: 'Time a message was held by a limit node in delay mode.' },
  redkern_flowctl_semaphore_in_use: { type: 'gauge', help: 'Semaphore slots in use across the cluster, last seen by this pod.' },
  redkern_flowctl_semaphore_capacity: { type: 'gauge', help: 'Configured maximum number of semaphore slots.' },
  redkern_flowctl_semaphore_wait_seconds: { type: 'histogram', help: 'Time spent waiting for a semaphore slot.' },
  redkern_flowctl_semaphore_lost_lease_total: { type: 'counter', help: 'Leases that had expired before release or renewal.' },
  redkern_flowctl_retry_total: { type: 'counter', help: 'Retry node results (scheduled, retry, dlq, error).' },
  redkern_flowctl_retry_pending: { type: 'gauge', help: 'Messages waiting in the retry queue across the cluster.' },
  redkern_flowctl_meter_rate: { type: 'gauge', help: 'Cluster-wide messages per second in the last complete meter window.' },
  redkern_flowctl_redis_errors_total: { type: 'counter', help: 'Redis failures seen by flow-control nodes.' }
});

function escapeLabel(value) {
  return String(value).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function labelText(labels) {
  const entries = Object.entries(labels);
  if (!entries.length) return '';
  return `{${entries.map(([key, value]) => `${key}="${escapeLabel(value)}"`).join(',')}}`;
}

function createRegistry() {
  /** @type {Map<string, Map<string, any>>} */
  const series = new Map(Object.keys(DEFINITIONS).map((name) => [name, new Map()]));

  function entry(name, labels) {
    const map = series.get(name);
    if (!map) throw new TypeError(`Unknown metric ${name}`);
    const key = labelText(labels);
    let value = map.get(key);
    if (!value) {
      value = DEFINITIONS[name].type === 'histogram'
        ? { labels, buckets: BUCKETS.map(() => 0), sum: 0, count: 0 }
        : { labels, value: 0 };
      map.set(key, value);
    }
    return value;
  }

  return {
    inc(name, labels, by = 1) { entry(name, labels).value += by; },
    set(name, labels, value) { entry(name, labels).value = value; },
    observe(name, labels, seconds) {
      const item = entry(name, labels);
      item.sum += seconds;
      item.count += 1;
      BUCKETS.forEach((bound, index) => { if (seconds <= bound) item.buckets[index] += 1; });
    },
    /** Drops the series of a removed node so a redeploy does not leave stale gauges. */
    removeNode(nodeId) {
      for (const map of series.values()) {
        for (const [key, value] of map) if (value.labels.node === nodeId) map.delete(key);
      }
    },
    render() {
      const lines = [];
      for (const [name, definition] of Object.entries(DEFINITIONS)) {
        lines.push(`# HELP ${name} ${definition.help}`, `# TYPE ${name} ${definition.type}`);
        for (const item of series.get(name).values()) {
          if (definition.type !== 'histogram') {
            lines.push(`${name}${labelText(item.labels)} ${item.value}`);
            continue;
          }
          BUCKETS.forEach((bound, index) => {
            lines.push(`${name}_bucket${labelText({ ...item.labels, le: String(bound) })} ${item.buckets[index]}`);
          });
          lines.push(`${name}_bucket${labelText({ ...item.labels, le: '+Inf' })} ${item.count}`);
          lines.push(`${name}_sum${labelText(item.labels)} ${item.sum}`);
          lines.push(`${name}_count${labelText(item.labels)} ${item.count}`);
        }
      }
      return `${lines.join('\n')}\n`;
    }
  };
}

module.exports = { createRegistry, CONTENT_TYPE, DEFINITIONS };
