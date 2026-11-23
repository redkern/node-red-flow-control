# @redkern/node-red-flow-control

Flow control for Node-RED that holds across every pod of a deployment. Idempotency, rate limit and frequency cap, semaphore, retry with a dead-letter output and message rate keep their state in Redis and change it only through atomic Lua scripts of [`@redkern/node-red-kit`](https://github.com/redkern/node-red-kit) `coord`. Ten messages a second stays ten on three pods or on six.

It replaces the core `delay` node in rate-limit mode, function nodes that count in `context`, and `setTimeout` retries: all of them work per process, so on HPA workers the limit multiplies by the pod count, a duplicate from another pod gets through and a pending retry is lost on restart.

![Example flow in the editor](https://raw.githubusercontent.com/redkern/node-red-flow-control/main/docs/editor.png)

## Requirements

- Node.js 22 or newer, Node-RED 4.1 to 5.x
- Redis 6.2 or newer, standalone or Cluster (TLS supported)
- `adminAuth` in `settings.js` for the sidebar and the admin routes

## Install

```sh
npm install @redkern/node-red-flow-control
```

Import **Menu → Import → Examples → @redkern/node-red-flow-control → flow-control basics** and set `REDIS_HOST`.

## Nodes

| Node | Outputs | What it does |
|---|---|---|
| flowctl config | | Redis connection (kit shared role), key prefix, default behaviour without Redis |
| dedupe | new, duplicate | Claims an idempotency key; a copy from any pod goes to `duplicate` |
| commit | none | Marks the claim `done`, or releases it so a redelivery runs again |
| rate limit | allowed, limited | GCRA rate with burst, or up to four sliding windows (frequency cap); global or per key |
| acquire | acquired, timeout | Takes a slot of a cluster-wide semaphore; lease with fencing token, auto-renewed |
| release | released | Returns the slot named in the msg |
| retry | retry, dlq | Exponential backoff with full jitter kept in a Redis queue; after the last attempt, `dlq` |
| msg rate | report, msg | Messages per window across all pods; one report per window from one pod |

Every node writes only `msg.redkern.flowctl` and never touches `msg.payload`:

```js
msg.redkern.flowctl = {
  dedupe: { name, key, token, state, reason },
  limit:  { name, key, allowed, remaining, retryAfterMs },
  lease:  { name, token, fence, expiresAt },
  retry:  { attempt, maxAttempts, nextAt, errors: [] },
  degraded: true // only when a decision was made without Redis
};
```

Nodes that share a **Limiter** name share state, for example two tabs under one limit. The name is the Redis Cluster hash tag: keys are `redkern:flc:{limiter}:<kind>:<key>`.

## Configuration

Host, port and credentials accept `${VAR}`. Command timeout defaults to 250 ms: a slower Redis counts as down.

**Redis down.** Each node either fails closed (msg to catch with `FLC_REDIS_DOWN`, red ring) or fails open (msg passes on the first output with `degraded: true`, yellow ring). Defaults by kind: dedupe, commit, acquire and retry fail closed; rate limit, release and msg rate fail open. The config node can change the default; a node setting wins. The msg cannot change it.

**Eviction.** A shared Redis with `volatile-lru` can evict TTL keys under memory pressure, and an evicted dedupe key is a missed duplicate. Use a separate Redis with `noeviction` for money operations, and watch `evicted_keys` next to the palette metrics (the dashboard has the panel).

**Switch.** `REDKERN_FLOWCTL_ENABLED=false` does not make the nodes transparent: every msg goes to catch with `FLC_DISABLED`, because a silently disabled dedupe would let duplicates through.

## Dedupe

Put dedupe right after the consumer and commit after the side effect. Put a commit with **release** after a catch node, so a failed event can run again.

The guarantee is "once in normal operation", not exactly-once: a pod that dies between claim and commit lets the next delivery through after **Pending TTL**. Set Pending TTL above the longest processing time and below Done TTL; the editor flags it otherwise. A commit whose token no longer matches changes nothing, logs a warning and counts `result="conflict"`.

## Rate limit and frequency cap

- **GCRA**: an even flow of N per second, minute, hour or day; in any interval T at most `rate × T + burst` messages pass. Leave **Burst** empty for auto: `1 + ceil(50 ms / step)` absorbs 50 ms of arrival jitter (2 at 10/s, 26 at 500/s), and slots of 1 s or longer get 1. A fixed `burst: 1` loses every slot no msg reaches exactly on time: about 1% at 10/s, about a third at 500/s (load test, docs/spec.md D17).
- **Hard provider limits** ("never more than N per T"): use **window**, which never lets more through, for N up to 1000.
- **window**: "no more than N in the last T" for N up to 1000. Up to four windows are checked and spent in one script, for example 1 per 4 h and 3 per 24 h. `retryAfterMs` is the time until the oldest entry of the tightest window leaves.
- **Over limit**: drop to `limited`, delay in this pod's memory (at most **Max wait** and **Max held**; held messages leave through `limited` with `reason: shutdown` on redeploy), or error to catch with `FLC_LIMITED`. For longer delays use `@redkern/node-red-jobs`.
- **Consume** off only checks the window; a second node with consume on spends after the expensive call succeeds.

Limits change only by deploy, which keeps them in Git and in review.

## Semaphore

`acquire` puts `{ name, token, fence, expiresAt }` in the msg. The lease renews every third of **Lease** while held, up to **Max hold**. With **Wait** above 0 the node retries with jittered backoff; the waiting queue is local to the pod and there is no fairness between pods. Always release after the work and after catch.

## Retry and DLQ

Wire `retry` back to the node that failed and `dlq` wherever dead letters go (a Redis stream, a Kafka topic): the palette never writes to other systems itself. The msg is stored as JSON: buffers survive, `req`, `res` and functions are dropped with a warning, a msg above **Max msg** goes straight to `dlq` with `reason: too_large`. Any pod with this node picks a due retry up; delivery is at-least-once.

**Retry on** lists codes and statuses (`timeout`, `ECONNRESET`, `429`, `5xx` by default) read from `msg.error.code` and `msg.statusCode`; the rest go to `dlq` with `reason: not_retryable`. A failure without a code or status counts as retryable. `Retry-After` and the `retryAfterMs` of a limit node win over backoff, up to the maximum delay.

## Msg rate

Each pod sums locally and writes once a second. Windows follow Redis time; the report `{ count, ratePerSec, window, from, to, groups }` comes about 1.5 s after the window ends, from one pod chosen by `tickLock`. Groups keep the top 20 and fold the rest into `other`.

## Sidebar and admin routes

The **flow control** sidebar lists every limiter of the instance with its rule and counters from all pods, refreshed every 5 s. **Inspect key** shows dedupe state, remaining limit or semaphore holders; buttons reset a key or release a lease. The routes behind it:

| Route | Permission |
|---|---|
| `GET /redkern/flowctl/limiters` | `redkern.flowctl.read` |
| `GET /redkern/flowctl/key?name=&key=` | `redkern.flowctl.read` |
| `POST /redkern/flowctl/reset-key` `{ name, key }` | `redkern.flowctl.write` |
| `POST /redkern/flowctl/release-lease` `{ name, holder }` | `redkern.flowctl.write` |

Every write is logged as an audit line with action, key and time.

## Metrics

With the prometheus palette the metrics join its `/metrics`. Without it, set `REDKERN_FLOWCTL_METRICS_TOKEN` and scrape `:9556/redkern/flowctl/metrics` (port from `REDKERN_FLOWCTL_INTERNAL_PORT`) with that bearer token.

`redkern_flowctl_dedupe_total{node,result}`, `redkern_flowctl_commit_total{node,result}`, `redkern_flowctl_limit_total{node,result}`, `redkern_flowctl_limit_delay_seconds{node}`, `redkern_flowctl_semaphore_in_use{node}`, `redkern_flowctl_semaphore_wait_seconds{node}`, `redkern_flowctl_semaphore_lost_lease_total{node}`, `redkern_flowctl_retry_total{node,result}`, `redkern_flowctl_retry_pending{node}`, `redkern_flowctl_meter_rate{node}`, `redkern_flowctl_redis_errors_total{node}`. Entity keys never become labels.

`observability/` has a Grafana dashboard and a `PrometheusRule`.

## Testing flows

```js
const { install } = require('@redkern/node-red-flow-control/testing');
// inside the palette loader of node-red-node-test-helper:
install(RED); // every flowctl config node now uses an in-memory backend
```

The fake runs on kit's in-memory `coord`, so flows with these nodes run in CI without Redis. `backend.setDown(true)` simulates an outage.

## Migration

There is no older production node to migrate from: replace `delay` rate limits, function-node counters and `setTimeout` retries by hand. Checklist: pick a limiter name per shared limit; move each limit into a node config (it leaves `context`); add commit and release nodes; set Redis-down behaviour per node; check the dashboard after deploy.

## Development

```sh
npm test                                              # unit tests on the fake backend
REDKERN_TEST_REDIS=127.0.0.1:6379 npm run test:integration
REDKERN_TEST_REDIS=127.0.0.1:6379 LOAD_DURATION_S=600 npm run test:load
npm run verify:requirements && npm run check:pack && npm run check:editor
```

The specification is [`docs/spec.md`](docs/spec.md); section 11 lists implementation decisions.

## Security and support

Report vulnerabilities through GitHub Private Vulnerability Reporting or to security@redkern.com. For general support use GitHub issues or support@redkern.com.

## License

Apache-2.0
