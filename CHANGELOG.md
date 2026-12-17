# Changelog

## Unreleased

## 1.0.5 - 2026-12-17

- Remove the Ukrainian editor catalog so the interface falls back to English.
- Include the meter window in sidebar statistics.

## 1.0.4 - 2026-12-17

- Use literal Node-RED palette colors and icon filenames so Flow Library renders the complete palette like other gateway nodes.

## 1.0.3 - 2026-12-17

- Register all Flow Control runtime nodes directly in the editor HTML so Node-RED Flow Library includes every type and its configured colour.

## 1.0.2 - 2026-12-17

- Restore the standard single module entry in `package.json` so Node-RED Flow Library lists the registered node types instead of one repeated config name.

## 1.0.1 - 2026-12-16

- Register every Flow Control node type explicitly in `package.json` so the Node-RED Flow Library catalog lists the complete palette.

## 1.0.0 - 2026-12-16

- Release the Flow Control palette for Redis-backed deduplication, rate limiting, semaphores, retries and message-rate reporting.
- Preserve linked-node navigation and show native badge tooltips in the Node-RED editor.
- Define multi-runtime acceptance at 1,000 messages per second per instance with Redis-operation p99 at most 25 ms.

## 0.2.0 - 2026-12-03

- Expand msg rate to a cluster-wide rolling window with `msg-speed`-compatible reports, topic-scoped controls, and one atomic Redis request per second per pod.

## 0.1.0 - 2026-12-02

Initial npm bootstrap publication from the 1.0.0 release candidate. Published with the `bootstrap` dist-tag to
register the package for Trusted Publishing setup; npm also assigned `latest` to 0.1.0. This is not the production
1.0.0 release.

## 1.0.0-rc.4 - 2026-11-26

- Require kit 1.3 for its bounded FIFO queue and shared abort listener, reducing overhead under queued load.
- Reject invalid Redis configuration rather than using a fallback key prefix or fail-open policy.
- In simple dedupe mode, release uses a token-checked delete so an expired owner cannot remove a newer claim.
- Alert on semaphore capacity actually being full for five minutes; expose its configured capacity as a metric.
- Exercise Node.js 26 in CI.
- Set the Redis-decision p99 acceptance threshold to 25 ms, based on the 22.45 ms local 10-minute run; same-AZ pod validation remains required.
- The core link out (link mode) gets the badge too: one target jumps on click, several show their count and a `flow | node` menu. Return mode has no badge, it goes back to the caller.

## 1.0.0-rc.3 - 2026-11-26

- Badge menus read `flow | node` with an icon for the kind (link call, link out, pair, shared state), grouped by flow.
- Editor texts added in this release fall back to English when the editor still has an older message catalog, so no raw `flowctl.*` keys show up.
- FLC-UI-5: jump between linked nodes like a link call. A link badge on the node jumps on click, or opens a menu when there are several. The core link call with a static target gets the same badge and jumps to its link in. A link in shows how many link calls and link outs lead to it and lists them by tab. Every node dialog lists the paired and shared-state nodes with a go-to arrow; the editor action `redkern-flowctl:reveal-linked` jumps from the selected node, goes on to the next one on repeat and returns to the start.

## 1.0.0-rc.2 - 2026-11-23

- FLC-LIM-1: the GCRA burst defaults to auto, `1 + ceil(50 ms / step)`, and to 1 when a slot is 1 s or longer. A fixed burst 1 lost every slot that no msg reached exactly on time: 1.1% at 10/s, about a third at 500/s. Flows saved with a number keep it; an empty field means auto. The editor shows the computed value.
- A cost above the burst or above the smallest window limit goes to catch with `FLC_COST_INVALID` instead of a kit argument error.
- Help and README: `rate × T + burst` bound for GCRA; hard provider limits go to the window algorithm.
- The load test uses the auto burst by default and fails fast when Redis is unreachable.

## 1.0.0-rc.1 - 2026-11-23

Release candidate for a month in dev on copies of production flows.

- Integration tests run on Redis Cluster too (3 masters, 3 replicas, `REDKERN_TEST_REDIS_CLUSTER`), including a forced failover of the master that owns the limiter slot.
- Acceptance load test passed for 10 minutes: global 10/s, 3 → 6 pods, 6001 allowed of 6002 expected with `burst: 2`, p99 added latency 0.8 ms. With `burst: 1` throughput falls 1.1% short; see docs/spec.md D17.
- The load test now offers exactly the target rate regardless of timer drift.
- The acquire status and `redkern_flowctl_semaphore_in_use` refresh from Redis every 5 s, so releases on other pods show up.
- CI: Redis Cluster job and a 10-minute load job on tags and manual runs.

## 1.0.0-beta.2 - 2026-11-23

First implementation of the full specification (docs/spec.md), on `@redkern/node-red-kit` 1.2.0. Published as a GitHub Release tarball; the later 0.1.0 npm bootstrap is not the production 1.0.0 release.

- Config node on the kit shared Redis client; key layout `redkern:flc:{limiter}:<kind>:<key>`; fail-open and fail-closed policies with defaults by node kind.
- dedupe and commit: `claim` (pending → done, CAS on token) and `simple` (`SET NX`) modes.
- rate limit: GCRA and up to four sliding windows, global or per key, cost from msg, drop, delay or error over the limit, `consume: false` for window checks.
- acquire and release: cluster-wide semaphore with fencing token, auto-renewed lease, local wait queue.
- retry: exponential full-jitter backoff in the kit delayed queue, survives restarts, `dlq` output with the last five errors.
- msg rate: per-window count across pods on Redis time, one report per window via `tickLock`, top-20 groups.
- Editor: icons, labels, pre-deploy checks, en-US and uk catalogs, help, "flow control" sidebar.
- Admin routes with audit lines, Prometheus metrics, Grafana dashboard and `PrometheusRule`.
- `testing` subpath with an in-memory backend.
- Not yet done for 1.0.0-rc.1: the 10-minute load test in CI and a month in dev on copies of production flows.
