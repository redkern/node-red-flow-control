# Changelog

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

First implementation of the full specification (docs/spec.md), on `@redkern/node-red-kit` 1.2.0. Published as a GitHub Release tarball only; npm gets 1.0.0.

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
