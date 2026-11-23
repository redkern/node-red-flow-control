# Changelog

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
