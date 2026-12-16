# Release readiness

## Automated gates

The current `.github/workflows/ci.yml` is a test workflow, not a publish workflow. A green run is necessary but does
not authorize an npm publication.

Before promoting a release candidate:

- Pass the CI matrix on Node.js 22/24/26 and Node-RED 4.1/5, including standalone Redis and Redis Cluster tests.
- Pass the 10-minute load job, `npm run verify:requirements`, `npm run check:pack`, `npm run check:editor`, and
  `npx --yes node-red-dev validate`.
- Confirm FLC-UI-5 navigation in the Node-RED editor: linked-node badges and dialog links navigate across tabs while
  preserving edits; core link call, link in, and link out behavior matches `docs/spec.md`.
- Confirm FLC-MET-2 exports `redkern_flowctl_semaphore_capacity` and the PrometheusRule alerts when usage reaches
  capacity for five minutes.
- Run `npm audit --omit=dev --audit-level=high`.

On 2026-12-16 the user reported that the manual editor checks passed. The FLC-MET-2 unit test verified exported
capacity and usage; `promtool test rules` verified the checked-in saturation rule remains pending before five minutes,
fires after five minutes, and clears when usage drops. This rule test does not verify alert delivery in a production
Prometheus deployment.

On 2026-12-16, a local 600-second standalone Redis load test completed with zero errors and 0.233% allowed-count
deviation, but failed its 25 ms p99 gate at 147.51 ms using Docker Desktop port forwarding. A separate 30-second
Node.js 22/Redis 7.4 loopback diagnostic also failed at 54.7 ms p99; it is not a 10-minute acceptance run. These local
failures do not establish the result of the required CI load job on the final commit. A manually dispatched CI run on
the committed 0.2.0 `main` revision `f99333ff` passed its 600-second load job with Redis-operation p99 of 0.41 ms,
zero errors, and 6,001 allowed against 6,002 expected. Its CI matrix and Redis Cluster job also passed. The test code
and dependency versions match the local load test, but this run does not validate the uncommitted 1.0.0 changes.
Run: https://github.com/redkern/node-red-flow-control/actions/runs/49835915990

## Multi-instance acceptance

Do not promote to 1.0.0 until FLC-NFR-2 is measured with at least three independent Node-RED runtime instances
sharing Redis in the same AZ. An instance may be a separate process or container; Kubernetes is not required, and
instances may run side by side on one host or across multiple hosts.

- Sustain 1,000 messages/second per instance for dedupe, limit, and acquire decisions for at least 10 minutes.
- Measure each Redis request through its response; p99 must be at most 25 ms. Measure acquire and release separately.
- The multi-runtime acceptance runner reports the Redis client-operation p99 separately from Flow Control decision
  and full HTTP p99. Its test flow enables high-resolution timing around each Redis request; use only the Redis
  request measurement for the 25 ms criterion. This client-operation measurement includes client-side scheduling,
  not just network latency or Redis server execution time.
- Verify offered, sent, and completed rates, decisions, errors, timeouts, and skipped requests; a pass requires the
  target completed rate without unexplained drops, errors, or incorrect decisions. Check each runtime individually:
  the runner records missed scheduling slots separately from requests skipped at the per-runtime concurrency limit.
- Configure the acceptance limit and release nodes to fail closed when Redis is unavailable; a fail-open decision is
  not a valid Redis performance sample.
- Record the tested versions, AZ, instance count and placement, Redis topology, workload, and latency results.

Corrected 10-second fail-closed diagnostic results are recorded in
[`scripts/multi-runtime-acceptance-failclosed-preflight.json`](scripts/multi-runtime-acceptance-failclosed-preflight.json).
The 500 and 1,000 msg/s/runtime preflights passed their short-run gates; 1,250 failed Redis-request p99 and skipped
request criteria, and 1,500 also had limit errors. At 1,250, Node-RED processes approached one CPU core while Redis CPU
remained low. However, the matched three-runtime HTTP-only baseline also had high latency and more than 1% total
skips, with substantial per-runtime variance. The current evidence does not isolate Flow Control, Redis, host/runtime,
or generator scheduling as the sole bottleneck. A native CPU profile showed V8 property lookup misses, garbage
collection, and libuv event polling, but did not identify a source-level JavaScript hot function. A follow-up 10-second
test used three separate generator processes, one per runtime, to reduce single-generator event-loop pressure: each
generator's event-loop p99 was 11-13 ms, yet Redis-request p99 remained 34.9-41.1 ms. This rules out the single
generator event loop as the sole cause. In a repeat with CPU sampled during the load, the three Node-RED processes
used 95-100% CPU each while the 8-CPU host averaged 63% idle and 2.76% steal; cgroup CPU throttling remained zero.
Redis-request p99 was still 28.6-36.2 ms with generator event-loop p99 near 13.6 ms. This points to per-runtime CPU
pressure, with transient hypervisor scheduling as a possible contributor, but does not establish one exclusive
cause. A reversible CPU-affinity diagnostic pinned the three Node-RED main threads to separate low-steal cores:
dedupe-only p99 fell to 7.5-18.9 ms at 1,250 msg/s/runtime, but at the target 2,000 rate Redis-request p99 was
50.8-52.4 ms, with concurrency-cap drops and timeouts. The temporary affinities were restored afterward. This
suggests scheduling placement contributes at the lower rate, but neither pinning nor the current VM meets the
target. A one-runtime experiment also raised the dedupe node's in-flight concurrency from 64 to 128; at 2,000 it
performed worse (Redis-request p99 59.2 ms, 4,116 concurrency-cap drops, 68 timeouts), so that change was rolled
back. The latest all-phase private-network preflight passed at 1,000 msg/s/runtime with Redis-operation p99 of
4.61-21.14 ms. Two 2,000 msg/s/runtime attempts failed dedupe, limit, and acquire with Redis-operation p99 of
71-105 ms and request drops/timeouts; release alone remained below 9 ms. The first official 10-minute-per-phase run at
the new 1,000 msg/s/runtime target met every per-runtime Redis p99 (6.59-12.20 ms) and skip-rate gate (under 0.03%),
but failed the strict zero-error gate: 12 `ECONNRESET` errors occurred in limit/acquire, and 11 of 10,000 release
responses ended without an HTTP status. A second official repeat also met the Redis p99 and skip-rate gates
(phase p99: 7.05/6.53/8.32/8.03 ms; maximum per-runtime decision-phase p99: 9.44 ms), but failed with 22
`ECONNRESET` errors. A third official run captured 33 reset samples; all 33 had `reusedSocket: true`, and 14 release
resets occurred within the first 4 ms of the release batch. The Node-RED endpoints advertised `Keep-Alive:
timeout=5`; this identifies stale pooled HTTP keep-alive sockets in the generator as the likely cause. The generator's
HTTP agent now retires free sockets after 3 seconds, before the server timeout. The fourth official run with that
setting passed the strict gate: phase Redis-operation p99 was 7.02/7.39/9.14/7.75 ms, worst per-runtime p99 was
10.48 ms, skip rates were 0.028%/0.018%/0.017%, and all request errors were zero, including all 10,000 releases.
The 600-second-per-phase requirement and zero-error gate remain enforced; the runner also rejects shorter diagnostic
phases as acceptance. A separate 10-second probe is not acceptance. Its 17-slot semaphore shortfall was consistent
with outstanding holders from previous failed release responses; those holders expired, and the successful run
acquired and released all 10,000 leases. Test dedupe keys have a 24-hour TTL and expire automatically. Do not lower
the 25 ms threshold or treat the earlier failed runs as release approval.
During the earlier 2,000-rate Redis repeat, Redis server
`EVALSHA` execution averaged 10.36 µs across 96,492 calls, Redis's cumulative `EVALSHA` latency-histogram p99 bucket
was at most 66 µs, and `SLOWLOG` was empty. The large client-operation tail is therefore outside Redis Lua execution
and includes runtime/client scheduling, queueing, and network time; it does not mean Redis spent 70-110 ms executing
each command. The workstation's standalone 120-second load test failed twice at 203.9-235.6 ms client-operation p99;
the isolated repeat was on a shared 8-CPU host with a 60.22 load average, so it is not representative of the private
Redis path. An OCPU-only resize was not performed: the current 8-OCPU host had substantial idle capacity, while each
runtime's event loop saturated about one core; adding cores would not increase single-core throughput. These
diagnostics are not the required 10-minute acceptance; do not lower the 25 ms threshold or treat them as release
approval. The release throughput target is 1,000 msg/s per runtime; historical 2,000 msg/s results above remain
diagnostic evidence, not the current release criterion.

The local load test and the CI load job are useful regression checks, but neither substitutes for this same-AZ,
multi-instance acceptance run. Kubernetes or HPA deployment checks are additional integration coverage when the
target deployment uses them, not prerequisites for this package's Redis coordination acceptance.

## npm publication

The tag- and version-checked `.github/workflows/release.yml` reuses the full CI workflow, then audits production
dependencies, verifies package metadata, smoke-installs the tarball, publishes with npm provenance from GitHub
Actions, and creates the GitHub release. The first publication uses the bootstrap token; later publications use npm
Trusted Publishing through OIDC. It rejects prerelease versions. Pushing a matching stable tag publishes
automatically. Do not create a 1.0.0-or-later tag until the manual editor check and multi-instance acceptance above are
complete.

The initial `0.1.0` bootstrap release uses the `bootstrap` dist-tag solely to register the package so npm Trusted
Publishing can be configured. npm also creates `latest` on a package's first publish, even when publishing with
`--tag bootstrap`; attempts to remove `latest` currently fail with `400 Dist-tag request rejected`. The next release,
0.2.0, publishes with `--tag latest` and advances it from 0.1.0. The bootstrap version remains available as
`@bootstrap`.

The already-published `0.1.0` bootstrap used `NPM_BOOTSTRAP_TOKEN`. Before the 0.2.0 publication, configure npm
Trusted Publishing for GitHub Actions (`redkern/node-red-flow-control`, `release.yml`, environment `npm`) with direct
`npm publish` allowed. The release workflow intentionally does not read the bootstrap secret and publishes only via
OIDC; it must fail rather than fall back to a token. After OIDC publication is verified, remove the GitHub secret and
revoke the old npm token. Do not add required reviewers to the `npm` environment.
Do not publish from a workstation.

## Verify the npm-to-GitHub link

After publication, verify the registry metadata and provenance before considering the release complete:

1. `npm view @redkern/node-red-flow-control@X.Y.Z version repository.url dist.tarball dist.integrity` must show
   version `X.Y.Z` and `git+https://github.com/redkern/node-red-flow-control.git`.
2. In a clean temporary directory, install that exact version and run `npm audit signatures`:
   ```sh
   verify_dir="$(mktemp -d)"
   npm install --prefix "$verify_dir" --ignore-scripts --no-audit --no-fund @redkern/node-red-flow-control@X.Y.Z
   npm --prefix "$verify_dir" audit signatures
   ```
   The package must have a verified provenance attestation.
3. On the npm package page, confirm provenance names `redkern/node-red-flow-control`,
   `.github/workflows/release.yml`, and the commit for tag `vX.Y.Z`.

The bootstrap release verifies the GitHub Actions source and provenance, but does not exercise tokenless OIDC
publishing. Verify OIDC provenance after the 0.2.0 publication.
