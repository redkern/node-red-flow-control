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

## Staging acceptance

Do not promote to 1.0.0 until FLC-NFR-2 is measured with Node-RED pods and their shared Redis in the same AZ:

- Sustain 2,000 messages/second per pod for dedupe, limit, and acquire decisions.
- Measure from the Redis request through its response; p99 must be at most 25 ms.
- Record the tested versions, AZ, pod count, Redis topology, workload, and latency results.

The local load test and the CI load job are useful regression checks, but neither substitutes for this same-AZ
acceptance run.

## npm publication

The tag- and version-checked `.github/workflows/release.yml` reuses the full CI workflow, then audits production
dependencies, verifies package metadata, smoke-installs the tarball, publishes with npm provenance through GitHub
Actions Trusted Publishing, and creates the GitHub release. It rejects prerelease versions. Pushing a matching stable
tag publishes automatically, so do not create one until the manual editor check and same-AZ acceptance above are
complete.

Before tagging, configure npm Trusted Publishing for GitHub Actions (`redkern/node-red-flow-control`,
`release.yml`, environment `npm`) with direct `npm publish` allowed, and create the `npm` GitHub environment.
Do not publish from a workstation.
