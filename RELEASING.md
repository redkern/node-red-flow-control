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
dependencies, verifies package metadata, smoke-installs the tarball, publishes with npm provenance from GitHub
Actions, and creates the GitHub release. The first publication uses the bootstrap token; later publications use npm
Trusted Publishing through OIDC. It rejects prerelease versions. Pushing a matching stable tag publishes
automatically. Do not create a 1.0.0-or-later tag until the manual editor check and same-AZ acceptance above are
complete.

The initial `0.1.0` bootstrap release uses the `bootstrap` dist-tag solely to register the package so npm Trusted
Publishing can be configured. npm also creates `latest` on a package's first publish, even when publishing with
`--tag bootstrap`; attempts to remove `latest` currently fail with `400 Dist-tag request rejected`. Keep the tag as-is
for the bootstrap release; the stable release publishes with `--tag latest` and advances it to 1.0.0. The bootstrap
version remains available as `@bootstrap`.

The already-published `0.1.0` bootstrap used `NPM_BOOTSTRAP_TOKEN`. Before stable publication, configure npm Trusted
Publishing for GitHub Actions (`redkern/node-red-flow-control`, `release.yml`, environment `npm`) with direct
`npm publish` allowed. The stable workflow intentionally does not read the bootstrap secret and publishes only via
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
publishing. The stable workflow uses OIDC only; verify its provenance after the first stable publication.
