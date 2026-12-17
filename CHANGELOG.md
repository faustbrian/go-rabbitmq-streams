# Changelog

## Unreleased

### Documentation

- Clarify cooperative handler deadlines, one-way offset-storage cadence,
  replay side-effect flags, shallow TLS ownership and ambiguous attempted writes
  in source contracts without changing runtime policy.

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff. The RabbitMQ adapter's integration tests run
  against the same broker topology as before, started by the repository's
  own `tools/testenv`. The repository no longer depends on
  go-library-tools; `.golib.yaml`, `modules.json`, `packages.json`, the
  Makefile, the cspell setup, the API text baselines and the `.verification`
  evidence are removed.

- Prepare the root v2 module path and release metadata for the documented
  delivery-admission and shutdown contract changes. Root source stays on main
  at the repository root. Require Go 1.27.2; unrelated v1 adapter cohorts are
  not migrated or released by this root change.

- Enforce configured delivery shape, payload and metadata limits at live,
  batch and replay root admission before routing, retention or handlers.
  Invalid deliveries cannot advance offsets or reach failure publication.
  Custom transports and replay sources must now supply a bounded backing
  stream/partition identity and an explicit offset, including offset zero.
  This stricter admission is part of the next major release; native client
  predecode allocations remain a separate transport responsibility.

- Keep transport cleanup owned and joinable after shutdown caller or policy
  timeouts. Bound each caller's entire wait, including producer draining, and
  report cleanup completion only after transport close returns. A wait timeout
  is no longer a permanent cleanup result; a later caller can observe the
  actual result. This changed shutdown contract requires the next major release.
  Trusted callbacks and contextless supplier operations must still return;
  this correction does not provide preemptive supplier cancellation.

- Enforce the consumer batch byte allowance across payloads and all metadata.
  Flush a partition's admitted batch before the next record would cross the
  allowance and reject individually oversized records before retention,
  handler calls or offset storage. Preserve partition ordering and advance
  offsets only after each successfully handled bounded batch.
- Reject invalid replay topology before retaining its partition list.

- Align the shared verification workflow and tooling source while retaining
  the checksum-verified v1.8.4 CLI.

## 2.0.1 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.
- Publish independently versioned modules from the same source snapshot:
  - `otel/v1.2.0`.
  - `rabbitmq/v2.1.0`.
  - `adapters/otel/v1.2.0`.
  - `adapters/rabbitmq/v2.0.3`.

## 1.2.0 - 2026-10-06

### Changed

- Require Go 1.27.0 rather than the previous 1.26.6 minimum. Upgrade
  the toolchain before adopting this release.

## 1.1.1 - 2026-09-09

### Changed

- Convert the released `otel` and `rabbitmq` modules into deprecated
  behavior-compatible facades for their canonical adapter successors.

### Documentation

- Add import-only adapter migration guidance and move RabbitMQ specification
  ownership to the canonical adapter module.

## 1.1.0 - 2026-09-09

### Added

- Add concurrency-safe `Producer.Shutdown` and `Consumer.Shutdown` lifecycles
  with independently bounded callers and one shared terminal cleanup result.
- Add target-oriented `adapters/otel` and `adapters/rabbitmq` modules
  alongside the released `otel` and `rabbitmq` paths.

### Changed

- Deprecate the context-taking `Close` methods in favor of `Shutdown` without
  changing their behavior, errors, or cleanup ownership.

- Advance repository verification to the checksum-verified
  `go-library-tools` v1.6.1 release.
- Publish complete schema-v2 cohesion metadata for all three releasable
  modules, add versioned ecosystem navigation, and expose local cohesion
  validation through the repository contract.
- Adopt the checksum-verified `go-library-tools` v1.3.0 contract and immutable
  `6c76f5c670d193ce369a7242d4c634f1117286e9` reusable workflow.
- Adopt the checksum-pinned `go-library-tools` v1.2.0 repository contract and
  immutable `1f9629e5f27418600460b55a50a5b2fc81697fab` workflow while retaining
  module-specific verification evidence.
- Align isolated dependency checks with standalone package module paths.

### Documentation

- Document stable module entry points, canonical v1 installation and tag
  forms, owned lifecycle and shutdown boundaries, compiler-checked examples,
  complete navigation and FAQ coverage, and live support and security routes.

- Correct the README's immutable v1.4.0 ecosystem navigation and link the
  Integration and data movement family guidance.
- Replace archived monorepo package labels in the Kafka migration inventory
  with their canonical standalone module and package identities.

- Replace the archived monorepo portal with a repository-local documentation
  index and a concise root README.
- Remove the timestamped local benchmark report while retaining durable
  performance and capacity methodology in the operations guide.

### Fixed

- Build CI dependency proxies from their published root tag so nested-module
  patch releases do not reinterpret changed repository metadata as old module
  versions.
- Run RabbitMQ Streams recovery and rolling-upgrade checks against the shared
  fixture's task-owned dynamic ports and generated Compose resources.

## 1.0.0 - 2026-08-25

### Changed

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Correct stale package, standalone, and authoritative-source links in public
  documentation.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-rabbitmq-streams` identity while preserving its documented API and behavior.

### Fixed

- Link the module README to package-owned documentation.

### Added

- establish the pinned RabbitMQ Streams source baseline, Kafka semantic mapping,
  bounded connection policy, owned byte-message model, and stable safe error
  categories for the new stream-specific client policy
- document producer, consumer, Super Stream, replay, delivery, security,
  interoperability, migration, capacity, rollout, and failure-recovery policy,
  with compiling five-minute root API examples
- expose bounded retry, retry/dead-letter publication, and producer/consumer
  shutdown observations for production operations
- validate direct and Super Stream consumer delivery shapes independently from
  producer message shapes
- reject aggregate-invalid publish batches before allocating per-message
  result state
- record the independent outbox, CloudEvents, event-sourcing, and service
  adapter decisions without coupling those domains to the core module
