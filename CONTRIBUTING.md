# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected module's docs.
2. Run the focused standalone Go tests for the affected package.
3. Identify dependants among this repository's modules (`.`, `adapters/otel`,
   `adapters/rabbitmq`, `otel`, `rabbitmq`).
4. Preserve unrelated work and generated/corpus provenance.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Specification behavior requires a decision record,
fixture coverage, and interoperability evidence.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain). Package-local
update bots are forbidden; the root policy owns every module and action update.

Specification-backed changes must follow the
[specification governance contract](AGENTS.md#design), update
the affected stable decision entries, and complete the Specification Decisions
section of the pull request template. An unresolved interpretation or stale
source pin is release-blocking; peer behavior cannot silently select policy.

RabbitMQ Streams protocol, wire mapping, confirmation, offset, replay,
security, and Super Stream changes must update the canonical adapter's
[specification decision register](adapters/rabbitmq/docs/specification-decisions.md).

Mutation testing is optional and local, not a required PR status.

Do not add package-local workflows, permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

Use Go 1.27.2 for verification. Public module minimums and the distinct
root/adapter/facade major identities remain unchanged. From the root, run
standalone untagged tests without sibling repositories:

```bash
GOWORK=off go test ./... -count=1 -timeout=3m
```

Run the same command from an affected nested module for its own tests. Do not
mix root-v1 telemetry types with root-v2 policy or RabbitMQ adapter/facade types.
No goal ledger is a contributor prerequisite.

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec, for every
module. Tool versions are pinned in `tools/go.mod`, so the Go toolchain is the
only prerequisite. Run one step with `scripts/check.sh test` (or `vet`, `lint`,
`vuln`, `gosec`). `API_BASE=<commit> scripts/check.sh api` fails on
incompatible API changes since that commit; CI runs it against the pull
request's base. CI also runs a short fuzz smoke for each registered fuzz
target.

The RabbitMQ adapter's `integration` tests need a live broker topology: a
standalone broker behind a fault-injection proxy, a three-node cluster and a
TLS broker. `tools/testenv` starts them in Docker, runs a command with their
connection settings and removes them again; CI runs:

```bash
cd tools && GOWORK=off go run ./testenv -services=rabbitstream -- \
  bash -c 'cd ../adapters/rabbitmq && GOWORK=off go test -tags=integration -count=1 -timeout=20m ./...'
```

Root, telemetry adapter and both compatibility facades need no services or
test tags. Direct untagged Go tests are not live-broker qualification.

Normal tests execute saved fuzz seeds, not active exploration. For an affected
boundary, choose one target and package:

```bash
GOWORK=off go test . -run '^$' -fuzz '^FuzzMessageValidationAndOwnership$' -fuzztime=2s -timeout=2m
```

Agent-run Go commands must use a task-owned disposable `GOCACHE` and remove it
after the bounded run.

glippy accepts the existing findings recorded in each module's
`.glippy-baseline.json`; new findings fail. Fix a finding, or suppress it
inline with `//glippy:ignore <rule> <reason>`. Secret scanning runs gitleaks
with `.gitleaks.toml`; reviewed false positives go in `.gitleaksignore` as
exact finding fingerprints.

One module's release does not release its adapters or facades.

## Adding A Module

Follow [repository structure policy](AGENTS.md#repository-structure). New modules
require an explicit purpose, ownership boundary, dependency review, full
quality gates, documentation, changelog, license, security policy and
compatibility plan.

