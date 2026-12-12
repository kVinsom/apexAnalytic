# Reproducible verification

Use the pinned Go toolchain and dependencies in go.mod/go.sum. Results for the previous candidate are in the [release report](release-report.md) and [verification record](implementation-status/verification.md).

The [review verification report](review-fix-verification.md) maps the review
findings to their regression tests and records the verification results.

The [benchmark inventory and implementation plan](benchmark-plan/00-START-HERE.md)
identifies the existing `BenchmarkParse` and load tools, then specifies additional
benchmarks, measurement boundaries, comparison methods, and CI evidence. Proposed
benchmark cases are documentation until their executable implementations are added.

The subsequent [executable benchmark runner](benchmark-plan/08-executable-runner.md)
implements a bounded selection across BEN-01 through BEN-30, including the
30-minute baseline and six-hour endurance schedule. Its per-run `status.json`
and raw evidence distinguish completed measurements from queued or failed work.

## Offline verification within 20 minutes

Run from the checkout with the pinned toolchain and Go dependencies already
available locally. The runner uses loopback HTTP and requires no running
services.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/test-within-budget.ps1
```

The runner checks the uncached Go suite, build, vet, integration compilation,
PowerShell regressions, three fuzz targets, and the local benchmark inventory.
It runs each selected benchmark variant once to verify execution and records
the results under `artifacts/review-fixes/bounded-*`. Use `status.json` for
stage results and elapsed time.

The 15-minute workload sends mixed events through the load generator, HTTP
receiver and indexer worker. In-memory fixtures acknowledge broker publishes
and serve the oracle's multi-get requests. The index fixture pauses writes for
five seconds at minutes 1, 5, and 10. The checks require a worker retry during
each pause and complete identity and content reconciliation after traffic ends.
`mock-endurance.json` and `mock-observations.json` record the counts, latency,
and fault observations. Use the real dependency and fault suite and the
executable benchmark sequence for service durability and capacity measurements.

## Code and protocol checks

```powershell
go test ./...
powershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File scripts/test-benchmark-evidence.ps1
powershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File scripts/test-recover-source.ps1
go vet ./...
go build ./cmd/...
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run
go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...
go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 -shellcheck= -pyflakes=
go test ./internal/event -fuzz=FuzzParse -fuzztime=10s
go test ./internal/ingest -fuzz=FuzzBoundedTransport -fuzztime=10s
go test ./internal/elasticsearch -fuzz=FuzzBulkResponse -fuzztime=10s
wsl -d Ubuntu -- bash scripts/check-linux.sh
```

The Linux script runs race detection and vet with GCC. Windows native race testing needs its own C compiler; Linux race verification was executed successfully. Independent JSON Schema validation covers all six named source fixtures. Dynamic fault fixture files do not change that fixture selection.

## Real dependency and fault suite

Only run faults against the isolated local project. The suite pauses services, kills an indexer child at a recorded milestone, starts finite Vector fixtures and operates a separate three-broker project.

```powershell
# Use matching AGENTS_JSON/APEX_AGENT_TOKEN credentials in the host environment.
$env:APP_IMAGE='apexanalytic:local-release'
docker compose --profile testing --profile agent --profile monitoring up -d receiver indexer indexer-audit postgres vector prometheus alertmanager ops kafka-exporter es-exporter node-exporter
docker compose -f compose.ha.yaml up -d --wait
$env:APEX_FAULT_TESTS='1'
$env:APEX_HA_TESTS='1'
$env:RECEIVER_URL='http://localhost:8080'
$env:ES_URL='http://localhost:9200'
go test -tags integration ./integration -count=1 -v -timeout=15m
```

With flags absent, destructive fixture tests explicitly skip. A release run sets both flags and checks the resulting output; skips are not quorum or fault evidence. The child test is a subprocess helper and is inert outside its selected crash window.

Scenarios cover real pipeline duplicate/content reconciliation; Kafka and ES outage; lost HTTP acknowledgment then receiver SIGKILL; indexer kill after ES success before commit; actual group rebalance and delivered offset gap; unavailable DLQ; mapping defects; identity conflicts; expired bucket rejection; PostgreSQL transaction rollback and crash/lease reclamation; source rotation; Vector actual permanent/retryable/lost-response outcomes, read-only state, full buffer and retained-source recovery; independent alert delivery; snapshot and isolated restore; RF3/ISR2 broker loss and recreation.

The full-buffer collector fixture has a controlled HTTP sink and 9,000 source records. Its measurements establish Vector behavior, not Kafka capacity. Automatic recovery can omit a precentral checkpoint-boundary record; the test explicitly invokes retained-file rescan and reconciles the complete original set.

## Load and rollout

```powershell
go run ./cmd/loadtest -rate 1000 -duration 30m -workers 2 -ledger artifacts/steady.ndjson -report artifacts/steady.json -recovery-timeout 10m
go run ./cmd/loadtest -rate 20000 -duration 10s -batch 128 -workers 8 -ledger artifacts/burst.ndjson -report artifacts/burst.json
go run ./cmd/loadtest -workload realistic -rate 1000 -duration 30s -ledger artifacts/realistic.ndjson -report artifacts/realistic.json
go run ./cmd/loadtest -url https://localhost:8443 -ca .cache/rollout/runtime/cert.pem -rate 2000 -duration 75s -workers 4 -ledger artifacts/rollout.ndjson -report artifacts/rollout.json
# While that last workload is running in another terminal:
go run ./cmd/deploy -rollback
go run ./cmd/deploy -image apexanalytic:local-release
go run ./cmd/deploy -workers -image apexanalytic:local-release
```

Use distinct new ledger filenames. Generated identity/fingerprint witnesses, acknowledged ledger entries and request outcomes are separate. The generated witness is not a durable source payload. Acknowledged records must all match full immutable content in ES; permanent defects must match their explicit retained quarantine. Counts alone cannot prove correctness. Reconcile again with a sufficient scanning budget:

```powershell
go run ./cmd/loadtest -reconcile-only -ledger artifacts/steady.ndjson -recovery-timeout 10m
go run ./cmd/source-ledger -input 'fixtures/*.ndjson' -output artifacts/source.ndjson
```

The oracle streams the entire ledger, mgets at most 128 records, validates full source and fingerprint, and includes the final partial chunk. A long reconciliation deadline includes ledger scanning time. Earlier raw soak reports retained their 90-second scanner timeout; final reconciliation evidence supersedes the incomplete scan, without rewriting the original report.

Record environment, immutable image and source digest, offered/attempted/acknowledged/rejected/uncertain/generator-dropped events, transport bytes, latency, Kafka lag, visibility canary, heap/goroutines and recovery. Profiling results must identify idle periods and profiling overhead. The 30-minute local run is the completed soak; a 6-hour or production hardware claim requires another experiment.
