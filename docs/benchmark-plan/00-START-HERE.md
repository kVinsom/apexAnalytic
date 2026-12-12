# apexAnalytic benchmark inventory and implementation plan

Reviewed: 2026-11-17. Status: documentation only. Existing executable benchmarks are identified below; proposed benchmark names and cases are specifications, not newly implemented code or measured results.

Subsequent implementation: [08-executable-runner.md](08-executable-runner.md)
records the bounded executable selections, run commands, gates and limitations.
The original inventory below is retained as historical context.

## 1. Are there benchmarks already?

Yes. The current working tree contains one Go benchmark declaration:

| Existing asset | What it measures | Limits |
| --- | --- | --- |
| [`BenchmarkParse`](../../internal/event/event_test.go) | Repeated `event.Parse` of one small valid event, with allocation reporting | No size/category matrix, no bytes-per-second reporting, no parallel case, no baseline comparison gate |
| [`cmd/loadtest`](../../cmd/loadtest/main.go) | Bounded arrival-rate HTTP workload, request latency, counters, ledgers, and ES reconciliation | This is a system workload tool, not a Go microbenchmark; target-rate/SLO policies still need explicit gates |
| [`scripts/load.js`](../../scripts/load.js) | k6 constant-arrival-rate HTTP requests with latency/error thresholds | Does not establish full content/delivery reconciliation by itself |
| [Historical release report](../release-report.md) | Recorded local steady load, overload, recovery, rollout, and profiling | Prior candidate/environment evidence, not fresh measurements of the current working tree |

`BenchmarkParse` constructs and marshals its input before resetting its timer, then measures parsing. It does not include Kafka, disk Sync, HTTP, or Elasticsearch. Ordinary `go test ./...` does not execute benchmark iterations without benchmark selection.

The current CI/release workflows have tests and load checks but no explicit `-bench`/`-benchmem` comparison job. No repository-managed benchstat baseline/gate was found in the inspected project files.

The load generator's `report.validateMeasurement` rejects runs with zero accepted events, inconsistent counters, or incomplete reconciliation. [Review verification](../review-fix-verification.md)

## 2. Files and sequence

| File | Purpose |
| --- | --- |
| [01-methodology-and-architecture.md](01-methodology-and-architecture.md) | Measurement boundaries, fixture architecture, units, determinism, and fair comparison |
| [02-event-and-source-benchmarks.md](02-event-and-source-benchmarks.md) | BEN-01 through BEN-08: parsing, hashing, validation, cleaning, normalization, durable logging |
| [03-ingress-and-indexer-benchmarks.md](03-ingress-and-indexer-benchmarks.md) | BEN-09 through BEN-15: receiver, authentication, callbacks, bulk, partitions, telemetry |
| [04-dependency-and-durability-benchmarks.md](04-dependency-and-durability-benchmarks.md) | BEN-16 through BEN-22: real Kafka/ES, outbox, replay, oracle, maintenance |
| [05-system-load-and-recovery.md](05-system-load-and-recovery.md) | BEN-23 through BEN-30: generator fidelity, sustained load, fairness, overload, recovery, endurance |
| [06-comparison-profiling-and-ci.md](06-comparison-profiling-and-ci.md) | Commands, repeated comparisons, statistical decision rules, profiling, and CI evidence |
| [07-implementation-roadmap-and-report.md](07-implementation-roadmap-and-report.md) | Tasks, priorities, completion criteria, and report template |

## 3. Shared requirements

1. Preserve the project's actual durability contract: source success after Sync, receiver 204 after all broker dispositions, safe delivered-prefix commits, and separate search visibility.
2. Never improve a benchmark by dropping validation, removing Sync, weakening Kafka acknowledgment, silently accepting rejections, or counting only enqueued work.
3. Keep measured scope in the name and report: CPU/component, local filesystem, real dependency, or complete delivery path.
4. Repeated valid input is suitable for pure parsing. Real create/index workloads need unique identities unless the case explicitly measures duplicates.
5. Use independent content/identity verification before and after timing. Invalid or incomplete evidence disqualifies a performance claim.
6. Record exact source/config digest, toolchain, fixture digest, environment, and selected variants. Existing historical numbers are context, not universal pass thresholds.
7. Build and run only the selected bounded cases. Real dependency benchmarks require owned isolated resources and explicit time/disk budgets.

## 4. Priority

1. **P0:** establish trustworthy inputs, units, evidence, and generator accounting before using results to gate a release.
2. **P1:** measure likely hot paths and durable writes; compare allocation cost and contention with realistic sizes.
3. **P2:** larger dependency matrices, maintenance overlap, extended soak, and production-like topology after core measurements are reliable.

There are 30 proposed benchmark cases in this plan. This documentation change does not add `_test.go` implementations, change workflows, execute benchmarks, or produce new capacity figures.
