# Benchmark implementation roadmap and result template

Status: proposed future implementation. This task adds only the eight English documents in `docs/benchmark-plan/` and a navigation link in `docs/testing.md`.

## 1. Sequential tasks

| Step | Deliverable | Cases | Completion gate |
| --- | --- | --- | --- |
| 1 | Fixture manifest, explicit operation units, deterministic corpus, run metadata | Shared methodology | Inputs validate; scope/size/time/identity are reproducible |
| 2 | Expand parser and add event CPU benchmarks beside implementation | BEN-01 through BEN-04 | Named valid/invalid cases, bytes and allocations, independent correctness checks |
| 3 | Source normalization/cleaning and bounded durable logging benchmarks | BEN-05 through BEN-08 | Redaction/identity/Sync retained; storage and CPU scopes separated |
| 4 | Receiver, callback adapter, bulk, indexer, compression, telemetry component benchmarks | BEN-09 through BEN-15 | Complete operations measured; outcomes/prefixes verified; bounded concurrent fixtures |
| 5 | Existing-parser baseline and comparison tooling, then selected new case baseline | Comparison document | Same harness/corpus on A/B, raw repeated samples, A/A noise, case manifest |
| 6 | Generator reliability and workload-policy assertions | BEN-23 | Actual offered rate, complete ledgers, no false accepted-throughput result |
| 7 | Owned real dependency/storage experiment suite | BEN-16 through BEN-22 | Exact topology/disk budgets, full durability evidence, no accidental default execution |
| 8 | Ordinary load, saturation, tenant fairness, and recovery | BEN-24 through BEN-27 | Complete reconciled supported-envelope report with predeclared gates |
| 9 | Rollout/maintenance overlap, endurance, topology experiments | BEN-28 through BEN-30 | Separate evidence for each new scope; no promotion of unmeasured production claims |
| 10 | CI comparison and release integration | Selected stable cases | Required sample names present, exact-candidate evidence, calibrated policy, artifacts retained |

Step 5 may establish the existing parser baseline before all new cases are implemented. New benchmark cases must be compared on both revisions using the same harness, rather than comparing new-case results to an unrelated old benchmark.

## 2. Suggested source placement

| Proposed location | Work |
| --- | --- |
| `internal/event/benchmark_test.go` | Parser matrix, hash/wrap, validation, composed event path; move/extend the old benchmark without duplicate declarations |
| `pkg/source/benchmark_test.go` | Cleaning/normalization; explicitly selected frontend/storage variants |
| `internal/ingest/benchmark_test.go` | Complete handler and admission cases |
| `internal/kafka/benchmark_test.go` | Synthetic producer callback coordination |
| `internal/elasticsearch/benchmark_test.go` | Bulk encoding/decoding and lookup amplification with scripted transport |
| `internal/indexer/benchmark_test.go` | Bounded windows and partition contention |
| `internal/telemetry/benchmark_test.go` | Counter/histogram/exposition cost |
| `internal/replay/benchmark_test.go`, `internal/oracle/benchmark_test.go` | Bounded parsing/scanning component cases; explicit durable-state variants |
| Separate opt-in benchmark integration files or experiment runner | Real Kafka/ES/PostgreSQL/Vector, disk, maintenance, and full-system workloads |

All rows are future placements. Avoid a new general-purpose framework when small reusable builders and existing interfaces suffice.

## 3. Definition of done for one benchmark case

1. Case ID, implementation target, proposed/existing status, operation unit, input/corpus version, and timed boundary are documented.
2. A named executable case performs the production work and fails when its expected behavior is wrong.
3. Setup/cleanup, unique identities, context deadlines, worker joins, and disk/event budgets are explicit.
4. Metrics use consistent denominators and keep successful, quarantined, rejected, and uncertain populations separate.
5. Relevant correctness checks and selected benchmark commands actually ran; reports state the exact candidate/environment and remaining limits.
6. Repeated baseline/candidate comparisons preserve raw samples. Profiling and instrumented runs remain distinguishable.
7. A fake dependency result is labeled as component overhead. A disk/HA/profile claim never exceeds its measured scope.

## 4. Per-run report template

```text
Run ID and UTC start/end:
Case IDs and exact benchmark variant names:
Status: measured / failed / incomplete / not executed
Question and operation unit:
Timed work and excluded setup:
Baseline source/config digest:
Candidate source/config digest:
Harness and fixture digest/seed:
Go/tool/dependency versions and build flags:
OS, CPU, RAM, VM/container limits, GOMAXPROCS:
Filesystem/storage, free space, and cache/warm-up state:
Broker/ES/DB/Vector topology and relevant settings:
Exact commands and benchmark tool revision:
Sample count, durations, repetitions, and execution order:
Raw sample and comparison artifact paths:
Time, allocations, bytes, successful throughput, and uncertainty:
Requested / offered / attempted / accepted / rejected / uncertain / dropped:
Backlog, search freshness, resource peaks/trends, and recovery:
Correctness/reconciliation evidence and negative controls:
Regression budget and noise calibration:
Result: improvement / regression / no detected change / inconclusive
Tradeoffs and unsupported claims:
Cleanup result and remaining owned artifacts:
Next experiment:
```

## 5. Interpretation examples

1. A lower parser ns/event with unchanged output and allocations is evidence about parsing on that corpus; confirm receiver/system impact separately.
2. Higher requests/s accompanied by more 429 responses is evidence about rejection behavior, not improved accepted throughput.
3. A lower disk-write duration obtained by removing Sync violates the current source durability boundary and is not an acceptable optimization.
4. A duplicate-only ES run exercises conflicts/lookups; compare it with another duplicate workload, not a fresh-index create baseline.
5. An all-found million-record scan can improve reconciliation time without changing ingestion capacity; label that outcome precisely.
6. Different hardware or replica settings can establish a new environment result, but cannot isolate an application-code speedup.

## 6. Current completion state

1. Confirmed one existing Go benchmark, `BenchmarkParse`, plus the existing Go/k6 load tools and historical performance reports.
2. Created 30 proposed benchmark specifications, architecture/methodology, comparison algorithms, profiling/CI design, and implementation/reporting guidance.
3. No new executable benchmark code, workflow, tool installation, benchmark execution, load run, or capacity result was produced in this documentation task.
