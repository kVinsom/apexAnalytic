# Review fix verification

## 20-minute offline test report

The 11 December 2026 run passed all 15 stages in **16m 38.47s** on Windows
amd64 with Go 1.27.4. [Run status and stage times](../artifacts/review-fixes/bounded-20261211-203448-924/status.json)

| Check | Result |
| --- | --- |
| Uncached Go suite | 373 passing test and subtest results across 18 packages with tests |
| Build, vet and tagged integration compilation | Passed |
| PowerShell benchmark evidence and source recovery regressions | Both passed |
| Parser, bounded transport and bulk-response fuzzing | All three targets passed |
| Local benchmark smoke | 186 expected variants passed with one sample each |
| Mock pipeline smoke and 15-minute endurance | Both passed |

The endurance workload offered **99.98 events/s** at a target of 100 events/s.
All **89,984** events were acknowledged and matched the indexed identity and
immutable content. There were zero rejects, drops, pending records or corrupt
records. HTTP acknowledgment latency was 1.19 ms p50 and 2.76 ms p99 across
2,812 batch requests. The generated, outcome and accepted ledgers each
contained 89,984 records. [Workload results](../artifacts/review-fixes/bounded-20261211-203448-924/mock-endurance.json)

The indexer retried through each of three five-second mock storage pauses,
recording 94, 94 and 98 retries at minutes 1, 5 and 10. The workload exercised
the production generator, receiver, worker and reconciliation oracle with an
in-memory broker and index. These measurements cover the loopback workload.
Real dependency and full-system evidence is recorded below.
[Fault observations](../artifacts/review-fixes/bounded-20261211-203448-924/mock-observations.json)

Reproduce the run with the [offline verification command](testing.md#offline-verification-within-20-minutes).

## Fixes and regressions

| Review finding | Fix and regression |
| --- | --- |
| R01 | Separate wire and stored JSON budgets preserve the existing fingerprint. The parser tests exercise literal escape expansion, and the real ingestion test sends and reconciles the large event twice. |
| R02 | The logger rejects an incomplete tail and stops accepting writes after an append failure. The regression confirms that rejected open preserves the original bytes. |
| R03 | Typed attributes are converted to JSON values with exact numbers before recursive redaction. The test checks persisted typed maps, slices, structs, and integer precision. |
| R04 | Snapshot and restore return errors for incomplete or failed shard results. Scripted API tests exercise partial, failed, malformed, and successful outcomes. BEN-22 uses the production storage client for both operations. |
| R05 | The poll owner rewinds only unfinished partitions after confirmed commits. The test repeats the failed window alongside advancing offsets in another topic and checks uncertain commits. |
| R06 | Rollback gets its own deadline, retains restoration errors, and verifies the restored route or image. The regression cancels the forward context and checks both errors survive. |
| R07 | Elasticsearch multi-get batches duplicate checks and preserves their item positions. The regression verifies one correlated request with duplicate, conflict, and missing-document outcomes. |
| R08 | The relay verifies and renews a claim before every send. A PostgreSQL regression expires a pending claim before its callback and verifies safe reclaim. |
| R09 | A partial index excludes delivered audit history. The PostgreSQL regression checks query planning, and BEN-18 adds idle and sparse claims at all three history sizes. |
| R10 | The parser validates exact field names in typed objects. Raw JSON tests reject case aliases and preserve distinct spellings in attributes. |
| R11 | Broker offsets distinguish empty partitions from unavailable fetches. The monitor exports sample health and staleness, and tests cover empty, retained, and failure outcomes. |
| R12 | Alert receipts retain status, start time, and labels. The integration test requires a fresh receipt for the affected instance. A regression rejects an old incident resent after the current failure. |
| R13 | The runner compares observed benchmark names, CPU, and repetitions with the required inventory. Tests reject missing families and unequal counts. |
| R14 | Every endurance sample requires current heap and goroutine metrics from all three application processes. Regressions cover absence, stale values, and values over the ceiling. |
| R15 | The sampling process runs independently of outage control. The runner records fault boundaries and verifies canary recovery. The scheduler regression exercises fault control while a sample remains outstanding. |
| R16 | Linux Vector fixtures add the Docker host gateway and check sink reachability from inside the container before fault assertions. |
| R17 | BEN-12 names duplicate populations by count and reports the observed fraction and HTTP call counts. Its fixture verifies lookup cardinality and identities. |
| R18 | Source recovery uses separate rescan and completion parameters. The PowerShell test runs both forms with a fake Docker command. |

Detailed commands are in [testing.md](testing.md) and the
[executable benchmark sequence](benchmark-plan/08-executable-runner.md).

The completion checks follow the Elasticsearch 8 response contracts for
[snapshot creation](https://www.elastic.co/docs/api/doc/elasticsearch/v8/operation/operation-snapshot-create)
and [restore](https://www.elastic.co/docs/api/doc/elasticsearch/v8/operation/operation-snapshot-restore).

## Local verification

- The uncached unit suite, Linux race suite and vet, Windows build and vet,
  both PowerShell regression scripts, three 10-second fuzz targets, pinned
  linter, workflow validation, vulnerability check, and Vector configuration
  validation passed.
- The fault-enabled integration suite with Kafka 4.1.2 completed in 262.534 seconds. The
  run included the real outbox expiry and index regression, a current alert
  receipt, the expanded-envelope duplicate, Kafka quorum, and Vector retained
  source recovery. [Integration log](../artifacts/benchmarks/review-kafka-patch-beb29c7281f64cf6a9a053e1108b9871/integration.log)
- The storage CLI returned exit 1 for both scripted failed-shard responses.
  The partial snapshot made no pruning request.
  [CLI results](../artifacts/review-fixes/storage-results.json)
- The local TLS rollout, rollback, roll-forward, and worker canaries passed.
  The Linux Vector fixture code compiled under the pinned toolchain. The
  local fault suite used Docker Desktop on Windows, and Ubuntu WSL had no
  Docker integration. The Linux Docker-host fixture branch awaits CI evidence.
- The extended preflight exercised 225 benchmark variants, including the real
  backup and restore. The rotating-credential smoke reconciled all 4,992
  accepted events and verified six resource series across three application
  processes. [Preflight status](../artifacts/benchmarks/review-preflight-80994415a8a54eac8ba7302290380aa5/status.json)

The component measurements completed all 1,530 samples across 153 variants.
The source, durable storage, profiler and generator stages also passed.
[Component results](../artifacts/benchmarks/review-full-201fe2065ae641989e50fbed74d2aa22/status.json)

The real dependency stages BEN-16 through BEN-22 passed. The patched Kafka
run reconciled all 1,678,432 accepted events in BEN-24 with a p99 of 18.48 ms.
The achieved 932.48 offered events/s fell short of the 950 events/s gate.
A subsequent rerun stopped during BEN-24, leaving the later full-system stages
without completed measurements. [BEN-24 results](../artifacts/benchmarks/review-kafka-patch-beb29c7281f64cf6a9a053e1108b9871/BEN24.report.json)
[Dependency results](../artifacts/benchmarks/review-final-a41fcb88615a4d708f42e6b9559c00e0/status.json)
