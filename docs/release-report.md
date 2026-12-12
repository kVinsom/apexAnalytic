# Isolated local release acceptance

Implementation and local verification of stages 00–17 are complete for the user-selected isolated Docker target. Measurements were collected on 2026-11-16 UTC (local completion 2026-11-17). This acceptance covers application/broker process faults, retained local volumes, finite source recovery and deployment. It does not certify physical host/disk-loss resilience or production throughput.

## Candidate and packaged release

| Artifact | Identity |
| --- | --- |
| Final image tag | apexanalytic:final-local |
| Final immutable image | sha256:521de0adc6be4b6bc33de3b2f40ff56cb60f3abd11ca77b812cfa9fd0bb0b7f1 |
| Final source/config digest | 2dc789e8ce9b6aef99b9bea297c316c1ba92fe04fc24009d96bcc788add933f2 |
| Soak/fault candidate | sha256:1bb2889f00ad978eccd26a9adc36876b8aa7851377384689a6207dbf119e16be |
| Receiver executable SHA256, both images | 32da9db1868994b2c7b9381507a26f95cdd5af23025ea90302613bf396ee2a45 |
| Indexer executable SHA256, both images | a6c66e4b234fff6fbb374eaa84e262581ed63ef22a1902b5fc6ef9e4afacfe96 |
| Saved image archive SHA256 | db02392e8a0f03fbd0f307132400c25153f17069d535543b50fa31f8c2877d5e |

The low-rate and pre/post-batch comparison rows are historical Go 1.25.5 experiments; the soak, final faults, noisy/realistic workloads and packaged release use patched Go 1.27.4. The final package adds maintenance/query/bootstrap/tooling changes. Receiver/indexer binaries are byte-for-byte equal to the candidate tested under the 30-minute soak and full fault suite. [Build manifest](../artifacts/final-release-manifest.json), [binary comparison](../artifacts/runtime-binary-equivalence.json), [saved archive](../artifacts/apexanalytic-final.tar) and [checksum](../artifacts/apexanalytic-final.tar.sha256) are retained locally. Source digest covers cmd/internal/integration/pkg/schemas/deploy/scripts/examples/fixtures/.github, go.mod/go.sum and both main Compose files. Documentation and local measurements are outside that digest.

The repository remains uncommitted, preserving the user's preexisting staged README.md deletion and IDE files. No remote registry, repository or production deployment was changed.

## Environment and workload

Windows amd64, Ryzen 7 9700X with 16 logical processors, Docker Desktop 29.7 with a 15.12GiB Linux VM; no production disk/IOPS certification. Go 1.27.4 and pinned module dependencies. Kafka 4.1.0 has one persistent local broker, six partitions/topic, RF1/ISR1; an independent three-broker RF3/ISR2 project tests quorum process failure on this same host. ES 8.17.0 uses 512MiB heap, one primary/zero replicas per daily bucket and 5s refresh. Vector 0.45.0-debian uses persistent checkpoints/disk buffer. Kibana 8.17.0, Prometheus 3.2.1 and Alertmanager 0.28.1 run locally.

The ordinary generator uses one site, six categories, 32-event batches, gzip and two workers; most messages are about 1KiB, 4% about 4KiB and 1% about 32KiB. Serialized mean was about 1.86KiB. Synthetic messages compress very strongly; raw and transport bytes are reported separately. A realistic workload uses request correlations, stack traces and 30,000 potential flattened attribute keys. A second site exercises isolation. Latency percentiles are request-level samples across responses, not per-event search-latency percentiles.

## Arrival-rate and reconciliation results

| Experiment | Offered / acknowledged | Other outcomes | HTTP p99 | Final ID/content result |
| --- | --- | --- | ---: | --- |
| Low rate 100/s,20s | 1,984 /1,984 | No rejection/drop | About32ms | All 1,984 match |
| Prebatch3,000/s,30s | 89,984 /88,256 | 1,728 generator drops | 68.766ms | All 88,256 match |
| Batched3,000/s,30s | 89,984 /89,984 | No rejection/drop | 8.575ms | All 89,984 match |
| Steady1,000/s,30minutes | 1,799,936 /1,799,488 | 64 unacknowledged responses;384 generator drops | 19.288ms | All 1,799,488 match;0 pending/corrupt |
| Realistic1,000/s,30s | 29,760 /29,760 | No rejection/drop | 18.877ms | All 29,760 match |
| Noisy10,000/s,60s | 599,936 /596,352 | 3,584 unacknowledged responses | 23.560ms | All 596,352 match |
| Protected1,000/s alongside noise | 59,968 /59,968 | No rejection/drop | 18.868ms | All 59,968 match |
| TLS rollback+rollout2,000/s,75s | 149,024 /148,768 | 256 explicit rejections;0 uncertain/drop | 18.891ms | All 148,768 match |
| Final burst target20k/s,10s, batch 128 | 197,504 /111,232 | 86,272 explicit rejections;0 uncertain/drop | 26.141ms | All 111,232 match |
| Postburst ordinary TLS 1,000/s, 60s | 59,872 /59,872 | No rejection, uncertainty or generator drop | 16.999ms | All 59,872 match |
| Final smaller-batch generator experiment | 86,848 /38,112 | 48,736 explicit rejections;0 uncertain/drop | 17.948ms | All 38,112 match |

The 20k burst actually offered19,750.4/s with batch 128,1.25% below target. With batch 32 the generator could offer only8,684.8/s; that earlier run is retained as a generator limitation, not a20k test or capacity claim. The generator explicitly records achieved offered rate; omitted scheduled arrivals are not disguised as accepted load.

The steady run included concurrent noisy-site and realistic experiments, so it is not an isolated saturation benchmark. It achieved999.964 offered/s and999.706 acknowledged/s, with3,339,606,298 uncompressed bytes and41,242,633 transport bytes. All acknowledged identities and full source content reconcile. The generator's384 drops and64 unacknowledged responses are outside the central acknowledgment guarantee and are not counted as delivered.

Some original raw reports hit a 90-second oracle scan deadline. The final oracle streams and validates every entry; scanning1.8million records needed a larger budget even though indexed records were already present. The preserved raw report still shows that timeout; independent full reconciliations supersede its incomplete scan. New loadtest defaults allow 10 minutes. The trailing partial mget chunk has a regression test.

Evidence: [steady raw report](../artifacts/release-steady-1000.json), [full steady reconciliation](../artifacts/release-steady-final-reconciliation.txt), [noisy full reconciliation](../artifacts/noisy-source-reconciliation.txt), [protected full reconciliation](../artifacts/protected-final-reconciliation.txt), [realistic](../artifacts/realistic-cardinality.json), [traffic rollout](../artifacts/rollout-rollback.json), [final burst](../artifacts/final-burst-128.json), [postburst ordinary recovery](../artifacts/final-postburst-normal.json), [prebatch](../artifacts/load-prebatch-3000.json), [batched](../artifacts/load-batched-3000.json). Ledgers remain in artifacts beside each report.

## Freshness, resource bounds and recovery

The declared ordinary local envelope is1,000 offered events/s on the measured fixture mix. HTTP p99 is below the 2s acceptance gate. The independent central-send/search canary's maximum in the final five-minute ordinary-load window (ending21:19:27Z) was2.0151s, below the 10s normal freshness gate. This is sampled canary evidence, not a claim that every source event's p99 freshness was independently measured.

During the concurrent10k overload, canaries hit the 20s search deadline. Therefore10k sustained traffic does not meet a supported freshness promise on this topology. The original 10k/30min and15k recovery numbers remain provisional and are not release capacity claims. Kafka lag reached zero by21:03:30Z after the noisy run ended21:00:19Z: observed recovery upper bound3m11s while ordinary traffic continued. The final soak scrape had64 lag at that instant; full postrun reconciliation confirms complete recovery, rather than inferring it from HTTP acceptance.

| Maximum sampled during30-minute run | Receiver | Normal indexer | Audit indexer |
| --- | ---: | ---: | ---: |
| Go heap allocated, bytes | 3,506,360 | 108,691,952 | 2,617,824 |
| Goroutines | 17 | 25 | 25 |
| Active partition workers | 0 | 4 | 4 |
| Pending delivered records | 0 | 128 | 32 |

Receiver active requests peaked at two in15s samples; fixed configured global/site limits remain8/2, and producer buffered bytes peaked at152,532 against a16MiB bound. Samples do not prove every instantaneous maximum; deterministic bound tests and fixed ownership enforce the limits. ES heap is not total container RSS. [Soak metrics](../artifacts/soak-metrics.json), [resource metrics](../artifacts/soak-resource-metrics.json) and [postrun container stats](../artifacts/final-docker-stats.txt) preserve the measurements.

Recovery tests complete within seconds/minutes, well inside configured time-retention budgets. Effective byte retention and physical free disk still constrain real outages. No 30-minute or physical-host outage duration is claimed. Drain time must remain backlog/(processing−ongoing arrivals); the observed short overload recovery is the evidence, not the provisional15k drain estimate.

## Fault matrix

All 17 top-level integration tests passed in 275.279s with APEX_FAULT_TESTS=1 and APEX_HA_TESTS=1. [Full output](../artifacts/final-integration-tests.txt) records milestones and results.

| Scenario | Observed result |
| --- | --- |
| Repeated full batch | Stable identity, expected unique set and matching immutable content |
| Lost response after actual broker publication, then receiver kill | Whole-batch retry safe; original acknowledged content retained |
| ES pause/recovery | Kafka owns accepted backlog; all fixture IDs recover |
| Kafka pause/no quorum | No false successful HTTP acknowledgment; bounded failure/recovery |
| Indexer kill after ES success before Kafka commit | Recorded child milestone; new owner replays exact record; duplicate verified |
| Actual rebalance during blocked window | Group state milestone, completed commit before ownership release |
| Control record offset gap0→2 | Delivered sequence commits safely without assuming missing application offset1 |
| DLQ unavailable | Record remains incomplete/replayable until quarantine confirmation |
| Mapping defect or same-ID conflict | Explicit quarantine; original stored content preserved |
| Replay resume/loop/expiry | Exclusive fsynced ledger, stable fields, confirmed skips; repeated/aged failure rejected |
| Expired daily target | No silent bucket resurrection |
| Snapshot/isolated restore | Original IDs/fingerprints match |
| Credential scope/rotation/expiry and payload limits | Deterministic tests reject unauthorized/oversized input before false success |
| Vector rotation/restart and HTTP retry matrix | Actual pinned binary401/403/413 permanent;429/503/lost response retry |
| Vector read-only state | Startup fails explicitly; retained source unchanged |
| Vector full buffer then forced kill | Automatic8,999/9,000; retained-file rescan recovers 9,000/9,000 unchanged |
| Real PostgreSQL transaction and relay crash | Rollback removes audit row; post-send/pre-mark retry, leases and concurrent order recover |
| Three-broker RF3/ISR2 failure/recreation | One broker loss tolerated; insufficient quorum fails boundedly; all acknowledged records survive recreation |
| Broken source pipeline alert | Prometheus fires, Alertmanager reaches independent fsynced history, retained source event recovers |
| Bad candidate readiness | Working TLS route unchanged;480 events reconcile |
| Rollback and new rollout under traffic | 148,768 acknowledgments reconcile; progressive workers pass normal/audit canaries |

Full-buffer Vector fixture: configured minimum disk capacity 268,435,488 bytes; observed usable-segment plateau around 128MiB, peak 134,211,120 bytes and 256.3MiB RSS under 512MiB container cap. It uses a controlled collector HTTP sink and does not measure Kafka. The automatic recovery gap is real precentral behavior, not payload corruption or a lost central acknowledgment. [Retained-source recovery procedure](operations.md) and the source-ledger oracle are required operational controls.

## Profiling and optimization

GoLand captured CPU, blocking, heap, allocations and goroutine profiles from a native receiver against real Kafka. [Saved profiles](../artifacts/profiles) retain the originals.

The prebatch CPU capture spanned 63.09s with 20s active load: 9.11CPU-seconds, parsing 11.42% cumulative and network writes dominating broker publish CPU. Blocking showed 36,036.81ms in Publish→ProduceSync (13.53% of cumulative block time, which also includes idle waits). This supported confirmed batch publication instead of one synchronous producer call per event. Same-baseline3k comparisons improved p99 from 68.766ms to 8.575ms while generator drops fell from 1,728 to zero. Correctness/quorum/race tests were rerun after batching and bounded timeout ownership changes.

The final receiver profile spanned 262.90s including only 15s active load, so its 0.4% overall CPU is not a saturation utilization claim. Active capture accumulated 1.05CPU-seconds; parsing 16.19% cumulative with JSON decoding the dominant portion. Heap was 2.66MB including 1.16MB profiler overhead; allocated total 720.13MB; 11 goroutines remained after load. The profiled1k/15s run accepted and reconciled 14,976 IDs, p99 21.253ms. No speculative pooling/custom parser or unsafe buffer reuse was introduced.

## Release checklist and risks

- Code builds; unit/schema/concurrent tests, vet, Linux race, three fuzz targets, zero-issue lint and actionlint pass.
- Source and compiled Linux receiver govulncheck scans report no vulnerabilities. This is Go executable/dependency evidence, not an OS image CVE certification.
- All Compose profiles, actual Vector validation and PowerShell script syntax pass.
- Final immutable image is staged, checksummed, deployed through TLS canary and progressive worker canaries; compatible rollback was exercised under traffic.
- Additive query aliases persist in the fresh-install template; existing mappings and actual Kibana data view bootstrap are verified.
- Daily retention/snapshot commands default to reviewable dry-run; snapshot cleanup preserves completed owned snapshots for at least 90days. Real restore passes.
- Every stage handoff links criterion evidence and operational limits. No unresolved local implementation check remains.

| Remaining limitation | Control and scope |
| --- | --- |
| One physical failure domain | Local process/quorum evidence only. Provision independent hosts/replicas and external snapshots, then repeat host/disk loss tests before production |
| Precentral Vector crash/permanent-response discard | Retain source files; halt/repair credentials, rescan reviewed files and reconcile every source ID |
| Synthetic compression and limited hardware | Use the 1k local envelope; measure actual source sizes, disk costs and replica overhead before production capacity promises |
| Generator shortfall/explicit rejection | Report actual offered and acknowledged rates; retry source-owned rejected/uncertain records with unchanged identity |
| Limited soak duration | Thirty minutes is completed; no 6h leak-free guarantee |
| Live source application unavailable | Reusable adapters and local PG tests delivered; integrate the actual owner's apps/DB before claiming their audit completeness |
| Replay/retention and privacy | Preserve manifests/ledgers, archive unresolved incidents before time/byte expiry, protect retained valid payloads; hash-only invalid data needs source repair |
| Remote deployment not performed | Workflows validated locally; production registry, credentials, real TLS, on-call destination and staging execution are separate inputs |

Normal operations, overload response, source recovery, controlled replay, retention, snapshots, rollout and rollback are documented in [operations](operations.md). Setup is in [DEVELOPMENT.md](../DEVELOPMENT.md); stage-by-stage records are in [implementation status](implementation-status/README.md).
