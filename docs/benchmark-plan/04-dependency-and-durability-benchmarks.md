# Dependency and durable-state benchmark specifications

Status: proposed opt-in measurements. Use owned disposable topics/groups/indices/tables/volumes, a run manifest, bounded runtime and disk, and full cleanup. These cases must not run accidentally through a broad default `go test -bench . ./...` selection.

Use a proposed separate build tag such as `benchmarkintegration`, or an explicitly selected experiment runner. The tag does not yet exist. Keep correctness fault tests and performance loops separately invocable.

## BEN-16 — Real Kafka confirmed publication (P1)

1. **Target:** actual production publisher and client options against isolated Kafka.
2. **Matrix:** 1/32/128/256 events per publication; payload-size mix; concurrency bounded by client limits; RF1 local and separate RF3/ISR2 profiles.
3. **Operation:** submission through broker-confirmed completion, with unique valid identities and observed partitions/keys.
4. **Metrics:** confirmed events/s, bytes/s, batch latency distribution, buffered bytes/records, errors/uncertain outcomes, broker CPU/disk/network and ISR state.
5. **Checks:** read/reconcile confirmed records; acknowledgment and producer idempotence settings remain unchanged. An enqueue-only test must use a different name and cannot claim durable throughput.
6. **Comparison:** topology changes are separate experiments. Do not attribute RF1 versus RF3 cost solely to an application code change.

## BEN-17 — Real Elasticsearch create and duplicate workload (P1)

1. **Target:** production `Client.Bulk` with actual template, daily routing, create operations, and conflict verification.
2. **Matrix:** batch sizes within the implemented limits; payload size/cardinality; fresh creates versus declared duplicate/conflict ratios; warm indices with documented shard/replica/refresh settings.
3. **Metrics:** successfully indexed events/s, bulk latency, duplicate lookup rate, 429/retry rate, CPU/heap/RSS, disk growth, merge pressure, and search freshness separately.
4. **Checks:** new-create input uses unique IDs; duplicates retain original content; conflicting content is accounted for; no old documents satisfy expectations for a new population.
5. **State control:** give each repeated experiment a fresh owned dataset or equivalent documented index history. Index creation/cold mapping cost is a separately named case.

## BEN-18 — PostgreSQL audit enqueue and leased relay (P1)

1. **Targets:** `outbox.Enqueue` plus transaction commit, and separately `Store.Relay` through central confirmation and mark-delivered.
2. **Matrix:** pending/retained delivered row counts such as 100/10,000/100,000; many entities versus one hot entity; 1/10/100 claim limits; controlled relay concurrency.
3. **Metrics:** committed audit rows/s, transaction latency, claim latency, delivered rows/s, DB lock wait/CPU/IO, query plan, lease expiry/retry counts.
4. **Checks:** same-transaction business/audit invariant, per-entity head ordering, stable retry content, and current-owner mark. A no-op delivery callback only measures claim/mark overhead and must be named accordingly.
5. **Bounds:** reset/grow database state intentionally between repetitions; do not benchmark an ever-emptying queue as sustained throughput. Slow batches must account for the existing 60-second leases.

## BEN-19 — Replay manifest and durable ledger work (P1)

1. **Targets:** `replay.Load` separately from real `replay.Apply`.
2. **Matrix:** 1/100/1,000 manifest entries; fresh apply, partially confirmed ledger, fully confirmed skip; ordinary/audit destinations; bounded existing ledger lengths.
3. **Operation:** load one manifest, or account for one bounded replay selection including required attempt/confirmation Sync and configured pacing.
4. **Metrics:** scan records/s, B/op/allocs/op for parsing, confirmed replay events/s, Sync count/latency, skip rate, total duration.
5. **Checks:** stable identity/target, no skipped uncertainty, correct routing, complete durable accounting. Use a new owned ledger for fresh-apply repetitions; reusing a confirmed ledger would benchmark skips instead.
6. **Interpretation:** the minimum 10ms pacing interval intentionally limits a sequential replay stream to approximately 100 new attempts/s before other costs. Keep that policy in measured Apply runs; isolate parsing/ledger overhead when investigating CPU cost.

## BEN-20 — Streaming reconciliation throughput (P1)

1. **Target:** `oracle.Reconcile`; separate scripted HTTP component and real ES `_mget` experiment.
2. **Matrix:** 1/127/128/129/10,000 records, then explicitly selected larger ledgers up to the historical million-record range; small/large expected documents; all found versus a controlled pending subset.
3. **Operation:** a complete finite ledger scan/reconciliation, including the final partial chunk. Files and response corpus are prepared outside timing.
4. **Metrics:** complete records/s, requests/scan, peak heap/RSS, bytes read, full-scan duration and retries. Pending-case timing includes documented 500ms polling and repeated scanning; do not compare it to an all-found scan as equivalent CPU work.
5. **Checks:** exact expected/indexed/pending/corrupt totals; injected corrupt content fails verification; deadline includes scanning the full ledger.
6. **Bounds:** use explicit iteration counts for large I/O scans and finite files; avoid repeated unbounded fake-response allocations masking the measured component.

## BEN-21 — Vector collection and durable-buffer throughput (P2)

1. **Target:** the actual pinned Vector file source, transform, disk buffer, and sink configuration.
2. **Matrix:** source file count, record size, rotation pattern, normal sink versus bounded outage, normal checkpoint resume versus retained rescan.
3. **Metrics:** source records read/s, sink-confirmed events/s, disk-buffer occupancy, source lag, Vector CPU/RSS, raw/wire bytes, drain and rescan duration.
4. **Checks:** independent source population reconciles; automatic recovery and explicit rescan recovery have separate results; discarded and malformed records are accounted for.
5. **Interpretation:** a controlled HTTP sink measures collector behavior. A full Kafka/ES path is a different experiment; neither the configured 27GB buffer nor a small full-buffer fixture proves production storage capacity.

## BEN-22 — Maintenance cost and restore time (P2)

1. **Targets:** actual retention inventory/selection, snapshot creation, snapshot pruning, isolated restore, and aliases where relevant.
2. **Matrix:** owned index/snapshot count, dataset size, warm/cold restore target; quiet stack versus ordinary concurrent load.
3. **Metrics:** operation duration, inventory response bytes, copied/restored data, disk/CPU/network, concurrent ingest/search impact, restore-to-search time.
4. **Checks:** dry-run mutates nothing; only selected owned expired data can be removed; completed restore has validated content and mappings; HTTP 200 alone is insufficient snapshot/restore success evidence.
5. **Bounds:** schedule finite runs with prepared disposable data. Local-volume timings do not establish remote-backup RTO or host-loss recovery.
