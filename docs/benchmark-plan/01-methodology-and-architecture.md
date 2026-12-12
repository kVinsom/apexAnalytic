# Benchmark methodology, architecture, and algorithms

Status: proposed engineering rules for the benchmark implementation. Read the [inventory and guarantees](00-START-HERE.md) first.

## 1. Separate measurement layers

| Layer | Included work | Excluded claim | Placement |
| --- | --- | --- | --- |
| Pure CPU | Parsing, canonicalization, hashing, normalization | Network, fsync, durable event throughput | Package `benchmark_test.go` |
| Component | Real handler/worker/client logic with bounded synthetic dependency | Actual broker/ES performance | Package benchmarks with named fake transport/publisher |
| Local durable storage | Real append, Sync, ledger/file scanning on a declared filesystem | Physical host-loss survival, production disk IOPS | Explicit storage benchmark selection |
| Real dependency | Broker-confirmed publish, actual ES responses, PostgreSQL transactions | Complete source-to-search performance | Separate opt-in dependency benchmark suite |
| Full system | Source or receiver ingress through declared downstream boundary | Different topology/hardware/workload | Arrival-rate runner plus reconciliation and metrics |

Proposed files belong beside the measured implementation. Reuse existing interfaces (`Publisher`, `BatchPublisher`, `Sink`, HTTP transport) and small fixture builders. Avoid copying production algorithms into a benchmark-only faster implementation.

## 2. Fixture architecture

1. Generate a bounded corpus once from a recorded seed. Record serialized byte counts, category, field count, nesting, attribute count, and compression ratio.
2. Include small valid events, approximately 1KiB and 4KiB messages, a legal near-32KiB message, near-event-limit payloads, mixed Unicode, stack traces, and realistic attributes.
3. Respect the complete contract: 64KiB event, 32KiB message, 128 total fields, depth 8, integral numeric attributes. A near-limit fixture must not accidentally fail a different limit.
4. Hold occurrence/created timestamps fixed for pure functions. For time-sensitive worker/replay cases, capture a valid run timestamp once outside measurement and record it; avoid a historical timestamp that expires after 30 days.
5. Keep immutable input bytes shareable and mutable maps/output buffers private to each worker. Do not introduce races through benchmark fixtures.
6. Use fresh unique IDs for real create workloads and a declared duplicate/conflict ratio for retry workloads. Verify the generated population before timing.
7. Version changes to the corpus. A faster result on a different input distribution is not a code-speedup comparison.

## 3. Algorithm: structure one measurement

1. Define the question and one operation: one event, request, batch, fetched window, transaction, or complete ledger scan.
2. Build and validate input, dependency state, and expected outputs outside the timed region. Identify which request/response construction overhead remains in the chosen scope.
3. Warm the selected path if measuring steady state; label separate process-start/cold-state experiments instead of mixing them.
4. Measure actual production work with minimal bookkeeping. Collect local counters and bounded result samples; do not append one result to an ever-growing slice per iteration.
5. Stop measurement before expensive full reconciliation/cleanup unless those operations are explicitly the subject.
6. Validate all returned statuses, counts, identity/content samples, and owned-work completion. A benchmark must fail if it measured the wrong path.
7. Normalize metrics by the declared unit and preserve raw output. Perform a separate resource-bounded long run where per-operation validation samples alone cannot establish full delivery correctness.

For Go timing APIs, follow the official [testing package documentation](https://pkg.go.dev/testing): setup can be excluded with timer control; `ReportAllocs` exposes allocation cost; `SetBytes` describes bytes per operation; `ReportMetric` supplies explicit custom units. Parallel worker callbacks must not change the shared benchmark timer. Parallel ns/op is aggregate wall time divided by operations, not per-request tail latency.

The existing `b.N` style can be retained. Do not switch loop APIs solely to make a comparison appear faster; use the same harness on both revisions.

## 4. Metric definitions

| Metric | Denominator / meaning |
| --- | --- |
| `ns/op`, `B/op`, `allocs/op` | One explicitly named operation; allocated bytes are not resident heap |
| `ns/event`, `B/event`, `events/s` | Actual successfully processed events, with rejected/uncertain events reported separately |
| `MB/s` | Exact input bytes processed by one operation; identify raw versus compressed wire bytes |
| `requests/s`, `batch/s` | Requests/batches, not events unless batch size is explicit |
| acceptance p50/p95/p99 | Request submit to full HTTP response, with response populations identified |
| search freshness | Recorded event/ingress boundary to search visibility; label which boundary and sampling coverage |
| durable source latency | Complete `Logger.Write`, including its Sync |
| backlog/drain | Partition-aware outstanding work and elapsed recovery while arrivals continue |
| resource peak/trend | CPU, RSS, heap, goroutines, descriptors, disk, and queues over a declared window |

For a batch with N successful events, report `ns/event = ns/op / N` in addition to batch metrics. For mixed outcomes, report processed, accepted, quarantined, rejected, and uncertain counts separately. Do not normalize a fast-rejection workload as successful ingestion.

## 5. Algorithm: bound concurrency experiments

1. Select `GOMAXPROCS` and client/worker counts as separate dimensions.
2. For CPU paths, compare serial and controlled parallel runs without shared fixture locks that are absent in production.
3. For receiver admission, record outcomes by site; concurrency beyond 8 global or 2 per site may measure rejection rather than accepted throughput.
4. For partition processing, use 1/2/4/8/16 partition groups within the 128-record window, respecting the four-worker implementation limit.
5. Join all callbacks/workers before ending the sample. A benchmark ending after enqueue measures submission, not completion.
6. Check that queues, goroutines, file size, and result bookkeeping remain bounded across automatic benchmark calibration and repeated samples.

## 6. Algorithm: compare scaling rather than guess complexity

1. Vary one input dimension while holding others stable: serialized bytes, fields, credential position/count, batch size, partitions, retained DB rows, or ledger records.
2. Use a small geometric series of sizes and record time/event plus allocation/event.
3. Inspect whether observed cost per unit stays stable or increases. Treat this as measured scaling over the tested range, not a proof of asymptotic complexity.
4. Profile a representative slow case, form a specific bottleneck hypothesis, change one implementation factor, and repeat against an unchanged corpus.
5. Keep correctness and durability regressions passing. Never optimize an isolated helper by changing its caller-visible contract.

## 7. Measurement isolation

1. Use the same hardware, OS/VM, toolchain/build flags, CPU policy, memory limits, fixture, and dependency topology for comparisons.
2. Keep unrelated builds/tests/containers from competing with a timed baseline. Record unavoidable background activity.
3. Run race/coverage checks separately from authoritative performance samples. Instrumentation changes the experiment.
4. Keep profiled and unprofiled results distinct. Heap allocation, retained heap, and total RSS answer different questions.
5. Never clear system-wide caches or fill the host disk to manufacture a cold/full-storage case. Use isolated bounded volumes and explicitly named warm/cold scenarios.
