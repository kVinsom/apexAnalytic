# Full-system workload and recovery benchmarks

Status: proposed measurement scenarios using the existing load runner where it supports the required workload. Extensions are listed explicitly. Existing historical acceptance is documented in [release-report.md](../release-report.md).

## BEN-23 — Generator ceiling and evidence accounting (P0)

1. Benchmark generator preparation, JSON/gzip encoding, witness Sync, scheduling, and HTTP sending against a controlled endpoint before interpreting a target-system saturation result.
2. Sweep batch/worker settings within current limits: at most 128 events/request and 16 workers. Record requested schedule, actual offered rate, attempted rate, queue overflow, response outcomes, and generator CPU/disk pressure.
3. Verify `Offered = Attempted + GeneratorDropped`, `Attempted = Accepted + DefinitelyRejected + Uncertain`, and `Rejected = DefinitelyRejected + Uncertain` for completed runs.
4. The current command already rejects zero accepted work and incomplete reconciliation. Add workload-policy gates for achieved-rate tolerance, drop/rejection budgets, and latency/freshness before calling a run a release pass.
5. Missing scheduled opportunities must not disappear behind a low GeneratorDropped count. Report achieved rate and scheduler deficit separately.
6. Verify every accepted identity/content. A controlled endpoint without ES evidence is a generator-only experiment and needs a dedicated harness, not a fabricated successful full-system report.

## BEN-24 — Ordinary-load baseline (P1)

1. Use the documented 1,000 offered events/s, six categories, current batch/payload mix, and 30-minute duration as a reproducible local starting point.
2. Record the exact candidate, fixture, compression ratio, ingress path, broker/ES settings, machine/VM limits, and unrelated activity. Warm up separately and then measure a clean baseline window.
3. Measure accepted/rejected/uncertain/dropped populations, request latency percentiles, search canary, per-group/partition backlog, CPU/heap/RSS/goroutines, and disk growth.
4. Retain the existing local gates as scoped requirements: acceptance p99 below 2s and ordinary search-canary observations below 10s. Define the allowed rejection/drop budget before execution rather than inferring it after seeing results.
5. Reconcile all acknowledgments after a bounded drain. The historical 1,799,488 matching events are prior evidence, not the result of this new case.

## BEN-25 — Saturation curve and short overload (P1)

1. Increase offered load in bounded steps from below the baseline until backlog, error budget, freshness, or resource gates fail. Stop at declared time/disk limits.
2. Plot actual offered and accepted rates, rejection/uncertainty, p99, and backlog slope for each steady window.
3. Run the 20k-target short burst separately with explicit batch size and achieved rate, then return to ordinary load.
4. Require bounded backpressure and complete acknowledged-event reconciliation. A fast 429/503 response is not high successful-ingest throughput.
5. Define sustainable capacity as an identified workload meeting all predeclared correctness/SLO/backlog/resource gates, not the largest instantaneous HTTP request rate.

## BEN-26 — Noisy-source fairness and audit progress (P1)

1. Run one noisy site with protected ordinary and audit sources. Repeat with rotating credentials for the same site, skewed datasets/partitions, and multiple sources behind one network address.
2. Use separate immutable witnesses and per-site outcome/freshness summaries. Measure receiver admission and downstream progress independently.
3. Report per-site accepted events/s, rejection/uncertainty, audit/normal lag, search freshness, and recovery under the same offered populations.
4. Current per-site request slots do not automatically guarantee downstream ES latency isolation. Declare the intended fairness budget and reject evidence that hides a starved source inside aggregate throughput.
5. The existing runner supports one selected site per process; coordinate multiple processes and record their shared clock/window and total generator resource usage.

## BEN-27 — Outage recovery while traffic continues (P1)

1. Inject one owned bounded outage at a time: ES unavailable, broker unavailable/quorum loss, or receiver unavailable with retained source input.
2. Record the exact failure/recovery milestones, accepted/source populations, starting backlog, continuing arrival rate, and actual processing rate after recovery.
3. Compare measured drain with `backlog / (processing_rate - ongoing_arrival_rate)` only when processing exceeds arrivals. Inspect busiest partitions, not only aggregate lag.
4. Measure recovery to searchable evidence, normal resource usage, and stable backlog. The historical short-overload five-minute gate applies only to its stated workload/fault duration.
5. Include storage/time/byte-retention headroom. If a record was never centrally acknowledged, reconcile it against its retained-source obligation rather than silently excluding it from source durability claims.

## BEN-28 — Deployment and maintenance under load (P2)

1. Run a representative fixed arrival stream while updating/rolling back receiver and workers, then separately while taking snapshots or applying safe retention.
2. Use two identified compatible builds and the same workload/corpus; repeating one image only measures operational replacement overhead.
3. Measure acceptance/search latency, rejections/uncertainty, group rebalances, backlog peaks, recovery time, and operation duration.
4. Reconcile every acknowledgment and verify route/image/state/manifest agreement. A faster rollout with uncertain routing or unsafe offsets fails regardless of timing.
5. Keep one disturbance per initial experiment; combinations belong in a later explicitly labeled scenario.

## BEN-29 — Endurance and resource-growth trends (P2)

1. After ordinary correctness/capacity checks pass, run a separately budgeted six-hour workload including representative source sizes, repeated small faults, credential rotation, and date-bucket transitions where applicable.
2. Compare equal-load windows after warm-up and recovery for heap/RSS, goroutines, descriptors, connections, queues, disk growth, GC, and reconciliation duration.
3. Separate intentional retained-data growth from leaks. Define absolute limits and acceptable trends before execution.
4. Capture profiles in short labeled intervals and keep their overhead out of the unprofiled reference comparison.
5. Existing 30-minute measurements cannot establish this case. Record a run as incomplete if evidence scanning, storage budgets, or required windows were not completed.

## BEN-30 — Compression, topology, and durability cost matrix (P2)

1. Compare plain/gzip and realistic versus highly compressible input as separate controlled factors.
2. Compare declared Kafka RF/ISR, ES shard/replica/refresh, TLS ingress, and actual storage hardware profiles without weakening acknowledgment semantics.
3. Avoid a full Cartesian explosion: start from the supported baseline, vary one factor, then test only combinations suggested by observed interactions.
4. Report throughput, request/search latency, CPU/disk/network amplification, free-space budget, and recovery for each topology.
5. Distinguish same-host replica cost from independent failure-domain behavior. A small Go parser benchmark cannot predict production capacity from these dimensions.
