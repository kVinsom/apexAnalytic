# Project review — 17 November 2026

The subsequent fixes and regression coverage are recorded in
[Review fix verification](review-fix-verification.md). This report preserves
the original findings and evidence.

The review found **18 actionable issues: six P1 and twelve P2**. Seven findings
were reproduced with offline diagnostics against the current implementation or
the runner's actual validation functions. The other findings are identified as
static analysis, algorithm analysis, or conditional portability failures below.
No production implementation or existing test was changed by this review.

P1 means a delivery/privacy/recovery defect to fix before relying on the affected
guarantee. P2 means a correctness, performance, verification, or operational issue
that should be addressed in the next implementation pass. These priorities do
not claim that every failure has occurred in the running deployment.

The review covered the receiver, parser/canonicalization, Kafka adapter,
production poll/commit loop, worker and Elasticsearch client, sources/frontend,
outbox, replay, oracle, storage, deployment, monitoring, Compose/CI, tests, and
the executable benchmark matrix, including the newly added `bulk_test.go` and
`event_test.go`. Documentation and prior review findings were checked against
the current source. Known same-host durability limits and the documented Vector
retained-source recovery requirement are not presented as newly discovered bugs.

## P1 findings

### R01 — A valid event can become an unrecoverable hash-only quarantine after acceptance

**Reproduced.** Locations: [event.go](../internal/event/event.go), lines 75–77,
105–109, 258–275; [handler.go](../internal/ingest/handler.go), lines 205–213;
[worker.go](../internal/indexer/worker.go), lines 104–105 and 148–151.

`Parse` bounds the incoming JSON, but `Wrap` and `Validate` serialize the typed
event using Go's HTML escaping. A message containing 32,768 literal `<`
characters passes the message and input limits: the diagnostic input was
33,054 bytes. Its stored envelope was 197,147 bytes. `Validate` then returned
`event_too_large`; the worker also has a 128 KiB envelope ceiling.

The diagnostic drove the real handler and worker through a confirming publisher:
HTTP **204**, one completed worker record, DLQ reason
`invalid_stored_envelope`, and **no Original payload**. Thus a valid source event
is converted into hash-only quarantine after central acknowledgment. This is
different from intentionally quarantining an invalid source event.

Define one serialization/size contract that is closed under Parse → Wrap →
Validate, enforce it before acknowledgment, and retain consistent fingerprint
semantics. Do not silently change existing fingerprints as an optimization.
Add literal `<`, `>`, `&`, U+2028/U+2029, and boundary-size regression seeds. The
current parser fuzz invariant is useful, but short random fuzzing did not supply
this large structured case. BEN-01's near-64-KiB case pads JSON with whitespace;
it does not exercise canonical expansion.

### R02 — Reopening a source file with a partial tail corrupts the next acknowledged record

**Reproduced.** Location: [source.go](../pkg/source/source.go), lines 28–33 and
95–106.

`Open` unconditionally uses append mode. It does not inspect or repair an
incomplete last line left by a crash or partial write. The next `Write` appends
its full event directly after that prefix and returns success after `Sync`.

The diagnostic precreated a file containing `{"schema_version":`, reopened it,
and wrote a valid event. `Write` acknowledged ID `review`, but the resulting
NDJSON line was not valid JSON. A line-based collector cannot recover the newly
acknowledged event from that line. The same boundary exists after a short write
error if the logger is reused without recovering its tail.

Recover or reject an incomplete tail before further successful appends; define
exclusive file ownership and behavior after write failure. Add crash-tail and
partial-write fault tests, not just successful append/Sync tests. BEN-07 always
starts from an empty file and cannot detect this defect.

### R03 — Typed attribute containers bypass source text redaction

**Reproduced.** Location: [source.go](../pkg/source/source.go), lines 38–60 and
85–93.

`clean` recursively handles only `map[string]any` and `[]any`. Ordinary Go
values such as `map[string]string`, `[]string`, and structs fall through
unchanged. JSON serialization subsequently accepts them. The parser checks
secret *keys*, not recognizable secrets inside these string values.

Both `map[string]string{"note":"Bearer typed-map-sentinel"}` and
`[]string{"token=typed-slice-sentinel"}` were persisted without redaction and
`Write` succeeded. This uses the same recognizable patterns that are redacted
in supported container types; it is not a demand to detect arbitrary secrets.

Normalize supported JSON values into a bounded representation before cleaning,
or reject unsupported container types explicitly. Preserve integer precision,
caller immutability, depth limits, and cycle/error handling. Extend
`redaction_test.go` and BEN-05 beyond the two currently handled container types.

### R04 — Snapshot and restore commands report success for failed shard results

**Reproduced with a scripted local endpoint and the already-built storage
binary.** Locations: [storage.go](../internal/storage/storage.go), lines 98–120;
[storage CLI](../cmd/storage/main.go), lines 69–75 and 81–86.

The client treats any HTTP 2xx response as success. Snapshot creation does not
require `snapshot.state == SUCCESS` or inspect failed shards; restore does not
check its shard result. Both commands exited **0** when supplied HTTP 200 with
one failed shard. The snapshot diagnostic also observed the subsequent
`GET /_snapshot/review-fixture/_all`: the CLI proceeded into pruning after a
partial backup.

Validate semantic completion and shard results before returning success or
pruning backups. Add partial/failed/malformed completion cases to the actual
storage API and CLI tests. BEN-22 independently checks snapshot state but calls
`Request` directly, so its passing result does not validate the production
`Snapshot` method's failure handling.

### R05 — A failed indexing window rewinds partitions whose work already succeeded

**Static finding, checked against the pinned franz-go SetOffsets implementation.**
Location: [run.go](../internal/app/run.go), lines 98–116.

The worker returns independent safe prefixes and the app commits them. On any
`workErr`, however, the rewind map uses the first record of **every** partition
in the original poll. It does not remove committed records or healthy
partitions. `SetOffsets` resumes fetching at those supplied offsets.

For a poll containing failing partition A and successful partition B, B is
committed and then rewound. Repeated failures in shared windows repeatedly
reindex B, amplify duplicate lookups, and can prevent its later records from
progressing. Even within A, already completed prefixes are needlessly repeated.
This defeats the intended partition isolation.

Distinguish commit uncertainty from item-processing failure. After a successful
commit, rewind only the first unfinished delivered record in each affected
partition. Preserve conservative replay on a genuinely uncertain commit.
Exercise several poll iterations with a persistently failing partition and
assert that the other partition reaches later offsets. The existing independent
prefix model and BEN-13 stop at `ProcessPartitions`; neither executes this loop.

### R06 — Rollback failures are ignored, including rollback with an expired context

**Static finding.** Locations: [deploy.go](../internal/deploy/deploy.go), lines
230–234 and 259–261; [workers.go](../internal/deploy/workers.go), lines 43–52 and
78–80; [deploy CLI](../cmd/deploy/main.go), three-minute operation context.

Both restoration closures discard errors. Their Docker commands reuse the
forward operation's context. If that deadline expires after switching a route
or replacing a worker, rollback commands are invoked with an already expired
context and cannot restore the old deployment. Nevertheless, error messages
state that routing was rolled back or previous images restored. A failed route
file write/reload is similarly suppressed.

Use a separate bounded cleanup context, return/join restoration errors, and
verify actual route/image/state agreement before claiming rollback succeeded.
Add failure injection after switching, during manifest persistence, and during
restoration itself. Successful rollout traffic and the certificate/file helper
test do not cover these failure paths.

## P2 findings

### R07 — Duplicate verification adds one sequential HTTP request per conflict

**Algorithm analysis.** Location: [client.go](../internal/elasticsearch/client.go),
lines 100–124.

Every 409 in a bulk response immediately performs a synchronous GET before the
next item is examined. A duplicate batch of 32 needs 33 HTTP requests, with the
32 lookups serialized within that worker. This becomes especially expensive
during replay and the rewind behavior in R05. If cumulative lookup latency
exceeds the 30-second processing window, no completion is returned from that
bulk call, so the same duplicate batch may repeatedly fail to progress.

Use a bounded `_mget` for conflicted items and map results back to their original
positions, retaining full envelope validation and per-item dispositions. Add a
latency-bearing duplicate benchmark; BEN-12's zero-latency transport measures
local overhead and call count, not the serial network penalty. No speedup has
been measured by this review.

### R08 — Outbox claim batches can outlive their leases before later rows are sent

**Static finding.** Location: [outbox.go](../internal/outbox/outbox.go), lines
44–50 and 79–93.

Up to 100 rows receive a 60-second lease at once, then delivery callbacks run
serially. The loop neither renews nor checks ownership before each later send.
With successful 15-second deliveries, later rows are reached after their leases
expire. Another relay may reclaim them while the original relay still invokes
delivery. Ownership is checked only *after* that external side effect, causing
avoidable concurrent duplicates and failed accounting/progress.

Size claims to a bounded delivery budget, renew leases with fencing, or claim
smaller batches and verify ownership before delivery. At-least-once delivery
still requires duplicate tolerance; the fix should not claim exactly-once
delivery. Add a controlled slow-delivery/reclaim test. Current real relay
benchmarking uses limit 1 and does not cover batch lease exhaustion.

### R09 — Outbox idle polling grows with all retained delivered rows

**Algorithm/schema analysis.** Location: [outbox.go](../internal/outbox/outbox.go),
lines 13–16 and 44–48; [benchmark_test.go](../integration/benchmark_test.go),
lines 312–389.

The schema has only an ID primary key and `(entity_id, sequence)` uniqueness.
Neither excludes delivered rows. A claim with no pending work must inspect the
retained population to establish that no eligible row exists. Retaining more
historical delivered rows therefore increases empty-poll work as well as claim
filtering costs.

Evaluate a partial pending-row index, such as `(entity_id, sequence) WHERE
delivered_at IS NULL`, and verify it with EXPLAIN/ANALYZE on realistic retained
history. BEN-18 varies retained-row count only for enqueue/commit; its separately
timed relay has no seeded delivered history. Add empty and sparse pending-queue
claim measurements at the retained-history sizes. The review did not run a new
database query-plan experiment or assign an unmeasured latency estimate.

### R10 — Parser accepts case aliases that bypass the unknown/duplicate-field policy

**Reproduced.** Location: [event.go](../internal/event/event.go), lines 105–109
and 153–165.

The duplicate-key pass uses exact spelling, while Go's struct decoder matches
field names case-insensitively. Consequently,
`"service":{"name":"review","Name":"overwritten"}` passes both checks
and yields service name `overwritten`. The published schema rejects the extra
property, and the documented unknown-field rule is not enforced by the runtime.

Validate exact allowed names in typed objects, while preserving arbitrary
case-sensitive attribute names. Add raw JSON alias/collision tests, including
identity, category, and service fields; generating inputs solely from typed Go
events cannot express this failure.

### R11 — DLQ sampling converts fetch failures into a healthy zero age

**Static finding; remains unresolved from the earlier testing review.** Location:
[dlq.go](../internal/ops/dlq.go), lines 19–36; [ops CLI](../cmd/ops/main.go),
lines 101–105.

`OldestRetained` ignores fetch errors and local per-partition deadline failures.
It checks only the outer context. Empty results caused by a failed/slow fetch
can therefore return `(0, nil)` while the three-second outer context is still
live. The caller stores that zero as the latest DLQ age, hiding an unknown
sampling state as empty/young history.

Check fetch errors and distinguish a proven empty partition from an incomplete
sample. Export sampler health/staleness and retain the last valid age without
presenting it as fresh. Add unknown-topic, authorization, transport failure,
empty-partition, and delayed-fetch cases.

### R12 — Alert integration test can pass using an old receipt

**Static assertion defect; remains unresolved from the earlier testing review.**
Location: [alerts_test.go](../integration/alerts_test.go), lines 62–73.

After observing a currently firing Prometheus alert, the test searches the
entire persistent ops history for the alert name. An old firing or resolved
receipt satisfies the check even if Alertmanager's current delivery path is
broken. The persistent volume is intentionally retained between runs.

Record the starting history position/time, require a new firing receipt for the
current target/incident, and include a negative control that disables current
delivery while old receipts remain. The ops receiver currently discards most
labels, so preserve enough identity to correlate the receipt. A passing
historical test run cannot independently prove current alert delivery.

### R13 — Benchmark completion checks do not require the selected benchmark inventory

**Reproduced using the runner's actual Run-Step function with inert process
adapters.** Location: [run-benchmarks.ps1](../scripts/run-benchmarks.ps1), lines
84–91 and 167–177.

The gate checks one required regex and repetition counts only for names that
appeared. It never compares results to a full expected set. A fabricated log
containing ten samples of one BEN-01 case and no other component families was
accepted as `passed`. Removing or skipping an entire required family can thus
silently reduce a purported full run.

Maintain and validate the exact expected family/variant/CPU/sample inventory,
including explicit skip/failure handling. Add negative controls for a missing
family, missing variant, duplicate/missing sample, and no benchmark output.

### R14 — Endurance resource gates accept missing heap and worker metrics

**Reproduced using the runner's actual Assert-Load function.** Location:
[run-benchmarks.ps1](../scripts/run-benchmarks.ps1), lines 113–116.

BEN-29 requires only that the aggregate list of matching metric points is
nonempty. One small `go_goroutines` point from the receiver passed the gate with
no heap samples and no indexer/audit-worker samples. Missing or stale samples
can therefore conceal violations of the declared resource ceilings.

Require both metrics for every expected process in each required sampling
window, validate timestamps/freshness, and fail or explicitly invalidate missing
evidence. Verify sampler failures with controlled negative cases. This does not
assert that metrics are missing in the active run; it establishes that its gate
cannot prove completeness.

### R15 — Synchronous observation can extend faults and invalidate endurance gating

**Static scheduling finding.** Location:
[run-benchmarks.ps1](../scripts/run-benchmarks.ps1), lines 96–101, 127 and 203.

The same control loop first executes synchronous Prometheus/canary/Docker
sampling and only then executes disturbance recovery. If a five-second ES pause
is active when the next sample becomes due, the canary waits for ES while the
unpause callback cannot run until sampling returns. The intended short fault
can be extended through the canary timeout and resource collection. BEN-29
then applies its ordinary successful/<10-second canary gate to every sample,
including those inside intentionally injected faults.

Give fault restoration an independent bounded owner/deadline and record actual
start/end times. Define fault-window and recovery-window policies before the
run; do not relax a failed gate after observing results. Add a fake-clock/slow
sampler scheduling test before repeating a six-hour run. The active experiment
must be interpreted using its actual milestones and sample coverage.

### R16 — Docker-host HTTP fixtures are not portable to the declared Linux CI host

**Conditional portability finding; remote CI was not run.** Locations:
[vector_test.go](../integration/vector_test.go), lines 94 and 104;
[vector_buffer_test.go](../integration/vector_buffer_test.go), lines 101, 109
and 194; [ci.yml](../.github/workflows/ci.yml), lines 10 and 50–57.

The fixtures connect from containers to `host.docker.internal`, but their
`docker run` commands supply no host mapping. They work on the tested Docker
Desktop environment. On a Linux Docker Engine host without that predefined
hostname, the HTTP fixture is unreachable; the GitHub Ubuntu job enables these
tests and will fail in that environment before exercising the intended fault.

Add an explicit supported host-gateway mapping or run the HTTP fixture in the
same owned Docker network. Verify reachability from the actual container before
fault assertions, then execute the Linux CI lane. Keep Windows success distinct
from Linux portability evidence.

### R17 — Bulk benchmark duplicate-percentage names describe different workloads

**Arithmetic finding in the newly added benchmark.** Location:
[bulk_test.go](../internal/benchmarks/bulk_test.go), lines 23–38.

Ceiling division creates these actual duplicate fractions:

| Batch | `duplicate-1` | `duplicate-10` | `duplicate-100` |
| --- | ---: | ---: | ---: |
| 1 | 100% | 100% | 100% |
| 8 | 12.5% | 12.5% | 100% |
| 32 | 3.125% | 12.5% | 100% |

The first two labels often measure identical workloads, and the requested
percentage changes with batch size. Call-count metrics reveal the rounding but
do not make these 1%/10% comparisons valid. Use a deterministic multi-batch
schedule large enough to represent the desired fraction, or name cases by the
actual duplicate count/fraction. Preserve the existing raw evidence and identify
this workload difference when comparing future corrected benchmarks.

### R18 — Documented source-recovery completion command cannot run unattended

**Static CLI binding finding.** Location:
[recover-source.ps1](../scripts/recover-source.ps1), lines 1–3 and 11;
[operations.md](operations.md), source recovery commands.

The documented `./scripts/recover-source.ps1 -Complete` invocation omits
`-Pattern`, but the script declares Pattern mandatory and validates it before
handling Complete. It prompts for input or fails in a noninteractive session
instead of restoring normal collection as documented.

Use separate parameter sets or require Pattern only when initiating a rescan.
Test both command forms with an inert Docker adapter, including noninteractive
invocation and failed stop/start outcomes.

## Performance work after correctness fixes

The clearest algorithmic priorities are eliminating unnecessary rewind/replay
(R05), batching duplicate verification (R07), and indexing/measuring the pending
outbox query (R09). These change avoidable work, not delivery guarantees.

The normal indexing path also validates each envelope in `Worker.Process` and
again in `Client.Bulk`. Each validation marshals the event, invokes the parser's
multiple JSON passes, and recomputes hashes. Consider a validated internal type
or a narrow trusted handoff after profiling, retaining validation at untrusted
boundaries. This is an optimization candidate, not a measured speedup or a
recommendation to remove integrity checks.

Keep benchmark timing advisory until a matching baseline and noise calibration
exist. The current run cannot support an A/B regression claim. BEN-12's scripted
transport includes no real network latency; BEN-18's retained history does not
exercise relay scans; BEN-13 omits the production consumer loop. Their measured
boundaries should guide which performance conclusions are justified.

## Test and architecture follow-up

The existing suite provides useful exact-limit tests, independently calculated
identity witnesses, bounded worker models, callback schedules, and real fault
fixtures. Passing those tests does not cover the newly demonstrated behaviors.
Prefer targeted regressions for R01–R06 before adding broader random scenarios.

The following remain contract/coverage decisions rather than confirmed defects:

- Replay ledger confirmation is keyed only by ID/fingerprint; operation/topic
  scope is not enforced. Decide whether cross-operation reuse is allowed and
  test that contract explicitly.
- Audit ordering is documented as a source/entity obligation. Identity-keyed
  Kafka records and separate workers do not establish global or downstream
  per-entity order. Do not widen the guarantee based on the current claim test.
- Per-site admission limits are caps, not dedicated reserved capacity for every
  site or same-site audit traffic. Fairness should be measured for the actual
  competing populations and downstream resource limits.
- The outbox SQL example still differs from the Go schema and expiry predicate;
  synchronize the example before presenting it as an interchangeable integration.
- Benchmark-only build tags are not compiled by ordinary `go test ./...` CI.
  Add a bounded compile/smoke lane for the selected harness, without making every
  PR execute destructive dependency faults or a six-hour workload.

## Evidence and limits

Offline reproduction artifacts are in
[artifacts/project-review-20261117](../artifacts/project-review-20261117):

- [source-results.json](../artifacts/project-review-20261117/source-results.json):
  R01/R02/R03/R10, including actual handler and worker execution for R01.
- [storage-results.json](../artifacts/project-review-20261117/storage-results.json):
  R04, scripted snapshot/restore shard failures and the pruning inventory call.
- [gate-results.json](../artifacts/project-review-20261117/gate-results.json):
  R13/R14, original PowerShell validation functions with controlled input.
- `_checks/main.go`, `reproduce-storage.ps1`, and `reproduce-gates.ps1`: retained
  diagnostic sources. `_checks` is intentionally excluded from ordinary `./...`
  discovery. The observations reproduce defects; their successful execution
  does not mean the application behavior is correct.
- [source-comparison.json](../artifacts/project-review-20261117/source-comparison.json):
  104 recorded source/config/harness files matched the active benchmark run's
  hashes at the review check.

The full benchmark run's last heartbeat was `BEN-components` at
2026-11-17T17:27:43Z. The final process check at 20:59 UTC found neither its
runner nor its recorded child process; output had stopped at 17:27:42 UTC.
Its `running` status is stale, its termination cause is unknown, and the run is
**incomplete**. There is no completed baseline or endurance result for this run.
The observation is recorded separately in `project-review-observation.json`
and the run README; the original status and measurements were preserved.
Its existing uncached correctness stage passed before these diagnostics.
This review did not rerun the full fault suite, race suite, six-hour
workload, or remote GitHub workflows. No live service was paused or replaced for
the review.

Three brief diagnostic compilation windows are recorded in the active run as
`project-review-overlap*.json`. The first interval was conservatively recovered
from diagnostic file timestamps after a sharing-locked log read. The affected
component timing samples must be treated as contaminated/repeated before use
in a performance comparison; do not discard results merely for being slow.
The running benchmark's later completion or gate outcomes must be checked
separately. No production-capacity or completed-endurance claim is made here.
