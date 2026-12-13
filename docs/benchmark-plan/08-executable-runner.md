# Executable benchmark sequence

The initial plan was documentation only. The working tree now includes a
versioned synthetic corpus, component and opt-in dependency benchmarks, and
`scripts/run-benchmarks.ps1`. This document describes selected implementations
and execution controls; it does not declare an unfinished run complete.

## Case selection and scope

| Cases | Executable selection |
| --- | --- |
| BEN-01–04 | Six categories and four message sizes; Unicode/deep/64KiB/parallel parsing; invalid rejection classes; independent SHA-256 wrap/hash witnesses; stored validation and composed path |
| BEN-05–06 | Plain/sparse/dense/nested redaction; access, journal and Docker cursors with independent IDs and duration/query checks |
| BEN-07–08 | Explicitly bounded real append/Sync, shared logger, frontend persistence/framing/rate rejection; build tag `benchmarkstorage` |
| BEN-09–15 | Full plain/gzip receiver batches, authentication position/rotation contention, joined callback adapter, bulk classifications/lookups/splits, bounded worker groups and safe prefixes, compression, histogram/scrape overhead |
| BEN-16 | Real confirmed Kafka publication and content reconciliation, RF1/RF3, 1/32/128/256 items; producer warmup excluded |
| BEN-17 | Real warm-index create, verified duplicates and conflicts at batch sizes 1/8/32; original source reconciled after attempts |
| BEN-18 | Transactional business/audit commit and empty/sparse pending claims with 100/10,000/100,000 retained rows in owned schemas; separately central-confirmed relay and indexed witness |
| BEN-19 | Manifest CPU scans at 1/100/1,000 entries; separate fresh/confirmed-skip real Kafka Apply including Sync and unchanged 10ms pacing |
| BEN-20 | Complete scripted and real ES reconciliation at 1/127/128/129/10,000 records, including final partial chunk |
| BEN-21 | Complete bounded 9,000-record Vector disk-buffer/checkpoint/rescan process experiment; total experiment time, not steady collector capacity |
| BEN-22 | Owned snapshot, isolated restore and content-validated search; separate retention/pruning dry-run checks |
| BEN-23 | Nine generator-only batch/worker settings against a bounded controlled receiver/mget fixture, reporting scheduler deficit separately from overflow |
| BEN-24 | Separate warmup, then 1,000 events/s for the specified 30 minutes, sampled resources/canary, full reconciliation |
| BEN-25 | Finite 500/1,500/3,000/6,000 steps, separate 20k-target burst at batch 128, then ordinary recovery |
| BEN-26 | Simultaneous noisy/protected/audit/rotating-credential senders with separate outcome ledgers and gates |
| BEN-27 | ES outage during continuing 1,000 events/s arrivals, recorded pause/recovery milestones and backlog samples |
| BEN-28 | TLS proxy traffic through two identified compatible images, rollback/rollforward and worker replacement |
| BEN-29 | Six-hour, 100 events/s representative mixed workload, three small ES faults, hourly overlap-token changes, search/resource samples and complete reconciliation |
| BEN-30 | Ordinary plain/gzip, realistic payload and TLS factors; RF3 confirmation cost is separately measured by BEN-16 |

This is a bounded selection, not every Cartesian combination in the original
specifications. Unmeasured extensions include independent failure domains,
alternative physical storage, every ES shard/replica setting, maintenance under
concurrent load, million-record scans, slow lease exhaustion, and a six-hour run
at 1,000 events/s. No such result should be inferred from these selected cases.

## Run and monitor

For a 20-minute total budget without running services, use the
[offline verification runner](../testing.md#offline-verification-within-20-minutes).
It uses one sample per local benchmark variant and a 15-minute mock workload.

```powershell
$run = Join-Path $PWD ('artifacts/benchmarks/full-' + [guid]::NewGuid().ToString('N'))
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run-benchmarks.ps1 -RunDirectory $run
Get-Content (Join-Path $run 'status.json')
```

The runner defaults to ten 2-second component samples at GOMAXPROCS=16, including
the legacy parser benchmark. It checks every expected variant and repetition
against [the checked-in inventory](../../scripts/benchmark-inventory.json).
BEN-12 labels mixed bulks by exact duplicate count, reports the actual fraction,
and includes a scripted one-millisecond multi-get delay. Durable
source writes use ten repetitions of 100 operations; frontend runs use ten
operations to preserve the real token-bucket contract. Dependency loops use
explicit bounded iteration counts. Replay Apply has three fixed samples;
Vector/snapshot/generator experiments are finite single-run observations, not
statistical comparisons. Profiling follows unprofiled CPU sampling and has
separate output. All executable binaries and the immutable app image are
prepared before authoritative CPU measurements.

Use `-ValidateRunner` in a fresh directory for a runner preflight. It checks the
component and real dependency inventories, the generator, and a five-second
rotating-credential smoke with resource sampling, then cleans up.

Use `-OrdinaryOnly` in a fresh directory to repeat BEN-24 directly after
correctness, candidate build and warmup. It uses the single-broker fixture and
runs the same 30-minute workload and acceptance gates as the full sequence.
`ordinary-passed` records that
outcome. The load report includes scheduled events and scheduler misses
separately from generated-event overflow.

Each run reserves a new directory and saves source hashes, toolchain, commands,
stage results, stdout/stderr, profiles, ledgers and resource/canary samples.
Docker stats has a five-second collection budget. A missed Docker sample
records an error alongside the Prometheus and search-canary results.
The full Windows run holds a temporary system wake request for its lifetime.
`status.json` distinguishes running, failed, preflight-passed and complete.
Creating an empty `STOP` file in that directory requests cancellation of only
owned child processes and restoration of the fault/fixture state. Failed logs
are retained. Existing run directories cannot be silently reused.

If the component stages finished and fixture startup failed, use a fresh
directory and pass `-ReuseComponentRun $previousRun`. The runner recompiles
the component binaries, compares their hashes and measurement settings, and
validates every required sample before reusing those results. It records the
original evidence location in each reused stage. Dependency and workload
stages run with the documented settings in the new directory.
Use `-PostgresPort 15433` if the default host port 15432 is occupied.

For a faster endurance check, use `-EnduranceMinutes 15`. The runner
labels that stage `BEN29-short` and schedules three five-second ES pauses
at minutes 1, 5, and 10, with credential changes every three minutes.
The full `BEN29` stage uses the six-hour schedule. If all earlier workload
gates passed in a prior run and its fixtures finished cleanup, specify
`-ReuseBeforeEnduranceRun $previousRun` in a fresh directory. The runner
references the passed stages and restarts the same application image for
warmup and endurance.

## Declared gates and budgets

Ordinary workload gates are at least 95% of requested offered rate, acceptance
p99 below 2s, sampled content-validating search canaries below 10s, at most 0.1%
combined rejection/generator overflow, and complete accepted-event
reconciliation. Overload results retain errors/drops without applying the
ordinary rejection budget. A failed ordinary/fairness gate stops promotion to
endurance rather than retrospectively relaxing the budget.

The six-hour profile is 100 events/s, distinct from the 30-minute 1,000 events/s
baseline. It exercises a single long-lived generator and rereads an atomically
replaced fixture credential file per request. Both credentials retain valid
overlap; this does not test forced revocation. Absolute sampled heap/goroutine
ceilings are 512MiB and 512 respectively. Each sample must contain fresh values
for both metrics from the receiver and both indexers. Sample starts may be at
most 45 seconds apart, including the edges of the offered window. Observation
runs in a separate process so it cannot delay Elasticsearch restoration. The
ordinary canary gate applies outside the recorded ES fault and the following
30-second recovery allowance. A successful canary must start within the next
45 seconds after that allowance. HTTP outcomes and resource ceilings apply
throughout the run. CPU/RSS/IO/network, disk headroom,
partition lag, heap and goroutines are retained for trend analysis, not a proof
that every possible leak is absent.

The runner preserves at least 40GiB free on C: and 60GiB on D:, and stops at
30GiB/25GiB growth respectively. It never fills a drive, clears global caches or
deletes historical application volumes. Temporary benchmark topics, indices,
snapshots and database schemas are owned and cleaned up; application Kafka/load
history and evidence remain retained. Only verified fixture projects are
stopped during final cleanup. The Docker Desktop engine is left running.

No A/B speedup or regression is inferred without a matching baseline/harness.
Repeated raw samples support a future pinned benchstat comparison and noise
calibration. A process still running, a failed gate or incomplete final scan is
not a successful benchmark result.
