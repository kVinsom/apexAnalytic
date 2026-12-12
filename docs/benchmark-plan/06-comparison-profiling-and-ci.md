# Benchmark execution, comparison, profiling, and CI

Status: procedures for future execution. No command in this document was run to collect new performance data during this documentation task. Only `BenchmarkParse` currently exists; broader names in this plan must be implemented before selection.

## 1. Run the existing benchmark

Run from the repository root with the toolchain pinned by `go.mod`.

```powershell
go test ./internal/event -run '^$' -bench '^BenchmarkParse$' -benchmem -benchtime=2s -count=10
```

This selects the current parser benchmark and suppresses ordinary test execution for that measurement command. Run correctness checks separately before accepting performance results. No benchmark duration can guarantee a statistically decisive result on a noisy machine.

Record raw results in a new experiment directory. The following example reserves a unique directory; run it separately in each prepared baseline/candidate checkout and preserve the printed path:

```powershell
$benchRun = Join-Path 'artifacts/benchmarks' ([guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $benchRun -ErrorAction Stop | Out-Null
go version | Set-Content -Encoding utf8 (Join-Path $benchRun 'go-version.txt')
go env GOOS GOARCH GOTOOLCHAIN | Set-Content -Encoding utf8 (Join-Path $benchRun 'go-env.txt')
go test ./internal/event -run '^$' -bench '^BenchmarkParse$' -benchmem -benchtime=2s -count=10 | Tee-Object -FilePath (Join-Path $benchRun 'raw.txt')
if ($LASTEXITCODE -ne 0) { throw 'Benchmark failed; preserve diagnostics and do not compare as a successful sample' }
Write-Output $benchRun
```

Record the runtime `GOMAXPROCS`/selected `-cpu` value in the experiment manifest explicitly; the toolchain environment query above is not a full runtime configuration report. Capture the runtime value through the harness or select an explicit `-cpu` setting. Do not silently change the workload or toolchain between revisions.

For implemented parallel CPU cases, run a separate sweep such as `-cpu=1,2,4,8`. Keep each CPU setting distinct; a serial benchmark with `-cpu=8` does not automatically become a concurrent workload.

## 2. Algorithm: trustworthy baseline/candidate comparison

1. Identify baseline A and candidate B by source/config digest. The current tree has uncommitted work, so a commit ID alone may not identify the measured source.
2. Use identical benchmark implementation, names, corpus, toolchain, build flags, machine, and workload settings. When adding a benchmark, run the same new harness against both implementations.
3. Compile outside the timed experiment and warm the chosen state consistently. Avoid simultaneous A/B runs competing for resources.
4. Collect repeated samples in balanced A/B order on the same runner to reduce drift; preserve order, temperatures/resource activity where available, and every sample.
5. Feed compatible raw Go benchmark output into a recorded, pinned benchstat installation. Do not use an unrecorded moving `@latest` version for a retained baseline.
6. Compare each matching case/metric/CPU setting. Inspect medians, uncertainty, sample count, and practical effect; investigate outliers rather than selectively dropping slow candidate samples.
7. Decide with both correctness evidence and a predeclared material regression budget. If noise is comparable to the effect, report inconclusive and improve isolation before collecting a new complete run.

The official [benchstat documentation](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) describes repeated Go benchmark samples, statistical summaries, confidence intervals, and A/B comparisons; it recommends at least ten runs per benchmark. Once installed at a recorded revision, comparison uses:

```text
benchstat baseline-raw.txt candidate-raw.txt
```

The filenames above stand for preserved compatible outputs. No benchstat dependency or baseline file is installed/created by this plan.

## 3. Decision policy

| Evidence | Decision |
| --- | --- |
| Wrong output, weakened validation/durability, missing witness, incomplete reconciliation | Invalid result; performance cannot compensate |
| Different corpus/toolchain/topology/machine or benchmark semantics | Separate experiment; no direct speedup claim |
| Material repeatable slowdown beyond calibrated noise and agreed budget | Regression requiring investigation or an explicit justified tradeoff |
| Statistically detectable but operationally negligible change | Record it; do not automatically fail without a practical budget |
| No detected difference with wide uncertainty | Inconclusive; not proof of identical performance |
| Faster CPU path but worse accepted throughput/search/recovery | Evaluate the relevant system objective; do not promote from microbenchmark alone |

Start timing gates as advisory until repeated same-revision A/A runs establish noise. For example, a proposed review threshold might be a 5% timing regression, but it is not an existing project requirement and must be calibrated against repeatability and workload cost. Zero-baseline allocations cannot use a percentage delta; report the absolute increase.

For higher-is-worse metrics such as time, report `(candidate / baseline - 1) * 100%` where the baseline is positive. For throughput, label the direction clearly. Aggregate geometric means must not hide a severe regression in a critical individual case, and unlike metrics/units must not be combined.

## 4. Profiling procedure

1. First collect an unprofiled baseline for one representative case; do not profile the entire benchmark matrix by default.
2. Capture CPU and allocation/heap profiles in separate labeled runs with the corresponding binary and source identity retained.
3. Inspect CPU paths, allocation volume, retained heap, contention, and waiting as separate questions. For real dependencies, correlate application profiles with broker/ES/DB and host metrics.
4. Optimize only a demonstrated bottleneck, rerun relevant correctness checks, then repeat unprofiled measurements.

The Go team's [profiling guide](https://go.dev/blog/pprof) documents CPU/memory profiling and `go tool pprof`. A future existing-parser profile run can use a precreated unique output directory and an explicit retained test binary:

```powershell
$profileRun = Join-Path 'artifacts/benchmarks' ([guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $profileRun -ErrorAction Stop | Out-Null
go test ./internal/event -run '^$' -bench '^BenchmarkParse$' -benchtime=10s -count=1 -cpuprofile (Join-Path $profileRun 'cpu.prof') -memprofile (Join-Path $profileRun 'memory.prof') -o (Join-Path $profileRun 'event.test.exe')
if ($LASTEXITCODE -ne 0) { throw 'Profile run failed' }
go tool pprof -top (Join-Path $profileRun 'event.test.exe') (Join-Path $profileRun 'cpu.prof')
```

This example targets Windows; use the appropriate executable name on Linux. Preserve profile timing and workload activity. A long capture containing mostly idle time cannot establish low CPU usage at saturation.

## 5. Proposed CI lanes

| Lane | Selected work | Intended outcome |
| --- | --- | --- |
| Pull request | Small dependency-free parser/wrapper/handler/indexer matrix, correctness precheck, allocation report | Fast evidence; timing advisory on noisy shared runners |
| Dedicated comparison | Repeated identical A/B cases and calibrated A/A noise on a stable runner | Reviewed per-case timing/allocation regression decision |
| Scheduled/manual dependency | Bounded real Kafka, ES, DB, storage, and collector cases | Identified topology performance and durability-preserving cost |
| Release workload | Validated generator plus ordinary load, bounded overload/recovery, complete reconciliation | Supported envelope for the exact candidate/environment |

These lanes are a design proposal; no workflow or automation was added. The existing release smoke does not replace benchmark regression comparison or a full capacity experiment.

## 6. CI evidence and execution controls

1. Maintain a manifest of expected selected benchmark names/variants. A command selecting no benchmarks can exit successfully; fail required runs that produced no required samples.
2. Record failures and skips explicitly. Missing Docker/credentials means an unmet prerequisite, not a successful dependency benchmark.
3. Cap variants, repetitions, duration, generated events, disk growth, and concurrent jobs before launch. Do not sweep every dimension in every PR.
4. Upload raw successful results, comparison output, environment/source/fixture metadata, and failed-run diagnostics. Keep credentials out of artifacts.
5. Use unique experiment paths and immutable provenance. Historical baseline replacement requires a stated reason and retained old evidence.
6. Keep production-affecting fault commands outside ordinary benchmark discovery. Verify fixture ownership before mutation and report cleanup failures.
