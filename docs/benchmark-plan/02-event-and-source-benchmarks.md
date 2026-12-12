# Event and source benchmark specifications

Status: proposed additions except the existing `BenchmarkParse`. Follow [measurement boundaries](01-methodology-and-architecture.md); names below are suggested future Go benchmark declarations/subcases.

## BEN-01 — Parse realistic valid events (P1)

1. **Target:** `event.Parse` in `internal/event/event.go`; expand the current `BenchmarkParse` into named variants.
2. **Inputs:** all six categories; small, 1KiB, 4KiB, near-32KiB message; shallow/deep valid attributes; ASCII/multibyte content.
3. **Operation:** parse one prevalidated serialized event. Fixture generation/marshal stays outside timing.
4. **Metrics:** ns/event, input MB/s, B/event, allocs/event. Compare serial and immutable-input parallel variants separately.
5. **Checks:** expected fields/content before/after measurement; exact input size and seed in metadata. A failed parse must fail a valid-path benchmark.
6. **Question:** which real payload dimensions dominate decoding, duplicate-key checks, and allocations?

## BEN-02 — Invalid-input rejection cost (P1)

1. **Target:** parser validation paths; proposed `BenchmarkParseInvalid`.
2. **Inputs:** malformed early/late JSON, nested duplicate key, invalid number, invalid UTF-8, forbidden secret key, unsupported schema, excessive fields/depth/bytes.
3. **Operation:** reject one fixed invalid payload; pair it with a valid neighbor of similar size and label the rejection reason.
4. **Metrics:** rejection ns/op and allocations; bytes/op represents input offered, not guaranteed bytes scanned.
5. **Checks:** correct error class and no accidental valid input. Do not rank earlier rejection against later full validation as if they perform equal work.

## BEN-03 — Canonical identity, hashing, and wrapping (P1)

1. **Targets:** `event.Hash` and `event.Wrap`; proposed `BenchmarkHash` and `BenchmarkWrap`.
2. **Inputs:** bounded byte-size sweep for Hash; typed events with 0, 8, 32, and near-total-field-limit attributes for Wrap.
3. **Operation:** hash one buffer or wrap one already validated typed event with a supplied fixed received time.
4. **Metrics:** ns/op, B/op, allocs/op; bytes/s only for an explicitly measured serialized representation.
5. **Checks:** independent golden ID/fingerprint/index witnesses; source event must remain unchanged.
6. **Question:** what share of cost comes from JSON serialization/canonical key ordering versus SHA-256 itself?

## BEN-04 — Stored-envelope validation and composed event path (P1)

1. **Targets:** `Envelope.Validate`, and separately `Parse -> Wrap -> Validate`; proposed `BenchmarkEnvelopeValidate` and `BenchmarkEventPipeline`.
2. **Inputs:** the same small/large/attribute-heavy valid corpus, plus separately labeled tampered-envelope variants.
3. **Operation:** validate one prebuilt envelope or run the full named sequence. Report them as distinct scopes; do not sum unrelated benchmark averages into a claimed system latency.
4. **Metrics:** time/event, allocation/event, total validated input size.
5. **Checks:** expected valid/invalid result; immutable content and target preserved. Include validation cost when later measuring ES conflict comparison.

## BEN-05 — Source text and attribute cleaning (P1)

1. **Target:** `clean` and its use by `Logger.Write` in `pkg/source/source.go`; proposed `BenchmarkClean`.
2. **Inputs:** no secret, sparse/dense supported secret patterns, nested maps/arrays, short text and legal long stack traces.
3. **Operation:** clean one source payload, with fresh or safely immutable input according to actual mutation semantics.
4. **Metrics:** ns/op, B/op, allocs/op by text length/attribute count. Pure cleaning excludes file append/Sync.
5. **Checks:** supported secret sentinels removed, allowed content retained, caller data unchanged. Faster cleaning that misses redaction fails the experiment.

## BEN-06 — Native-source normalization (P1)

1. **Target:** `source.Normalize`; proposed `BenchmarkNormalize` with access, journald, and Docker subcases.
2. **Inputs:** request paths with/without query, varied duration strings, short/long journald cursor, repeated Docker messages at distinct durable offsets, ASCII/UTF-8.
3. **Operation:** normalize one prebuilt raw record using supplied file identity/offset; exclude CLI process startup.
4. **Metrics:** normalized events/s, input bytes/s, ns/op, B/op, allocs/op.
5. **Checks:** IDs, occurrence time, duration units, query redaction, and distinct cursor identity match independent expected values. Add a separate CLI throughput experiment only if scanner/pipe overhead is the question.

## BEN-07 — Durable source append and Sync (P1)

1. **Target:** real `Logger.Write`; proposed opt-in `BenchmarkLoggerWriteDurable`.
2. **Inputs:** caller-prepared stable ID/times; payload sizes from BEN-01; serial and multiple writers sharing one logger.
3. **Operation:** the complete public write including cleaning, validation, append, and Sync. Open/close separately unless startup is explicitly selected.
4. **Metrics:** durable writes/s, end-to-end write latency distribution in a separate sampled run, allocation/event, bytes/event, file growth, disk/VM identity.
5. **Checks:** no successful write without Sync; no interleaved malformed lines; source contents/IDs reconcile after completion.
6. **Bounds:** use a finite iteration/count budget and disposable file; report warm filesystem/cache state. Do not allow auto-calibration to grow files without a declared byte cap.

## BEN-08 — Frontend backend persistence (P2)

1. **Target:** `Logger.FrontendHandler`; proposed component/durable benchmark with explicit variants.
2. **Inputs:** valid browser payload, short/large message, different RemoteAddr values, and separately labeled malformed/limited requests.
3. **Operation:** one complete handler request through status/persistence. Real handler rate limits remain enabled.
4. **Metrics:** successful persisted events/s, rejected requests/s, time/request, B/request, allocations, file growth.
5. **Checks:** correct origin/header policy, server-derived site/category, single JSON object, and source content. Do not mistake token-bucket 429 throughput for persistence throughput.
6. **Method:** use a controlled clock seam for a CPU-only admission experiment if later implemented; retain a separate real-time persistence run. Recreating the limiter every iteration would measure a different lifecycle and must be labeled.
