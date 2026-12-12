# Receiver, producer adapter, and indexer benchmarks

Status: proposed implementations. These component measurements isolate application overhead; real dependency behavior is specified in [04](04-dependency-and-durability-benchmarks.md).

## BEN-09 — Receiver batch parsing and framing (P1)

1. **Target:** `ingest.Handler.ServeHTTP`; proposed `BenchmarkHandlerBatch`.
2. **Matrix:** 1/32/128/256 small events; large-event batches constrained by the 1MiB expanded-body budget; plain/gzip wire encoding; ordinary/audit/mixed valid categories.
3. **Setup:** create configuration and handler once; prebuild encoded bodies. Use a publisher that confirms every disposition and counts/copies only bounded samples. Label recorder/request construction overhead included in the benchmark.
4. **Operation/metrics:** one complete request; ns/request plus ns/successful-event, allocations/request/event, raw bytes and wire bytes separately.
5. **Checks:** exactly expected records/topics/keys, status 204, original identities, and released admission/byte gauges. Exclude compression creation from a receiver-only decode benchmark.
6. **Separate variants:** malformed framing, semantic quarantine, and oversize rejection must report their outcomes distinctly from valid ingestion.

## BEN-10 — Authentication lookup and admission contention (P1)

1. **Target:** current credential scan and global/site slot admission.
2. **Matrix:** 1/8/32/64 credentials; first/middle/last match and miss; same-site rotating credentials versus multiple sites; 1/2/4/8/16 concurrent requests.
3. **Operation:** a real handler request with an immediate or controlled delayed confirmation publisher. Credential data is initialized outside timing.
4. **Metrics:** successful/rejected requests/s, time/request by outcome, per-site share, allocation cost, active gauges.
5. **Checks:** two-per-site/eight-global limits remain enforced, shared quotas survive rotation, all owned requests finish. Invalid-auth speed must not hide body publication.
6. **Interpretation:** a saturated run dominated by 429 is an admission-cost experiment, not evidence of accepted throughput or fair downstream search latency.

## BEN-11 — Kafka publisher callback coordination (P1)

1. **Target:** `kafka.Publisher.PublishBatch`; proposed `BenchmarkPublishBatchAdapter`.
2. **Matrix:** 1/32/128/256 items; immediate and batched asynchronous callbacks; success, one error, and separately bounded cancellation.
3. **Operation:** publish and wait for all callbacks using a synthetic producer with finite queues and joined workers. No real broker latency is included.
4. **Metrics:** completion ns/batch/event, allocations/batch/event, callback coordination overhead, maximum outstanding work.
5. **Checks:** no return before confirmation of all items on success, no blocked late callback, bounded worker cleanup. Callback scheduling overhead belongs to the named synthetic adapter scope.
6. **Limit:** long 15-second timeout paths are better handled by bounded fault experiments or a tested clock seam; do not run thousands of real deadline waits in a microbenchmark.

## BEN-12 — Elasticsearch bulk encode/decode and conflict comparison (P1)

1. **Target:** `elasticsearch.Client.Bulk` with a scripted HTTP transport; proposed `BenchmarkBulkClient`.
2. **Matrix:** 1/8/32 events; small/large valid envelopes; all creates, known permanent errors, 0/1/10/100 percent verified duplicates; separately labeled content conflicts and 413 split paths.
3. **Operation:** full client call including its validation, encoding, response parsing, and required duplicate lookups. Prebuild responses or explicitly label response-generation cost if included.
4. **Metrics:** ns/batch/event, allocations, encoded bytes, HTTP calls/event, lookup amplification, split count.
5. **Checks:** every result corresponds to the intended input; tampered/conflicting content cannot become a duplicate success. Scripted transport must return independent read cursors per request.
6. **Interpretation:** fake transport removes network/storage time. The 409 path includes extra lookup work, so keep its rate separate from new-create throughput.

## BEN-13 — Bounded indexer window processing (P1)

1. **Targets:** `Worker.Process` and `ProcessPartitions`; proposed `BenchmarkProcessWindow`.
2. **Matrix:** 1/32/64/128 records, 1/2/4/8/16 `(topic, partition)` groups, balanced/skewed distribution, legal byte-bound chunk crossings, numeric offset gaps.
3. **Operation:** complete one fetched window with synthetic successful sink/publisher; separate variants for duplicates, confirmed quarantine, and a transient item at first/middle/last position.
4. **Metrics:** ns/window, events examined/s, terminal-prefix events/s, allocation/window/event, chunks and sink calls, peak active workers.
5. **Checks:** independent safe-prefix model matches results; all workers joined; active/pending gauges return to zero. Do not compare early-error windows as though all events completed.
6. **Hypothesis:** determine whether parsing/validation, per-partition grouping, or per-window goroutine/channel allocation dominates for small windows. Measure before considering pool reuse.

## BEN-14 — HTTP compression tradeoffs (P1)

1. **Targets:** gzip generation in `cmd/loadtest` and decoding in the actual ingest path; separate encode-only, decode-handler, and network experiment scopes.
2. **Matrix:** identical raw event sets with strongly compressible text, realistic stack traces, and low-compressibility bounded payloads; plain/gzip; legal batch-size sweep.
3. **Metrics:** compression CPU time/raw byte, decode time/raw byte, allocations, raw/wire ratio, accepted events/s in the separate network run.
4. **Checks:** byte-identical decoded input or equivalent verified event content; expanded/compressed budgets preserved; no secret-bearing real production corpus.
5. **Decision rule:** evaluate both CPU and transport savings under the same actual link/dependency conditions. A synthetic compression ratio alone cannot establish system capacity.

## BEN-15 — Telemetry overhead and concurrent scraping (P2)

1. **Targets:** `Histogram.Observe`, atomic counters, and the metrics handler; proposed `BenchmarkHistogramObserve` and `BenchmarkMetricsHandler`.
2. **Matrix:** single writer and controlled parallel writers; separate scrape frequencies during a bounded receiver/indexer workload.
3. **Metrics:** ns/update, ns/scrape, B/op, allocs/op, response bytes, application throughput/latency change with scraping.
4. **Checks:** histogram cumulative buckets/count/sum remain valid; metric collection does not introduce leaked goroutines or unbounded labels.
5. **Interpretation:** Runtime.ReadMemStats and exposition costs belong to scraping, not every event. Do not remove operational visibility merely to improve a benchmark.
