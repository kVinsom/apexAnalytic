# Stage 09 - Bounded concurrency, batching, and backpressure

## Project context

apexAnalytic collects logs from websites operated by its owner. The implementation language is Go. Supported categories are Access, Application, Frontend, Infrastructure, Security, and Audit. These categories describe sources and purposes and may overlap.

The target delivery path is website or system source -> Vector with persistent disk buffering -> central Nginx -> Go receiver -> Kafka -> Go indexer -> Elasticsearch -> Kibana. Authenticated malformed events may be quarantined in a Kafka dead-letter queue (DLQ). A controlled replay operation preserves their identity. GitHub Actions and Docker Compose provide build and deployment automation. Prometheus and Alertmanager are proposed for delivery monitoring.

The receiver acknowledges an HTTP batch only after every event has a confirmed durable disposition in Kafka. The indexer advances Kafka progress only after each earlier delivered record in that partition has a confirmed Elasticsearch or DLQ disposition. Delivery uses at-least-once semantics with stable event identity and idempotent indexing. Availability and durability depend on the selected failure model, capacity, retention, source behavior, and deployment topology.

## Instructions for the implementing AI

When the user assigns this file, complete this stage and its relevant verification. Inspect repository instructions, existing code, configuration, tests, and earlier stage handoffs first. Reuse working implementations and preserve unrelated user changes. This file includes the shared context needed to understand the task, while actual repository artifacts remain the source of truth.

Resolve reversible implementation choices and record assumptions. Distinguish measured values from examples and provisional targets. Check current documentation for the pinned dependency versions before relying on defaults. Use existing session authorization for external actions.

Build the smallest coherent implementation for this stage. Later stages are dependencies to plan for, not reasons to claim an earlier component is fully integrated. Use local fixtures or bounded substitutes when the real downstream component belongs to a later stage, and record the outstanding integration check.

Keep event identity, bounded resource use, confirmation ownership, and cancellation behavior explicit. Every asynchronous operation needs an owner and a completion path. Treat a timeout as an uncertain outcome that can cause replay.

## Completion handoff

Create or update docs/implementation-status/09.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Make resource use predictable under sustained load and downstream outages. Implement concurrency control and batching that the receiver and upcoming indexer share through explicit contracts.

## Inputs and prerequisites

Use the Stage 01 budgets, Stage 04 lifecycle conventions, and Stage 08 receiver. Define indexer scheduling interfaces now and complete real Kafka-to-Elasticsearch integration in Stage 10.

## Work items

1. Inventory every queue and in-flight allocation, including libraries' internal buffers.
2. Limit active HTTP requests, decoded request bytes, producer buffered bytes, fetched consumer records, worker queues, and concurrent bulk requests.
3. Track both event counts and byte budgets.
4. Bound per-site admission and define fair scheduling or quotas for noisy sources.
5. Maintain separate resources for critical streams where Stage 02 selected isolation.
6. Implement batches that flush on the first of event count, byte size, or elapsed wait.
7. Reuse clients and connection pools with controlled limits.
8. Pause affected partitions when their processing budget is exhausted and resume them when capacity returns.
9. Keep polling, heartbeat, rebalance, and processing lifetimes compatible with the selected Kafka client.
10. Expose occupancy, capacity, wait time, blocked producers, and active-worker metrics.

## Scheduling algorithm

Begin with ordered batch processing within each Kafka partition and bounded parallelism across partitions. Make the initial scheduling policy simple enough to prove safe offset progress.

Reserve the necessary byte budget before admitting large decoded work. Release it exactly once after work completes, is transferred to another owner, or is safely abandoned for replay.

Use one active batch or another explicitly bounded queue per partition. Place a global limit on network bulk requests so many partitions cannot create unbounded output concurrency.

When output capacity is unavailable, pause intake for the affected work. Preserve records in Kafka or the source buffer. Use cancellation-aware waits to avoid deadlock during shutdown.

## Ownership rules

Document which goroutine owns each queue and closes each channel. After sending an event or byte slice to asynchronous code, retain exclusive ownership in that code or copy the required content. Reusing a buffer too early can corrupt data without an obvious crash.

## Algorithm and data-structure choices

Process validation and bulk-result correlation in linear time per batch. Use indexed result tables or bounded maps to locate records instead of repeatedly scanning all outstanding work. Maintain partition progress with an ordered queue and completion markers so advancing the completed prefix is amortized constant work per record.

Avoid holding shared locks during network or disk I/O. Prefer partition-owned state when that simplifies synchronization. Bound retained raw and decoded copies of payloads. Measure serialization and allocation costs before introducing object pools.

Schedule retries through bounded workers or a bounded time-ordered structure. Prevent a prolonged outage from creating an independent unbounded timer and goroutine population. Include algorithmic complexity and worst-case memory in the design review.

## Common failure and prevention

Creating a goroutine per event moves an outage into memory exhaustion. A channel capacity measured only in event count also permits unexpectedly high memory consumption from large events.

Another error is blocking the Kafka poll loop indefinitely while rebalance callbacks or session deadlines require progress. Verify the behavior of the chosen client and use bounded processing windows.

## Deliverables

- Resource-budget inventory.
- Implemented admission limits and byte accounting.
- Batcher with count, bytes, and time thresholds.
- Partition scheduling design and bounded implementation components.
- Fairness or quota behavior for source isolation.
- Targeted saturation, cancellation, and ownership tests.

## Acceptance criteria

- Queue size and active work remain within configured bounds during a simulated sink outage.
- Every reserved budget is released on success, failure, timeout, and shutdown.
- Low traffic flushes within the configured latency.
- Large events trigger byte limits correctly.
- One noisy source cannot consume all reserved capacity for protected sources.
- No data race or buffer reuse corruption appears in targeted concurrent tests.

## References

- [OpenTelemetry exporter queue and batch controls](https://github.com/open-telemetry/opentelemetry-collector/tree/main/exporter/exporterhelper)
- [franz-go consumption and rebalance behavior](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- [Go race detector](https://go.dev/doc/articles/race_detector)

