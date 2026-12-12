# Stage 11 - Elasticsearch mappings, routing, and deduplication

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

Create or update docs/implementation-status/11.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Implement a stable storage layout, bounded indexing behavior, retention, and deduplication that remain correct across retries and recovery.

## Inputs and prerequisites

Use the event and identity contract from Stage 03, volume estimates from Stage 01, and the real indexer from Stage 10. Inspect existing indices before changing mapping or routing.

## Work items

1. Pin compatible Elasticsearch and Kibana versions.
2. Define templates with explicit mappings for identity, timestamps, dataset, severity, numeric durations, message, and project-specific fields.
3. Select bounded handling for arbitrary attributes, such as a suitable flattened representation or explicit non-indexed storage. Prevent uncontrolled mapping growth.
4. Choose shard counts and a time-bucket duration based on measured volume and retention.
5. Configure retention, replica allocation, disk headroom, and snapshot restoration.
6. Tune bulk size and concurrency using measurements.
7. Define search freshness separately from successful persistence. Avoid a forced refresh for every event.
8. Create Kibana data views and a minimal operational query set for site, time, severity, and request correlation.

## Deterministic storage algorithm

The baseline from the architecture plan uses stable time-bucket indices when cross-retry deduplication is required.

Compute the concrete target index from immutable, validated routing inputs, such as schema routing version, dataset, and UTC event-time bucket. Preserve those inputs in Kafka and DLQ so replay reaches the same index. Select daily, weekly, or another bucket duration from the expected volume.

Compute a bounded document ID from the canonical source identity tuple. Include source scope and dataset so different sites cannot collide. Use a suitable stable hash if needed to meet Elasticsearch ID limits.

Store a canonical content fingerprint for immutable event data. Exclude attempt timestamps and delivery metadata. Use bulk create semantics. On an existing-ID conflict, verify that the existing record represents the same immutable event under the declared identity contract. A conflicting payload needs explicit quarantine and an alert.

## Rollover and retention policy

Uniqueness applies within a concrete index. A retry sent through a rolling write alias or data stream can land in a newer backing index. Any adoption of rollover must include a tested cross-index deduplication strategy.

Define the accepted late-arrival and replay window. If the original index has expired, handle the event according to an explicit late-event policy. Prevent ordinary retries from silently recreating expired indices. Cover clock skew and timestamps far in the past or future.

Version changes to routing require a migration design. Preserve the original target for records already retained for replay.

## Common failure and prevention

A stable document ID alone does not provide cross-index uniqueness. Another failure is treating every create conflict as a valid duplicate, hiding a producer that reuses IDs with different content.

## Deliverables

- Index templates and deterministic routing rules.
- Idempotent document creation and conflict handling.
- Late-event, replay, and retention policies.
- Snapshot and restore procedure.
- Kibana data views and starter filters.
- Bulk and storage integration tests.

## Acceptance criteria

- Repeated delivery produces the expected unique event set and payloads.
- Same-ID conflicting content is detected.
- Replays across date boundaries retain the original target.
- Expired-index replay follows policy without silent resurrection.
- Mappings remain bounded under unexpected attribute names.
- Search visibility delay is measured separately from indexing confirmation.
- Snapshot restoration succeeds in a test environment.

## References

- [Elasticsearch Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk)
- [Elasticsearch data streams](https://www.elastic.co/docs/manage-data/data-store/data-streams)
- [Indexing performance](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed)
- [ECS event fields](https://www.elastic.co/docs/reference/ecs/ecs-event)

