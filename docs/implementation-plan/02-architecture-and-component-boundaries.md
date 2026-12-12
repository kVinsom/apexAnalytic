# Stage 02 - Architecture and component boundaries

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

Create or update docs/implementation-status/02.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Design the end-to-end architecture and record the ownership of data, acknowledgements, and failures. Produce design artifacts that later stages can implement independently.

## Inputs and prerequisites

Use Stage 01 requirements, capacity assumptions, failure model, and SLOs. Inspect the actual repository before selecting package or service boundaries.

## Component design

- Site backends emit structured events. Browser errors reach a site-owned endpoint. Nginx and system services provide additional streams.
- Vector reads or receives those streams, applies source-specific transformations, retains pending data on persistent storage, and sends bounded HTTP batches.
- Central Nginx terminates TLS and routes traffic to receiver instances.
- The Go receiver authenticates agents, derives allowed source identity, validates batches, and publishes confirmed dispositions to Kafka.
- Kafka retains records for independent downstream processing.
- The Go indexer reads Kafka, transforms records, writes Elasticsearch bulk requests, handles individual results, and advances safe offsets.
- Elasticsearch provides search storage. Kibana queries it.
- A DLQ retains accepted events that need intervention. Replay preserves event identity and is rate-limited.
- Operational monitoring observes the pipeline through an independent metrics path.

## Required patterns and their boundaries

1. Producer-consumer separates acceptance from indexing.
2. Pipes and filters make validation, redaction, normalization, routing, and encoding explicit stages.
3. Backpressure bounds accumulation at each boundary.
4. Idempotent consumption makes replay safe.
5. Bulkhead isolation limits interference between sources and critical categories.
6. Small ports and adapters isolate transport and persistence from event rules.
7. Transactional outbox is used at a source application when a committed business change requires an audit event.
8. Durable replay supports recovery within declared retention limits.

Use one Go module with receiver and indexer entry points unless existing repository constraints justify another arrangement. Scale their deployments independently. Keep the receiver free of per-instance durable state by acknowledging through Kafka. Additional central local WAL storage would require a concrete requirement and an explicit recovery design.

## Design algorithms

For every connection, document the producer, consumer, encoding, size limit, timeout, retry owner, acknowledgement condition, overflow behavior, and observability.

Draw sequence diagrams for normal delivery, a lost HTTP response after Kafka success, an indexer crash after Elasticsearch success, and a permanent event error sent to DLQ.

For every failure, identify the last confirmed copy and the component that performs the next retry. If the response is uncertain, preserve identity and allow reprocessing.

## Common failure and prevention

A receiver that waits for Elasticsearch despite a durable Kafka boundary couples acceptance to indexing downtime. End receiver responsibility at confirmed Kafka publication.

Another common error is allowing several layers to retry the same operation independently without bounded concurrency. Define one retry owner for each link and model the resulting backlog.

## Deliverables

- System context, deployment, and data-flow diagrams.
- Component responsibility table.
- Interface and acknowledgement-boundary matrix.
- Architecture decision records for process separation, delivery semantics, failure domains, and source isolation.
- A dependency map for Stages 03 through 17.
- A reference-project review recording the relevant ideas from Vector, OpenTelemetry Collector, Beats, and Loki.

## Acceptance criteria

- Every accepted event has a recoverable path to indexed storage or an explicit retained quarantine state.
- The design identifies all persistent volumes and replicated services.
- Each retry and offset commit has one clear owner.
- Source identity follows the authenticated agent's permissions.
- Backpressure behavior can be traced all the way to the original source.
- Diagrams include uncertain responses and partial batch failure.

## References

- [Vector source](https://github.com/vectordotdev/vector)
- [OpenTelemetry exporter helper](https://github.com/open-telemetry/opentelemetry-collector/tree/main/exporter/exporterhelper)
- [Elastic Beats](https://github.com/elastic/beats)
- [Loki WAL recovery](https://grafana.com/docs/loki/latest/operations/storage/wal/)

