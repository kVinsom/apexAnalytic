# Stage 03 - Event contract, identity, and schema evolution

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

Create or update docs/implementation-status/03.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Define machine-checkable event and HTTP batch contracts, deterministic identity, and compatibility rules. These artifacts become the shared input to producers, the receiver, the indexer, and tests.

## Inputs and prerequisites

Use the ownership and protocol decisions from Stage 02. Pin a compatible Elastic Common Schema version. Existing event formats, if present, must receive an explicit compatibility treatment.

## Work items

1. Define the HTTP batch encoding and content type. Choose an encoding supported by the pinned Vector HTTP sink, such as a bounded JSON array or NDJSON, and supply fixtures.
2. Define schema_version, event.id, @timestamp, event.created, event.ingested, site_id, service.name, host.id, event.dataset, log.level, message, and optional correlation fields.
3. Use ECS fields according to their documented meanings. Keep project-specific source categories in a namespaced field such as apex.log_type. Preserve ECS enum constraints for event.category and event.type.
4. Distinguish event occurrence time, first observation, receiver arrival, and central-store ingestion. Use a separate field for receiver arrival if needed.
5. Define required fields per source and trusted fields derived by the receiver. Validate site_id against the authenticated agent's scope.
6. Specify numeric types, timestamp format, duration units, field length limits, maximum nesting, maximum field count, and unknown-field policy.
7. Define normal event, malformed event, unsupported schema, oversized event, and conflicting identity outcomes.
8. Create examples for all six log categories, including Unicode, multiline stack traces, missing optional context, clock skew, and late arrival.
9. Define additive schema changes and major-version changes. Cover both forward rollout and rollback while older Kafka records remain available.

## Identity algorithm

Create an event ID once before its first durable source write. Preserve it through buffering, retries, DLQ, replay, and indexing. A request_id correlates events and can be shared by many distinct records.

For sources without a native ID, document the available stable cursor or file identity, rotation behavior, and how replay reproduces the same identity. If the selected source cannot reproduce it, record the narrower deduplication guarantee and test that limitation.

Define a canonical identity tuple including authenticated source scope, dataset, and event ID. Define immutable event content separately from delivery metadata. Canonical serialization must handle object-key order and numeric representation deterministically.

## Batch result contract

A successful HTTP response means every event in that accepted batch has a confirmed Kafka disposition. A partial success body inside an ordinary 2xx response must never cause an unprocessed event to be discarded by Vector. Classify transport errors separately from semantic event errors. State when bounded, authenticated semantic errors are preserved in DLQ.

## Common failure and prevention

Generating a fresh ID on every attempt defeats deduplication. Hashing only message text can collapse legitimate repeated events. Reusing request_id as a universal event ID merges several events from one request.

Another error is changing index-routing timestamps during retries. Preserve all fields used to calculate the destination.

## Deliverables

- Versioned event schema and HTTP batch specification.
- Representative valid and invalid fixtures.
- Identity and canonical-content specification.
- Compatibility matrix for producer, receiver, and indexer versions.
- Documented size and timestamp policies.

## Acceptance criteria

- Fixtures cover all six categories and error classes.
- One logical event keeps its ID and routing inputs through every replay.
- Two distinct events with the same message remain distinct.
- The contract describes partial publication, timeout, and full-batch acknowledgement.
- ECS meanings and project-specific fields are distinguishable.
- Schema validation and fixture checks can run locally.

## References

- [ECS event fields](https://www.elastic.co/docs/reference/ecs/ecs-event)
- [Vector HTTP sink](https://vector.dev/docs/reference/configuration/sinks/http/)
- [Elasticsearch data streams](https://www.elastic.co/docs/manage-data/data-store/data-streams)

