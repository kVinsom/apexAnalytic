# Stage 08 - Receiver implementation and batch acknowledgements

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

Create or update docs/implementation-status/08.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Implement the HTTP ingestion boundary from Vector to Kafka. Every successful response must represent a confirmed disposition for the complete accepted batch.

## Inputs and prerequisites

Use Stages 03 through 07 for schemas, source identity, runtime conventions, actual Vector payloads, and Kafka configuration. Confirm the behavior of the pinned Vector HTTP sink.

## Request algorithm

1. Authenticate the agent and derive its authorized site and source scope.
2. Acquire bounded request and byte capacity.
3. Enforce header, compressed-body, decompressed-body, event-count, field-count, and read-time limits.
4. Decode the chosen batch format and validate its transport structure within those bounds.
5. Validate each event and trusted routing fields. Preserve immutable event identity.
6. Publish valid events to their configured Kafka topics.
7. For authenticated, bounded semantic failures eligible for quarantine, publish a sanitized DLQ envelope containing identity, reason, schema information, and the retained original data permitted by policy.
8. Wait for the delivery results for all publications.
9. Return success only when every event has a confirmed normal-topic or DLQ disposition.
10. Release request resources and record outcome metrics.

A successful enqueue into the Kafka client's memory buffer is an intermediate state. Wait for the broker result.

## Error and replay contract

- Malformed transport produces the documented client error and an observable rejection. Pre-validate the bounded batch before publication where practical.
- Invalid authentication or scope produces a clear access error without treating the payload as trusted.
- Oversized transport produces the documented size error. Align Vector batch limits so normal clients do not trigger it.
- Admission overload produces a retryable response, with retry guidance where supported.
- Kafka unavailable, partial publication, timeout, or uncertain publication produces a retryable outcome.
- A 2xx response applies to the whole HTTP batch. Avoid partial-success responses that the sender interprets as complete delivery.

If Kafka has confirmed only some events, preserve their IDs and return a retryable response for the batch. The sender may repeat all events. Producer and final-storage deduplication have distinct scopes.

For connection cancellation during publication, ensure pending callbacks have bounded lifetimes and a clear owner. A failed response cannot prove that Kafka received nothing.

## Common failure and prevention

Returning success before broker confirmation loses acknowledged records on receiver crash. Another failure is returning 400 for a temporary backend problem, causing a sender to stop retrying.

Quarantine is also a durable write. If the DLQ write fails, the batch has not met its success condition.

## Deliverables

- Versioned ingestion endpoint.
- Authentication and source-scope enforcement.
- Bounded request parsing and publication.
- Explicit batch-level result handling.
- Kafka publisher adapter with confirmation semantics.
- Integration tests using the pinned Vector and Kafka configuration.
- Endpoint metrics and operational error classification.

## Acceptance criteria

- A successful response can be reconciled to confirmed Kafka dispositions for every event.
- Kafka loss, partial success, lost response, and timeout are tested.
- Replayed batches preserve event identity.
- Unauthorized site claims are rejected or resolved according to policy.
- Memory and concurrent request limits apply to both compressed and expanded data.
- Tests demonstrate that an ordinary 2xx cannot hide an unprocessed event.

## References

- [Vector HTTP retry and encoding behavior](https://vector.dev/docs/reference/configuration/sinks/http/)
- [Kafka producer acknowledgements](https://kafka.apache.org/41/configuration/producer-configs/)
- [Go HTTP server](https://pkg.go.dev/net/http)

