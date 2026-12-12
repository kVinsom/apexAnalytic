# Stage 12 - Retry policy, dead-letter handling, and controlled replay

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

Create or update docs/implementation-status/12.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Implement consistent recovery behavior for transient failures, permanent event defects, ambiguous outcomes, and operator-assisted replay. Preserve accountability for every centrally accepted event.

## Inputs and prerequisites

Use the receiver from Stage 08, indexer from Stage 10, storage identity from Stage 11, and the source-specific delivery contract. Inspect existing retry logic in clients to avoid multiplying attempts.

## Error classification

- Network disconnect or timeout creates an uncertain outcome. Retry with the same event identity.
- Rate limiting and temporary server overload require delayed retry and reduced pressure.
- Oversized bulk requests may be split into smaller batches. A single oversized event follows the explicit event-size policy.
- Permanent mapping or schema failure can receive a durable DLQ disposition.
- Authentication and authorization failures require an operational alert and an explicit response policy.
- DLQ publication failure leaves the original Kafka record unfinished.
- Configuration or routing failure affecting all events should pause the affected route and alert.

For the upstream Vector-to-receiver link, test actual HTTP retry behavior. A permanent status can cause the sender to discard a request. Operational credential outages therefore need a tested retention policy, local fallback, or a documented loss boundary.

## Retry algorithm

Choose a single owner for each network retry. Use bounded exponential backoff with jitter in application-managed retries. Configure the initial delay, maximum delay, maximum attempt duration, and maximum in-flight retries.

A retry deadline limits an attempt or work interval. It must not silently erase a centrally acknowledged event. When a processing window expires, leave the record recoverable in Kafka or transfer it to a confirmed retained state according to policy.

After a dependency recovers, increase concurrency gradually enough to avoid a synchronized retry surge. Integrate the byte and worker limits from Stage 09.

## DLQ envelope

Preserve immutable event identity, source scope, schema and routing versions, original Kafka location, first failure time, error class, and the permitted original event data. Apply normal privacy and size controls. Define how oversized payloads are represented without claiming that a truncated record preserves the full original.

Provision DLQ retention and capacity. Monitor its oldest unresolved entry and ensure investigation happens before expiry.

## Replay algorithm

1. Select a bounded set by a stable incident or query criterion.
2. Record the replay operation and intended transformation.
3. Correct the specific cause while preserving identity and original routing unless a documented migration says otherwise.
4. Republish at a configured rate and await confirmation.
5. Track each replay's result and retain the original failure history.
6. Detect repeated failures and prevent unlimited replay loops.
7. Reconcile the replay set against final dispositions.

## Common failure and prevention

Blindly retrying a permanent defect can block a partition forever. Discarding a transient failure after an arbitrary attempt count can lose acknowledged data. Each terminal decision needs an explicit retained or rejected disposition.

## Deliverables

- Shared failure classification.
- Retry configuration and bounded scheduling.
- Versioned DLQ envelope and storage policy.
- Controlled replay command or service operation.
- Incident-oriented metrics and runbook.
- Tests for unknown outcomes and failed DLQ writes.

## Acceptance criteria

- Temporary failures recover without exceeding resource budgets.
- Permanent event defects receive confirmed quarantine where policy permits.
- DLQ failure prevents premature offset progress.
- Replay preserves identity and detects repeated failures.
- Credentials, payload limits, and persistent configuration failures have tested outcomes.
- No accepted event disappears solely because a retry timer expires.

## References

- [OpenTelemetry resilience and retry limits](https://opentelemetry.io/docs/collector/resiliency/)
- [Vector HTTP retry behavior](https://vector.dev/docs/reference/configuration/sinks/http/)
- [Elasticsearch Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk)

