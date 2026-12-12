# Stage 16 - Functional, integration, and fault-injection testing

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

Create or update docs/implementation-status/16.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Prove the correctness of the delivery invariants using controlled event identities, real dependencies, and deliberate failures. Consolidate tests introduced during earlier implementation stages.

## Inputs and prerequisites

Use the completed local stack, event fixtures, failure model, offset rules, storage routing, deployment workflow, and SLOs. Keep the fault environment isolated and bounded so tests cannot affect unrelated systems.

## Test oracle

Generate a finite workload with unique identities and canonical payload hashes. Record which events were generated, source-persisted, centrally acknowledged, intentionally rejected, indexed, quarantined, and still pending.

For each centrally acknowledged event, locate its final or pending durable disposition within the declared retention window. Compare identity sets and payloads. Count equality alone cannot detect a missing record replaced by a duplicate.

Allow repeated transport attempts while checking the final deduplication contract. Record intentionally rejected events separately. Quarantine is accountable retention and still represents work requiring intervention.

## Required test scenarios

| Failure or input | Required observation |
| --- | --- |
| Repeat the same HTTP batch | Stable IDs and expected unique final documents |
| Receiver crash after Kafka confirmation but before response | Safe whole-batch replay |
| Partial Kafka publication | No false complete-batch acknowledgement |
| Indexer crash after indexing but before commit | Safe repeated indexing |
| One transient bulk item error | Retry preserves identity and blocks unsafe progress |
| One permanent bulk item error | Confirmed DLQ disposition before progress |
| DLQ outage | Original record remains unfinished |
| Out-of-order item completion | Earlier unresolved records prevent offset advancement |
| Offset gaps | Safe progress follows delivered records |
| Consumer rebalance and partition loss | Stale owners cannot commit progress |
| Elasticsearch outage | Kafka retains backlog and recovery drains it |
| Kafka outage | Receiver avoids false success and Vector retains recoverable work |
| Vector restart and file rotation | Checkpoints and IDs recover as documented |
| Full or unwritable disk | Observable bounded behavior and no false durable confirmation |
| One broker failure | Behavior matches the selected quorum model |
| Expired credentials | Sender outcome matches the configured retention policy |
| Expired index or late event | Documented retention and replay treatment |
| Same ID with different content | Conflict detection |
| New deployment and rollback | Compatibility with retained data |
| Snapshot restoration | Restored data can be reconciled and queried |

## Test techniques

Use deterministic unit tests for validation, batching, classification, and progress tracking. Use real Kafka and Elasticsearch for protocol and persistence boundaries.

Run Go race detection on concurrent paths. Fuzz JSON framing, validation, compressed payload handling, and bulk-response decoding. Include cancellation, malformed/truncated input, Unicode, excessive nesting, and size boundaries.

Use a controlled proxy or equivalent fault mechanism to inject latency, connection resets, lost responses, and partitions. Restart containers or processes for lifecycle tests. Identify exactly which acknowledgement boundary was reached before each injected fault.

## Common failure and prevention

Checking only document count can hide loss. Another error is treating an empty log of errors as evidence when the test never hit the intended failure window. Add synchronization points or observable milestones so the fault timing is repeatable.

## Deliverables

- Deterministic event generator and reconciliation oracle.
- Automated integration and fault scenarios.
- Race and fuzz test commands with reproducible seeds where applicable.
- A test report containing environment, versions, outcomes, and unresolved gaps.

## Acceptance criteria

- All required scenarios have explicit results.
- Centrally acknowledged IDs reconcile to expected durable states.
- No payload corruption or unsafe commit is observed.
- Tests demonstrate the intended fault timing.
- Resources return to bounded steady state after recovery.
- Unsupported or untested failure modes remain clearly identified.

## References

- [Go race detector](https://go.dev/doc/articles/race_detector)
- [Go fuzzing](https://go.dev/doc/security/fuzz/)
- [Elasticsearch Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk)
- [franz-go API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)

