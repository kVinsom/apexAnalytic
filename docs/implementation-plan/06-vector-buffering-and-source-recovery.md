# Stage 06 - Vector buffering and source recovery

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

Create or update docs/implementation-status/06.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Configure and validate the local collection agent so pending events survive the documented restart and outage scenarios within finite disk and source-retention limits.

## Inputs and prerequisites

Use Stages 01, 03, and 05 for capacity, encoding, identity, and source formats. The central receiver is implemented in Stage 08. Use a bounded local HTTP test endpoint that can deliberately acknowledge, reject, disconnect, or delay batches for this stage.

## Work items

1. Pin the Vector version and validate its configuration using the matching binary.
2. Configure file, journald, Docker, or HTTP sources actually required by the environment.
3. Preserve data_dir, file checkpoints, and sink disk buffers on persistent volumes.
4. Configure per-sink capacity, batch event and byte limits, flush timeout, compression, HTTP deadlines, and retry behavior.
5. Use the chosen source-specific transforms for parsing, redaction, identity, and metadata.
6. Define overflow behavior and explain where data accumulates when consumption blocks.
7. Verify end-to-end acknowledgement support for each source-to-sink path. State what a successful local HTTP source response actually confirms.
8. Configure file rotation and retention so unread files remain available during the supported outage.
9. Ensure IDs survive retries and source re-reading according to the identity contract.
10. Expose buffer occupancy, source errors, dropped/rejected events, and delivery failures.

## Durability details

The published HTTP sink documentation describes disk synchronization every 500 ms. Verify this behavior for the pinned release. Events already synchronized to storage have a different crash guarantee from pending writes. Checkpoint advancement, source retention, and acknowledgements must be considered together.

Prefer rename-and-create rotation where supported. If copytruncate is required, test its race windows and apply the documented retention and include-pattern precautions. Define how compressed rotations and deleted containers affect replay.

## Recovery experiment

1. Emit a fixture sequence with recorded IDs and payload hashes.
2. Disable the receiving endpoint.
3. Continue emitting within the planned buffer budget.
4. Restart Vector with the same persistent directory.
5. Rotate the source file while delivery remains unavailable.
6. Restore the endpoint and collect all delivered records.
7. Compare identities and content, tracking legitimate retries.
8. Repeat with forced termination, buffer exhaustion, invalid credentials, and an unavailable disk.
9. Record which events were generated, source-persisted, centrally acknowledged, and recovered.

## Common failure and prevention

Enabling block at the sink moves pressure upstream. Source files or HTTP producers need their own bounded retention and retry policy.

Another common error is keeping the buffer while losing checkpoints, or generating a fresh UUID during every re-read. Validate both state persistence and source identity.

## Deliverables

- Version-pinned Vector configuration.
- Persistent-volume and source-rotation configuration.
- Failure-capable local delivery test setup.
- Source acknowledgement and crash-guarantee matrix.
- Measured recovery evidence and capacity assumptions.

## Acceptance criteria

- The configured HTTP payload matches Stage 03 fixtures.
- Pending recoverable records are replayed after restart and outage.
- Overflow behavior is observable and matches the documented policy.
- A source cannot silently inherit an unsupported acknowledgement guarantee.
- Temporary and permanent HTTP responses are tested against the actual Vector release.
- Full receiver integration is scheduled for Stage 08 and Stage 16.

## References

- [Vector HTTP sink](https://vector.dev/docs/reference/configuration/sinks/http/)
- [Vector buffering model](https://vector.dev/docs/architecture/buffering-model/)
- [Vector end-to-end acknowledgements](https://vector.dev/docs/architecture/end-to-end-acknowledgements/)
- [Vector file rotation](https://vector.dev/docs/reference/configuration/sources/file/)

