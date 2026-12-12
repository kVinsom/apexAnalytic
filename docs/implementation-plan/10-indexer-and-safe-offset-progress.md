# Stage 10 - Indexer implementation and safe Kafka offset progress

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

Create or update docs/implementation-status/10.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Implement Kafka consumption, Elasticsearch bulk delivery, per-item result handling, and safe progress commits. Preserve correctness under replay and consumer-group changes.

## Inputs and prerequisites

Use schemas from Stage 03, Kafka from Stage 07, receiver records from Stage 08, and concurrency controls from Stage 09. Stage 11 finalizes mapping and routing. Use an explicit test index with deterministic document IDs until that integration is complete.

## Processing algorithm

1. Poll a bounded set of records and associate each with its topic, partition, offset, assignment generation, and event identity.
2. Validate the stored envelope and convert it into the index document.
3. Build bounded bulk requests while preserving the mapping from request items to Kafka records.
4. Execute the request with a deadline.
5. Examine every item result. A top-level successful HTTP response can contain individual failures.
6. Mark successful document dispositions complete.
7. Retry transient failures under the retry policy.
8. Persist permanent failures to DLQ and mark complete only after DLQ confirmation.
9. Advance each partition's safe progress through its ordered completed records.
10. Commit the next required Kafka position and verify the commit result.

Use explicit offset control compatible with franz-go. Disable ordinary premature auto-commit, or select a documented mark-based mode whose marks follow completed work.

## Safe-progress algorithm

Track the fetched record order for each partition and the completion status of each outstanding record. Remove completed records only from the head of this ordered queue. A completed later record cannot bypass an earlier unresolved one.

For ordinary adjacent offsets 100, 101, and 102, completion of 100 and 102 allows a next-needed position of 101. Completion of all three allows 103. Kafka can contain offset gaps, so the implementation must follow the actual delivered record sequence rather than waiting for every possible integer offset.

If commit fails, preserve the possibility of replay. Never infer a successful commit from a successful Elasticsearch response.

## Rebalance algorithm

On partition revocation, stop scheduling new work for that assignment, bound the time spent finishing existing work, commit only valid completed progress where ownership permits, and release resources. On partition loss, prevent stale work from committing for the lost assignment.

Use assignment generation or equivalent ownership checks. Select the client's blocking-rebalance option only with a documented bound on processing time. Repeated sink failure must not hold a rebalance indefinitely.

## Common failure and prevention

Committing the highest finished offset can skip a lower unfinished record. Committing immediately after polling creates the same loss window.

Another error is treating a callback from a previous partition owner as permission to commit under the new assignment.

## Deliverables

- Kafka consumer lifecycle and partition scheduling.
- Bulk adapter with per-item correlation.
- Completed-progress tracking and commit integration.
- DLQ confirmation path.
- Rebalance and cancellation handling.
- Crash-window and out-of-order completion tests.

## Acceptance criteria

- A lower incomplete record blocks safe progress despite later successes.
- Forced termination after indexing and before commit results in safe replay.
- Item-level bulk failures retain the right Kafka record identity.
- Failed DLQ publication prevents completion.
- Offset gaps and rebalances are covered.
- Stage 11 mapping and deduplication integration is explicitly tracked.

## References

- [franz-go commits and rebalances](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- [Elasticsearch Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk)

