# Stage 13 - Graceful shutdown, crash recovery, and lifecycle ownership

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

Create or update docs/implementation-status/13.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Integrate safe startup, readiness, shutdown, and crash recovery across receiver, indexer, and their durable dependencies. Make shutdown behavior correct under load and dependency failure.

## Inputs and prerequisites

Use the runtime foundation, bounded concurrency, publication contract, offset tracking, and retry state from Stages 04 and 08 through 12. Inspect deployment timeouts before selecting process deadlines.

## Receiver shutdown algorithm

1. Enter a draining state and make readiness false.
2. Coordinate removal from the proxy's routing and account for propagation delay.
3. Stop accepting new connections while preserving the active-request budget.
4. Wait for current HTTP handlers and their Kafka publication results within a bounded shutdown context.
5. Return success only for confirmed complete batches. Leave uncertain responses eligible for sender replay.
6. Close the producer after owned publication work completes or its shutdown budget expires.
7. Flush operational telemetry within a small independent budget and exit.

Do not let the main process return as soon as ListenAndServe exits during Shutdown. Wait for the shutdown coordinator.

## Indexer shutdown algorithm

1. Stop scheduling new fetched work while maintaining required client lifecycle behavior.
2. Bound the drain of active bulk and DLQ operations.
3. Advance only completed safe progress for currently owned partitions.
4. Attempt the appropriate final commit and inspect its result.
5. Leave the consumer group and close resources using the client's supported sequence.
6. Leave unfinished records available for another consumer.

## Crash recovery

SIGKILL, OOM, and power interruption cannot execute graceful cleanup. Recovery must use the last confirmed durable boundary.

On startup, validate configuration and storage state before readiness. Resume from retained Kafka progress and durable Vector checkpoints. Repeated indexing after an uncommitted success must remain idempotent.

If a later implementation introduces a custom WAL, specify framing, checksums, sync boundaries, torn-tail handling, checkpoint atomicity, and bounded replay. Its recovery must be proven before its acknowledgement is considered durable.

## Deadline design

Separate request, attempt, service, and shutdown contexts. The shutdown deadline must fit inside the container stop grace period. Align upstream proxy and sender timeouts with expected publication latency.

Liveness indicates the process can make lifecycle progress. Readiness indicates it can accept its role's work. An indexer can remain alive while Elasticsearch is unavailable and Kafka backlog is retained.

## Common failure and prevention

Canceling the service's root context immediately can abort the very flush and commit needed during shutdown. Use a dedicated drain context and an explicit state machine.

Waiting indefinitely for an unavailable dependency causes the deployment manager to kill the process at an uncontrolled point.

## Deliverables

- Lifecycle coordinator and readiness behavior.
- Dependency cleanup on partial startup failure.
- Receiver and indexer shutdown implementations.
- Timeout matrix across application, proxy, sender, and container.
- Crash recovery runbook and fault-injection evidence.

## Acceptance criteria

- SIGTERM under load completes within the defined deadline.
- SIGKILL recovery preserves the declared guarantee for centrally acknowledged records.
- In-flight unknown outcomes are replay-safe.
- No stale partition owner commits after ownership loss.
- Goroutines and connections terminate after bounded shutdown.
- Readiness and liveness respond correctly to dependency outages.

## References

- [Go HTTP Server.Shutdown](https://pkg.go.dev/net/http#Server.Shutdown)
- [franz-go client lifecycle](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- [Loki WAL recovery considerations](https://grafana.com/docs/loki/latest/operations/storage/wal/)

