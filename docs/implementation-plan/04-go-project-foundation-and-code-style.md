# Stage 04 - Go project foundation and code style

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

Create or update docs/implementation-status/04.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Create a maintainable Go foundation with explicit dependencies, lifecycle ownership, configuration validation, and verification commands. Prepare receiver and indexer entry points for later behavior.

## Inputs and prerequisites

Use Stages 01 through 03. Inspect module metadata, repository instructions, existing conventions, and user changes. Select supported dependency versions and record them.

## Suggested package responsibilities

- cmd/receiver starts the HTTP ingestion process.
- cmd/indexer starts Kafka consumption and indexing.
- internal/event owns event types and pure validation rules.
- internal/ingest owns batch admission and publication orchestration.
- internal/kafka owns producer, consumer, and offset integration.
- internal/elasticsearch owns bulk encoding and item-result handling.
- internal/config owns typed configuration and startup validation.
- internal/telemetry owns operational logs and metrics.

Introduce packages when their functionality is implemented. Keep entry points small and avoid placeholder abstraction layers with no caller.

## Coding practices

1. Use gofmt, go vet, and a pinned linter configuration with actionable checks.
2. Prefer typed structures for the event envelope. Restrict arbitrary JSON to explicitly bounded attributes.
3. Inject dependencies through constructors. Define small interfaces at the point of use.
4. Pass context explicitly for operations with cancellation and deadlines. Distinguish request lifetime, service lifetime, and shutdown lifetime.
5. Return errors with operation context and preserve their causes. Classify errors by the recovery action they permit.
6. Each goroutine has a named owner, a termination condition, and a join path.
7. Make channel ownership and closing rules explicit. Bound channels and byte queues.
8. Avoid shared mutable event objects after asynchronous publication. Define ownership transfer or copy the required data.
9. Reuse long-lived HTTP, Kafka, and Elasticsearch clients. Configure transport limits and timeouts.
10. Keep comments focused on invariants, failure reasoning, and unusual constraints.
11. Keep logs structured and avoid repeated logging of the same error across layers.
12. Require profiling evidence before adding pooling, custom parsers, or lock-free structures.

Use net/http, a suitable franz-go release, and the Elasticsearch Go client unless repository constraints justify a documented alternative. Verify version compatibility and configuration names against actual Go APIs.

## Lifecycle algorithm

Parse and validate configuration, construct dependencies, initialize bounded resources, establish readiness conditions, start owned workers, and serve traffic. If initialization fails, close already-created resources in reverse order.

Maintain separate normal-operation and bounded-shutdown contexts. Define the lifecycle contract now, with complete shutdown integration delivered in Stage 13.

## Common failure and prevention

A large universal interface hides confirmation boundaries. Prefer a publication method whose result explicitly represents broker confirmation. Another common error is ignoring background errors because the launching function has already returned.

## Deliverables

- Go module and runnable receiver/indexer foundations.
- Typed configuration with documented units and safe validation.
- Structured operational logging.
- Consistent local formatting, static analysis, and test commands.
- A concise project coding guide.
- Tests for specific configuration and lifecycle failure paths introduced here.

## Acceptance criteria

- Both entry points build and stop cleanly in their current local mode.
- Invalid configuration fails before readiness.
- Startup failure closes initialized resources.
- Static checks pass.
- Dependency versions are reproducible.
- No later-stage functionality is reported as complete through a stub.
- Existing repository behavior and user changes are preserved.

## References

- [Effective Go](https://go.dev/doc/effective_go)
- [franz-go API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- [Go HTTP server](https://pkg.go.dev/net/http)
- [Go diagnostics](https://go.dev/doc/diagnostics)

