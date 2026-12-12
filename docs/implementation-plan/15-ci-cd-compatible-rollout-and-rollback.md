# Stage 15 - CI/CD, compatible rollout, and rollback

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

Create or update docs/implementation-status/15.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Create reproducible build and deployment automation that preserves durable state and verifies delivery during application updates.

## Inputs and prerequisites

Use lifecycle behavior from Stage 13, monitoring from Stage 14, pinned service versions, and schema compatibility from Stage 03. Inventory actual deployment targets and reuse existing session authorization for external operations.

## CI workflow

1. Verify formatting, static checks, and targeted tests.
2. Run race-enabled and integration tests in environments that support them.
3. Build receiver and indexer images from the same identified source revision.
4. Run dependency and image checks appropriate to the repository.
5. Tag images with immutable commit identifiers and record their digests.
6. Run a reproducible Kafka and Elasticsearch integration scenario.
7. Publish or stage the artifacts using the configured registry workflow.
8. Preserve logs, test outcomes, and configuration revisions as release evidence.

Use concurrency controls so two deployment jobs cannot mutate the same environment concurrently. Keep credentials scoped and avoid exposing them in logs.

## Receiver deployment algorithm

1. Validate the new image and configuration in staging.
2. Start the new receiver version alongside the old one.
3. Verify readiness and a test event's confirmed Kafka disposition.
4. Validate the new Nginx configuration before reload.
5. Switch routing to the ready version.
6. Drain the old version within its stop deadline.
7. Check synthetic delivery, acceptance errors, latency, and Kafka publication health.
8. Roll back routing and application images if the predefined checks fail.

Blue-green operation requires explicit routing and lifecycle orchestration. Ordinary Docker Compose recreation can stop an existing service before its replacement is ready.

## Indexer deployment algorithm

Update a bounded number of workers at a time. Observe rebalance duration, lag, DLQ rate, and search freshness. Preserve safe commits and ensure enough remaining capacity to avoid exhausting retention during the rollout.

## Compatibility and durable state

Deploy compatible readers before writers emit a new schema. Keep support for retained records and for the planned rollback window.

Preserve Vector, Kafka, and Elasticsearch volumes. Application deployments should not casually restart or recreate stateful dependencies. Plan Kafka and Elasticsearch version upgrades using their own compatibility and recovery procedures.

Version routing rules, index templates, Vector configuration, dashboards, and alert rules with the application. Snapshot restoration and application rollback have different purposes and must be tested separately.

## Common failure and prevention

Rolling back the binary can fail if the new release already emitted records that the old reader cannot decode. Another failure is deploying a mutable latest image, making the actual rollback artifact uncertain.

## Deliverables

- GitHub Actions workflows.
- Reproducible container builds and Compose definitions.
- Blue-green receiver and progressive worker rollout procedure.
- Release manifest identifying images, configuration, and schema versions.
- Automated post-deploy delivery checks.
- Rollback and failed-deployment recovery procedure.

## Acceptance criteria

- A local or staging deployment can be repeated from pinned artifacts.
- Rollout under traffic meets the delivery and resource criteria.
- Failed readiness leaves traffic on a working receiver.
- A tested rollback processes data emitted during the attempted release.
- Persistent state survives application updates.
- Production-only checks that lack an available environment are listed with exact execution steps.

## References

- [Docker Compose production guidance](https://docs.docker.com/compose/how-tos/production/)
- [Docker Compose recreation behavior](https://docs.docker.com/reference/cli/docker/compose/up/)
- [Nginx reload and validation](https://nginx.org/en/docs/switches.html)
- [Go HTTP shutdown](https://pkg.go.dev/net/http#Server.Shutdown)

