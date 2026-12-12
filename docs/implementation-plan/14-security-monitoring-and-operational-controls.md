# Stage 14 - Security, monitoring, and operational controls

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

Create or update docs/implementation-status/14.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Verify trust boundaries and make failures visible before queues exhaust their retention or disk budgets. Integrate security controls already introduced at source and ingress.

## Inputs and prerequisites

Use identity, schemas, source integration, resource limits, DLQ, and lifecycle work from earlier stages. Prometheus and Alertmanager are the proposed metrics and alerting components. Reuse suitable existing monitoring infrastructure if available.

## Security work

1. Enforce TLS on untrusted links and authenticate each agent.
2. Derive source permissions from the authenticated identity. Validate payload site claims against those permissions.
3. Give receiver, indexer, replay, and Kibana users only the permissions required by their role.
4. Keep server agent credentials out of browser code.
5. Test credential rotation, expiry, and revocation against sender retention behavior.
6. Enforce compressed and expanded byte limits, field counts, nesting, message lengths, and request deadlines.
7. Redact passwords, tokens, cookies, and sensitive data at sources and enforce central policy.
8. Apply equivalent protection to DLQ, replay records, operational logs, and snapshots.
9. Restrict diagnostic endpoints and administrative operations to the intended audience.
10. Define audit access and tamper-evidence requirements. Add protected archival storage only where the agreed audit requirements call for it.

## Monitoring work

Collect receiver accepted/rejected events, confirmation latency, Kafka publication failures, Vector buffer occupancy, source read errors, consumer lag, oldest pending event age, bulk item failures, DLQ volume and age, duplicate/conflict counts, and replay outcomes.

Measure CPU, memory, goroutines, GC activity, disk free space, replica health, and request concurrency. Track both capacity utilization and the rate at which remaining capacity is being consumed.

Keep metric labels bounded. Use event IDs and request IDs in diagnostic logs or traces rather than unbounded metric dimensions.

## Canary algorithm

Periodically emit an identifiable synthetic event through a representative source path. Record its durable acceptance and then query for its visibility in Elasticsearch within a deadline. Alert independently if the canary is missing or delayed.

Avoid routing the only delivery alert through the failing log pipeline. Place metrics and alert delivery so they can report the selected system failure.

## Alert design

Create actionable alerts for increasing backlog, approaching retention expiry, disk exhaustion, repeated bulk failures, unexpected source silence, DLQ growth, and authentication failure. Include ownership, current impact, suggested diagnosis, and a runbook link. Validate thresholds using the Stage 01 budgets.

## Common failure and prevention

A responding health endpoint does not prove events are reaching searchable storage. Another error is using unique event IDs as metric labels, causing runaway time-series cardinality.

## Deliverables

- Authentication, authorization, secret handling, and redaction verification.
- Metrics endpoints and collection configuration.
- Alert rules and incident runbooks.
- End-to-end canary and visibility check.
- Access configuration for dashboards, replay, and diagnostics.

## Acceptance criteria

- An agent cannot impersonate another unauthorized site.
- Oversized and deeply nested payloads remain bounded.
- Sensitive fixture data is handled correctly in normal, failure, and replay paths.
- A deliberately broken pipeline triggers a useful alert.
- Label cardinality remains bounded under load.
- Alerts cover retention headroom and old pending events, not only process uptime.

## References

- [OWASP logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [Prometheus instrumentation](https://prometheus.io/docs/practices/instrumentation/)
- [Prometheus monitoring principles](https://prometheus.io/docs/practices/the_zen/)

