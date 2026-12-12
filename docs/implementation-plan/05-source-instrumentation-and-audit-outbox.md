# Stage 05 - Source instrumentation and transactional audit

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

Create or update docs/implementation-status/05.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Produce trustworthy structured events for all six source categories, with explicit persistence and replay behavior. Add adapters and integration instructions appropriate to the actual source applications.

## Inputs and prerequisites

Use Stage 03 contracts and Stage 04 foundation. Source websites may be outside this repository. When a source application is unavailable, deliver tested source fixtures, integration examples, and precise instructions, and record live integration as pending.

## Work items by source

- Access logs. Configure Nginx JSON escaping, status, method, route or path, request ID, and duration. Establish units and policies for query strings and sensitive URLs.
- Application logs. Provide structured logging integration with service identity, level, event ID, request correlation, and a stack trace inside one event.
- Frontend logs. Capture JavaScript errors and unhandled promise rejections through a site-owned endpoint. Apply byte and rate limits. Record release information for source-map correlation. Document offline and tab-close limitations.
- Infrastructure logs. Define Docker, journald, and file readers according to the deployment. Document retention, cursor persistence, container removal, and multiline parsing.
- Security logs. Record authentication and authorization outcomes with trusted source context, while masking sensitive input.
- Audit logs. Record actor, action, target, result, and transaction identity. Use a transactional outbox where a committed change requires a durable event.

Maintain JSON escaping and data redaction at the source. A browser must not receive the server-side agent credential.

## Audit outbox algorithm

1. Begin the application's business database transaction.
2. Apply the business change.
3. Insert an immutable outbox event with stable identity in that same transaction.
4. Commit the transaction.
5. A relay claims a bounded set of pending events using a concurrency-safe lease or transaction.
6. Deliver through the agreed ingestion path.
7. Mark delivery only after the selected reliable acknowledgement.
8. If the relay crashes after delivery but before marking, resend the same event.
9. Reclaim expired claims and define cleanup only after confirmed delivery and the retention policy.

Use the source application's existing transactional database. Define required per-entity ordering and sequence values where audit consumers depend on it. Preserve ordering across concurrent relay workers.

## Common failure and prevention

Updating business data and then spawning a goroutine for audit creates a crash window. The outbox closes that transaction-to-event gap.

Source loggers can also lose memory-buffered records during a crash. State the source's actual persistence guarantee, and distinguish it from central Kafka acknowledgement. Browser delivery remains best effort before server acceptance.

## Deliverables

- Source integration guide for each category.
- Event fixtures and parser expectations.
- Nginx logging example matching the chosen contract.
- Backend and frontend integration components or examples appropriate to the existing applications.
- Outbox design and implementation where a source database is available.
- Redaction rules and source-specific retention requirements.

## Acceptance criteria

- All categories produce schema-valid fixtures.
- Multiple events from the same request have distinct event IDs.
- Secrets and control characters are handled according to policy.
- An outbox retry preserves ID and does not lose a committed audit event in tested crash windows.
- Concurrent relays cannot silently abandon claimed records.
- External source integrations are clearly marked implemented, fixture-verified, or pending.

## References

- [Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)
- [OWASP logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [Vector file source](https://vector.dev/docs/reference/configuration/sources/file/)

