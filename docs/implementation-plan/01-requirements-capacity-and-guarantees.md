# Stage 01 - Requirements, capacity, and delivery guarantees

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

Create or update docs/implementation-status/01.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Produce a measurable service specification and failure model before application implementation. Translate the owner's goals into explicit workload assumptions, operational budgets, and acceptance targets.

## Inputs and prerequisites

Read any existing requirements and deployment inventory. The intended stack is fixed by the project context. Server count, hardware, traffic, retention, budget, and availability targets are currently unspecified. Record provisional values where needed and provide formulas so they can be replaced without redesign.

## Work items

1. Define workload scenarios for normal traffic, a sustained peak, a short burst, a noisy site, large stack traces, and recovery traffic.
2. Describe event sizes with average, p95, p99, and maximum serialized bytes. Measure both compressed transport bytes and uncompressed processing bytes.
3. Define SLOs for HTTP acceptance latency, source-to-search delay, backlog recovery, and source isolation. Specify percentile, measurement window, load, and hardware for each.
4. Define retention independently for source files, Vector buffers, Kafka, DLQ, Elasticsearch, and snapshots.
5. Build a failure matrix covering process crash, forced termination, host restart, broker failure, disk exhaustion, disk loss, network partition, and loss of an entire host.
6. Define which events have strict business completeness requirements. Audit records tied to committed business transactions will need a transactional outbox at the application.
7. Distinguish generated events, locally persisted events, centrally acknowledged events, indexed events, and searchable events. Assign responsibility at every boundary.
8. Define what the service does when storage is exhausted. Document blocking, explicit rejection, and any deliberately lossy source policy separately for each category.
9. Identify infrastructure requirements for the failure target. A single-host development deployment has a host-level failure domain.

## Capacity calculations

Use consistent units and record their meaning.

- Buffer payload bytes = peak events per second x average persisted event bytes x supported outage seconds x safety factor.
- Raw daily bytes = average events per second x average event bytes x 86,400.
- Drain time = backlog events / (sustained processing rate - ongoing arrival rate).
- A finite drain time requires processing capacity above ongoing traffic.
- Kafka time and byte retention must cover downtime plus recovery plus an operational margin. Evaluate the busiest partition and whichever retention limit expires first.
- Include replica copies, filesystem overhead, serialization expansion, indexing amplification, snapshots, and free-space reserves as separate estimates.
- Bound memory using active requests, decoded batches, queued bytes, Kafka client buffers, concurrent bulk requests, and runtime overhead.

An illustrative workload of 10,000 events/second, 1,000 bytes/event, 1,800 seconds of outage, and a 1.5 safety factor produces 27,000,000,000 payload bytes. Treat this as a worked example.

## Common failure and prevention

A statement such as zero loss is incomplete until it names the acknowledgement boundary and survivable failures. Document guarantees for acknowledged records under a bounded fault model. Browser delivery and unpersisted application memory have separate limitations.

Another common error is sizing only the outage buffer. Reserve throughput and retention for draining that buffer while new traffic continues.

## Deliverables

- A requirements and SLO document.
- A workload and capacity worksheet in a reviewable text format.
- A source-by-source guarantee matrix.
- A failure model and assumptions register.
- Initial release acceptance criteria linked to observable measurements.

## Acceptance criteria

- Every numerical target is marked measured, user-provided, or provisional.
- Every acknowledgement has a named durable destination and owner.
- Every queue has a capacity and an overflow policy.
- Calculations are reproducible and cover recovery.
- The scope of single-host development and a multi-host production deployment is explicit.
- Unknown workload values remain visible and have a method for measurement.

## References

- [OpenTelemetry Collector resiliency](https://opentelemetry.io/docs/collector/resiliency/)
- [Vector HTTP sink and disk buffer behavior](https://vector.dev/docs/reference/configuration/sinks/http/)
- [Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/)

