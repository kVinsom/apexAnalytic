# Stage 07 - Kafka topology, retention, and durability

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

Create or update docs/implementation-status/07.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Provide a reproducible Kafka topology, topic policies, and client configuration that satisfy the selected failure model. Make capacity and partitioning choices explicit.

## Inputs and prerequisites

Use workload assumptions from Stage 01, component boundaries from Stage 02, event limits from Stage 03, and Go client choices from Stage 04.

## Work items

1. Pin Kafka and client versions. Select a supported KRaft deployment and document controller and broker roles.
2. Define a development deployment and the production failure domains. Use persistent storage for broker and controller state.
3. For a production target that survives one broker failure, evaluate three broker replicas with replication factor 3, min.insync.replicas 2, and producer acks=all.
4. Verify idempotent producer configuration through the actual Go client APIs. Document ordering constraints and in-flight limits.
5. Specify time and byte retention for normal topics, critical topics, and DLQ. Include outage, replay, recovery, and operational margin.
6. Define partition keys and expected skew. A high-volume site should be able to use multiple streams or keys when ordering permits.
7. Size partitions using measured throughput and intended consumer parallelism.
8. Match event and batch sizes across producer, broker, topic, consumer, and downstream limits.
9. Define access permissions for receiver publication, indexer consumption, and controlled replay.
10. Provide topic provisioning and verification commands. Re-running provisioning must detect incompatible settings instead of silently erasing data.

## Partitioning algorithm

For each dataset, specify the ordering unit. Use a stable key for that unit, such as authenticated site plus stream identity. Measure the busiest partition, not only the cluster average.

Changing partition count can remap keys. Document ordering implications and a migration strategy for streams that require strict sequence processing. Producer retries and multiple producers can also affect the order observed by consumers.

## Durability boundary

Receiver success requires confirmed broker publication for every event. Kafka producer idempotence covers protocol retries within its supported scope. An HTTP replay remains an application-level repeat with the same event ID.

Verify quorum, in-sync replica, and leader-election settings for the selected release. Replication acknowledgement does not establish a universal guarantee for correlated power loss or simultaneous storage failure. Document the supported fault model and snapshot/archive strategy.

## Common failure and prevention

Three replicas on one host share a host failure domain. Another frequent failure is losing unread records because time or byte retention expires while a consumer is behind. Alert on the age of the oldest unprocessed event and remaining retention headroom.

## Deliverables

- Versioned Kafka deployment and topic definitions.
- Development and production topology notes.
- Producer and consumer configuration contract.
- Partitioning, retention, and ordering decisions.
- Operational checks for unavailable or under-replicated partitions.

## Acceptance criteria

- Topics exist with verified effective settings.
- The selected producer confirms records using the intended durability settings.
- A tested broker failure produces the expected acceptance behavior.
- Storage survives container recreation.
- Retention calculations include the busiest partition and recovery traffic.
- Capacity or topology limitations are documented rather than hidden by development defaults.

## References

- [Kafka producer configuration](https://kafka.apache.org/41/configuration/producer-configs/)
- [Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/)
- [franz-go API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)

