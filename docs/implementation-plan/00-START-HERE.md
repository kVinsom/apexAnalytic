# apexAnalytic implementation prompts

Prepared on 2026-11-16.

Stages 01–17 describe the original pipeline and its isolated local acceptance. The [infrastructure development roadmap](18-24-infrastructure-and-mock-projects.md) continues with stages 18–24. Start at 18 for the current phase. Mock projects supply the website traffic and business transactions throughout this phase.

## How to use the package

1. Start with Stage 01 and proceed in numerical order.
2. Give the implementing AI access to the repository and the current stage file.
3. For a fresh conversation, include the latest completed handoff and any earlier artifacts explicitly required by the current stage. The repeated context explains the system, while actual schema, configuration, and code remain authoritative.
4. Ask the AI to complete the assigned stage, run the relevant checks, and write its handoff.
5. Review the evidence and any provisional decisions before assigning the next stage.
6. If a dependency is incomplete, resolve the specific gap or document a bounded local substitute and the deferred integration check. A stub is not evidence of end-to-end success.

The stage prompts are execution instructions for future implementation work. This package itself contains the plan and does not establish that the application or its tests have been implemented.

## Assignment message

Copy the following message and replace the stage path.

> Implement the stage described in docs/implementation-plan/01-requirements-capacity-and-guarantees.md. Inspect the repository instructions, current implementation, and available previous handoffs. Complete this stage, follow its algorithms and acceptance criteria, run the relevant checks, and document the results in the specified handoff. Resolve reversible choices with explicit assumptions. Report concrete blockers and pending environment-dependent checks. Keep generated project content in English.

For later stages, substitute that stage's filename. Preserve prior implementation and follow the actual repository state.

## Ordered stage list

| Stage | Prompt |
| --- | --- |
| 01 | [Requirements, capacity, and delivery guarantees](01-requirements-capacity-and-guarantees.md) |
| 02 | [Architecture and component boundaries](02-architecture-and-component-boundaries.md) |
| 03 | [Event contract, identity, and schema evolution](03-event-contract-and-versioning.md) |
| 04 | [Go project foundation and code style](04-go-project-foundation-and-code-style.md) |
| 05 | [Source instrumentation and transactional audit](05-source-instrumentation-and-audit-outbox.md) |
| 06 | [Vector buffering and source recovery](06-vector-buffering-and-source-recovery.md) |
| 07 | [Kafka topology, retention, and durability](07-kafka-topology-and-durability.md) |
| 08 | [Receiver implementation and batch acknowledgements](08-receiver-and-batch-acknowledgements.md) |
| 09 | [Bounded concurrency, batching, and backpressure](09-bounded-concurrency-and-backpressure.md) |
| 10 | [Indexer implementation and safe Kafka offset progress](10-indexer-and-safe-offset-progress.md) |
| 11 | [Elasticsearch mappings, routing, and deduplication](11-elasticsearch-routing-and-deduplication.md) |
| 12 | [Retry policy, dead-letter handling, and controlled replay](12-retry-policy-dlq-and-replay.md) |
| 13 | [Graceful shutdown, crash recovery, and lifecycle ownership](13-shutdown-crash-recovery-and-lifecycle.md) |
| 14 | [Security, monitoring, and operational controls](14-security-monitoring-and-operational-controls.md) |
| 15 | [CI/CD, compatible rollout, and rollback](15-ci-cd-compatible-rollout-and-rollback.md) |
| 16 | [Functional, integration, and fault-injection testing](16-functional-integration-and-fault-testing.md) |
| 17 | [Load testing, profiling, and release acceptance](17-load-testing-profiling-and-release-acceptance.md) |
| 18–24 | [Mock projects, staging, recovery, capacity and versioned infrastructure release](18-24-infrastructure-and-mock-projects.md) |

## Adopted architecture

The source collection path is website or system source -> Vector -> central Nginx -> Go receiver -> Kafka -> Go indexer -> Elasticsearch -> Kibana.

The Go receiver and indexer are separate executable components in one module, with independent scaling. Kafka is included in this plan because the agreed scope includes asynchronous processing, outage buffering, and a path to higher load.

DLQ means a durable dead-letter queue for accepted events needing intervention. Controlled replay preserves event identity and accounts for each selected event.

The receiver confirms full batches after Kafka has confirmed all normal or quarantine dispositions. The indexer advances partition progress only after earlier delivered records have completed indexing or confirmed quarantine. Every queue has explicit capacity and overflow behavior.

The starting storage design uses deterministic time-bucket routing when deduplication across retries is required. A move to data streams or rolling write aliases needs a tested strategy for duplicates across backing indices.

Prometheus and Alertmanager are proposed additions for observing delivery itself. Their use is an architectural recommendation and can be reconciled with existing monitoring infrastructure.

## Completion records

Each stage writes docs/implementation-status/NN.md when it is implemented. These records are implementation outputs and are not prefilled as completed in this package.

Use a consistent handoff with the following fields.

| Field | Required content |
| --- | --- |
| Stage and status | Complete, partial, or blocked |
| Repository state | Relevant revision and existing user changes |
| Changes | Actual paths and their purpose |
| Decisions | Selected behavior and justification |
| Assumptions | Provisional workload, limits, versions, and environment |
| Verification | Commands, test conditions, observed outcomes, and evidence |
| Acceptance criteria | Result for each criterion |
| Remaining work | Specific gap, impact, and required input or environment |
| Next stage | Entry point and artifacts needed |

## Execution dependencies

Stages 01 through 03 establish requirements, architecture, and contracts. Stage 04 establishes the runtime foundation. Stages 05 through 07 prepare sources and transport infrastructure. Stage 08 integrates actual receiver delivery. Stage 09 establishes resource control, Stage 10 integrates the indexer, and Stage 11 finalizes storage correctness.

Stages 12 through 15 complete operational behavior and deployment. Stages 16 and 17 consolidate correctness and performance evidence. Targeted tests are written during implementation, then exercised together in the final stages.

Early local tests may use bounded fixtures when a real component belongs to a later stage. The full stack must eventually be verified with the pinned Kafka, Vector, and Elasticsearch versions.

## Reliability decisions that every stage preserves

- Event identity is created before the first durable source write where supported and preserved across delivery attempts.
- Source-generated, locally persisted, centrally acknowledged, indexed, and searchable events are distinct observable states.
- Kafka producer idempotence and final document deduplication cover different retry scopes.
- Timeouts leave the outcome uncertain and may cause replay.
- Bulk responses require item-level inspection.
- Offset progress follows the actual delivered record sequence and respects partition ownership.
- Per-event state, in-flight bytes, worker counts, queues, and retries are bounded.
- A full buffer moves pressure upstream, where source retention must also be sufficient.
- Schemas and routing remain compatible with retained data and rollback.
- Capacity statements include workload, versions, hardware, replication, and recovery behavior.
- Browser delivery and source persistence limitations remain visible.
- Authentication, data redaction, and protected operational access apply throughout the path, including DLQ and replay.

## Reference projects and documentation

| Project or source | Relevant material |
| --- | --- |
| Vector | [Repository](https://github.com/vectordotdev/vector), [HTTP sink](https://vector.dev/docs/reference/configuration/sinks/http/), [file source](https://vector.dev/docs/reference/configuration/sources/file/) |
| OpenTelemetry Collector | [Exporter helper](https://github.com/open-telemetry/opentelemetry-collector/tree/main/exporter/exporterhelper), [resiliency](https://opentelemetry.io/docs/collector/resiliency/) |
| Elastic Beats | [Repository](https://github.com/elastic/beats), [internal queues](https://www.elastic.co/docs/reference/beats/filebeat/configuring-internal-queue) |
| Grafana Loki | [WAL and recovery](https://grafana.com/docs/loki/latest/operations/storage/wal/) |
| Apache Kafka | [Producer configuration](https://kafka.apache.org/41/configuration/producer-configs/), [topic configuration](https://kafka.apache.org/41/configuration/topic-configs/) |
| franz-go | [Client API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) |
| Elasticsearch | [Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk), [ECS event fields](https://www.elastic.co/docs/reference/ecs/ecs-event) |
| Go | [Effective Go](https://go.dev/doc/effective_go), [race detector](https://go.dev/doc/articles/race_detector), [fuzzing](https://go.dev/doc/security/fuzz/), [diagnostics](https://go.dev/doc/diagnostics) |
| Operational practices | [Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html), [OWASP logging](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html), [Prometheus instrumentation](https://prometheus.io/docs/practices/instrumentation/) |

The package adapts the architecture review from the conversation. Verify current behavior against the versions chosen during implementation. Example numbers are worked calculations rather than measured apexAnalytic capacity.

