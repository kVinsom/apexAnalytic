# Stage 17 - Load testing, profiling, and release acceptance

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

Create or update docs/implementation-status/17.md with the objective, changed paths, decisions and assumptions, verification commands and outcomes, unresolved dependencies, operational limits, and the next stage. Include concrete evidence for each acceptance criterion. Mark environment-dependent checks as pending with their exact prerequisites. State whether the stage is complete, partial, or blocked. Keep the handoff and project documentation in English.

## Objective

Measure the system's sustainable throughput, latency, resource bounds, and recovery capacity. Produce an evidence-based release envelope for the actual hardware and configuration.

## Inputs and prerequisites

Use Stage 01 targets, monitoring from Stage 14, deployment from Stage 15, and the reconciler from Stage 16. Correctness tests must pass for the candidate revision before performance claims are accepted.

## Workload design

Use k6 or an equivalent tool for the HTTP boundary and a controlled event generator for end-to-end identity reconciliation.

Define workloads by site count, source category, event-size distribution, compression, attribute cardinality, burst pattern, and retention. Include realistic stack traces and skew toward a high-volume site. Generate enough traffic without saturating the load generator.

Use an arrival-rate model when measuring sustained ingestion. A closed-loop client can reduce offered load as latency rises and conceal overload. Record offered, accepted, indexed, quarantined, and rejected rates separately.

## Experiment sequence

1. Warm up the stack and record idle resource usage.
2. Run a steady baseline and capture latency percentiles and end-to-end freshness.
3. Increase offered load in controlled steps until backlog grows persistently or a target is exceeded.
4. Test a short burst followed by ordinary traffic.
5. Run a long soak test for resource leaks and gradual queue growth.
6. Introduce a bounded Elasticsearch outage, restore it, and measure catch-up.
7. Repeat with a broker failure and temporary receiver outage.
8. Deploy and roll back under representative traffic.
9. Test one noisy site alongside protected sources.
10. Repeat selected tests after each evidence-based optimization.
11. Reconcile event identities and payloads after the backlog drains.

## Recovery calculation

Drain time equals backlog divided by processing rate minus ongoing arrival rate. If processing cannot exceed arrivals, the backlog has no finite drain time.

For example, a backlog of 9,000,000 events, a sustained processing rate of 15,000 events/second, and arrivals of 10,000 events/second yield approximately 1,800 seconds. This is a worked example, not a capacity claim.

Compare observed recovery with retention headroom, disk free space, and acceptable freshness. Include Kafka and Elasticsearch replication and indexing overhead in storage measurements.

## Profiling and optimization

Use CPU, heap, goroutine, blocking, and allocation profiles as appropriate. Investigate bottlenecks in decoding, copying, compression, producer batching, disk I/O, bulk concurrency, mapping, shard distribution, and search refresh.

Change one significant variable at a time and retain the baseline. Re-run the relevant correctness tests after optimizations affecting concurrency, ownership, identity, batching, or persistence.

## Common failure and prevention

Fast API responses can conceal an ever-growing Kafka backlog. Sustainable capacity requires stable backlog at the stated load and recovery headroom after outages.

Another error is reporting events per second without hardware, payload distribution, replica settings, and whether the generator achieved the intended offered load.

## Deliverables

- Reproducible workload definitions and load-test commands.
- Performance and fault-recovery report.
- Profiles supporting each optimization.
- A supported operating envelope with explicit limits.
- Final release checklist and outstanding risk register.
- A handoff describing normal operations, overload response, rollout, rollback, and recovery.

## Acceptance criteria

- Reported capacity is measured on an identified revision and environment.
- SLOs pass under the declared workload and failure model.
- Memory, goroutines, and queues remain bounded.
- Recovery completes before retention or source storage expires.
- Event identities and content reconcile after load and faults.
- No benchmark claim relies only on HTTP acceptance throughput.
- Missing production evidence is clearly distinguished from successful local validation.

## References

- [Go diagnostics and profiling](https://go.dev/doc/diagnostics)
- [Elasticsearch indexing performance](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed)
- [Prometheus instrumentation](https://prometheus.io/docs/practices/instrumentation/)

