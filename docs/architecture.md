# Architecture and decisions

```mermaid
flowchart LR
  Sources[Backend / browser endpoint / system files] --> Vector[Vector persistent disk + checkpoints]
  Vector --> Nginx[TLS Nginx]
  Nginx --> Receiver[Go receiver]
  Receiver --> Kafka[Kafka normal + critical + DLQ volumes]
  Kafka --> Indexer[Go indexer]
  Indexer --> ES[Elasticsearch persistent volumes]
  Indexer --> DLQ[Kafka DLQ]
  ES --> Kibana
  Replay[Controlled replay] --> Kafka
```

ADR-001: separate receiver/indexer executables in one module; acceptance depends on Kafka, not ES. ADR-002: at-least-once transport with stable identity and deterministic create destinations. ADR-003: development has one failure domain; production requires independent replica hosts. ADR-004: per-site admission slots shared by rotating credentials reserve capacity; audit uses a separate topic but audit processing uses a separate indexer process and group.

| Link | Encoding / bound | Timeout | Confirmation and retry owner |
| --- | --- | --- | --- |
| Vector -> receiver | JSON NDJSON, 1MiB expanded, 256 events | Vector 35s / receiver 20s | 204 after all Kafka results; Vector retries |
| Receiver -> Kafka | versioned JSON <=64KiB | 15s delivery | all ISR ack; franz protocol retry |
| Kafka -> indexer | <=128 records/poll, bounded fetch bytes | poll + processing window <=30s | indexer commits completed prefix |
| Indexer -> ES | NDJSON bulk <=8MiB | 5s/attempt | inspect all items; indexer retry |
| DLQ -> replay | bounded selected manifest | 15s/write | replay ledger, confirmation before result |

All application queues are bounded. Receiver has 8 active requests and 2/site by default; decoded and raw copies conservatively budget <64MiB plus Kafka's 16MiB producer buffer and runtime overhead. Indexer uses one poll owner and four partition workers, at most 128 records plus an 8MiB bulk and 8MiB response. Batches remain ordered within each partition and parallel across at most four partitions. Kafka retains work during retry. Kafka heartbeat ownership remains with franz-go; rebalance blocking is bounded to a processing window, then released without committing unfinished records.

Normal sequence: source persists ID -> Vector -> receiver authenticates/prevalidates -> Kafka confirms every disposition -> 204 -> indexer bulk -> per-item results -> commit -> refresh -> searchable.

Lost-response sequence: Kafka confirms -> receiver response lost -> whole HTTP batch repeats -> same ES index/ID -> compare fingerprint on create conflict.

Crash sequence: ES succeeds -> indexer crashes before commit -> next owner repeats -> fingerprint proves duplicate -> commit.

Permanent failure: a bulk item fails mapping -> sanitized retained DLQ envelope -> await Kafka confirmation -> commit only completed prefix. If DLQ fails, no completion. Partial publication always returns retryable HTTP 503.

Reference review: Vector disk buffering and checkpoints complement source retention; OpenTelemetry exporter queues motivate byte limits and bounded retry; Beats internal queues distinguish queued from acknowledged; Loki WAL recovery motivates explicit durability boundaries rather than an untested custom WAL. No central local WAL is introduced.

Dependency map: 01 budgets -> 02 boundaries -> 03 contracts -> 04 runtime -> 05 source -> 06 agent -> 07 Kafka -> 08 receiver -> 09 bounds -> 10 offsets -> 11 storage -> 12 replay -> 13 lifecycle -> 14 operations -> 15 deployment -> 16 faults -> 17 measured release.
