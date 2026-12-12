# Deployment and confirmation sequences

Development has one Docker host, persistent Vector checkpoint/buffer, Kafka, ES, snapshot and operations volumes. Production separates broker/controller failure domains and ES replicas; source and snapshot copies must be outside the failed host for host-loss recovery.

```mermaid
flowchart TB
 subgraph SourceHost[Source host]
  App[Backend and transactional database outbox] --> File[Retained JSON files]
  File --> V[Vector checkpoint and buffer volume]
 end
 subgraph Central[Application host]
  N[TLS Nginx] --> B[Blue receiver]
  N --> G[Green receiver]
  I[Normal indexers]
  A[Independent audit indexers]
 end
 V --> N
 B --> K[Kafka RF3 across hosts in production]
 G --> K
 K --> I
 K --> A
 I --> E[Elasticsearch replicas and durable volumes]
 A --> E
 E --> S[External protected snapshots]
 P[Independent Prometheus and Alertmanager] --> O[Operations alert receiver]
```

```mermaid
sequenceDiagram
 participant V as Vector
 participant R as Receiver
 participant K as Kafka
 participant I as Indexer
 participant E as Elasticsearch
 V->>R: Authenticated NDJSON with persisted IDs
 R->>R: Bound, scope-check and validate complete batch
 R->>K: Publish normal/quarantine dispositions
 K-->>R: Confirm every disposition
 R-->>V: 204 whole-batch acknowledgement
 K->>I: Delivered records in partition order
 I->>E: Deterministic bulk create
 E-->>I: Item dispositions
 I->>K: Commit completed delivered prefix
 E->>E: Refresh makes document searchable
```

```mermaid
sequenceDiagram
 participant V as Vector
 participant R as Receiver
 participant K as Kafka
 participant E as Elasticsearch
 V->>R: Batch A, B
 R->>K: A and B
 K-->>R: Both confirmed
 R--xV: HTTP response lost
 V->>R: Replay identical A, B
 R->>K: Same identities
 K->>E: Indexer repeats create
 E-->>K: Create conflict checked against fingerprint
 Note over V,E: Timeout does not mean no write occurred
```

```mermaid
sequenceDiagram
 participant K as Kafka
 participant I as Old indexer
 participant E as Elasticsearch
 participant J as New owner
 K->>I: Record at delivered offset 105
 I->>E: Create event
 E-->>I: Item succeeded
 Note over I: SIGKILL before commit
 K->>J: Replay uncommitted offset 105
 J->>E: Same concrete index and ID
 E-->>J: Conflict; existing content fingerprint matches
 J->>K: Commit next required position
```

```mermaid
sequenceDiagram
 participant V as Vector
 participant R as Receiver
 participant K as Kafka
 participant I as Indexer
 participant D as DLQ
 V->>R: Batch A, B
 R->>K: Publish A
 K-->>R: A confirmed
 R->>K: Publish B
 K--xR: Unknown result
 R-->>V: 503; replay entire batch
 K->>I: Permanent item defect
 I->>D: Retained sanitized failure envelope
 alt DLQ confirmed
 D-->>I: Broker acknowledgement
 I->>K: Complete prefix and commit
 else DLQ unavailable
 D--xI: Failure
 Note over I,K: Original remains uncommitted
 end
```
