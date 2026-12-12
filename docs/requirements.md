# Requirements and delivery guarantees

The user selected this machine's isolated Docker deployment as the release target. Application and broker process failure, restart, uncertain responses, local volume persistence, finite source recovery and rollout/rollback are tested. All containers share one physical failure domain; physical host or disk loss is outside this acceptance target.

## Workload and release envelope

| Value | Classification | Meaning |
| --- | --- | --- |
| 1,000 offered events/s for 30 minutes | Measured local workload | 1,799,488 acknowledged IDs and contents reconciled |
| 10,000 events/s for 30 minutes | Original provisional target | Not established; the 60-second overload experiment exceeded freshness budget |
| 20,000 offered events/s for 10 seconds | Provisional burst experiment | Explicit rejection/backpressure is permitted; reconcile every acknowledgment |
| p99 HTTP acceptance below 2 seconds | Local gate | Measured 19.288 ms during the 30-minute run |
| Search canary below 10 seconds in ordinary traffic | Local gate | Maximum sampled 2.016 s in the final five-minute normal-load window; overload can reach 20 s timeout |
| Recovery within five minutes after the tested short overload | Measured local gate | Lag reached zero within the observed 3m11s upper bound after the noisy burst |
| 6-hour or production-scale soak | Outside completed measurement | The completed soak is 30 minutes, with explicit generator/rejection accounting |

The generator uses batches of 32, gzip, six categories, mostly short messages, 4% 4KiB messages and 1% 32KiB messages. Mean serialized size was about 1.86KiB. Content is compressible synthetic data; a separate realistic workload exercises stack traces and 30,000 flattened attribute names. Actual source distributions, physical disk IOPS, replica amplification and sustainable production capacity remain to be measured before a production release.

## Confirmation ownership

| Boundary | Durable owner | Failure and overflow policy |
| --- | --- | --- |
| Generation to source append | Source application, fsynced file | Prepare stable ID/timestamps before uncertain retry; stop or reject on source write failure |
| Business commit to audit | PostgreSQL transactional outbox | Same transaction; leased relay retries same immutable ID; per-entity sequence |
| File to Vector | Retained file plus checkpoint and disk buffer | Block on full sink; monitor drops; controlled retained-source rescan after crash or permanent HTTP rejection |
| HTTP acknowledgment | Receiver, confirmed Kafka dispositions | 204 only after every result; retry complete batch on 503 or lost response |
| Kafka to indexed/quarantined | Indexer, ES item or confirmed DLQ | Commit completed delivered prefix; retry unresolved work |
| Indexed to searchable | Elasticsearch refresh | Independent visibility canary; acceptance does not imply search visibility |

Browser memory is best effort until a site-owned backend persists the event. A source cannot inherit central durability from a buffered write. Hash-only quarantine intentionally omits invalid raw payloads; recover those at the source.

## Bounds and storage budget

Receiver: eight active requests, two per authenticated site across rotating credentials, 1MiB compressed and expanded body, 256 events/batch, 64KiB/event, 16MiB/4096-record producer buffer. Indexer: one fetched window of at most 128 delivered records, four partition workers, chunks of 32 or 1MiB input, bounded 8MiB bulk/response and fetch. Replay: reviewed manifest of at most 1,000, rate at least 10ms/event, fsynced operation ledger. The generator has at most 16 workers, bounded channels and 65,536 latency samples.

Source retention target is 72h with sufficient disk; Vector configured disk capacity is 27GB/site, blocking when full. Kafka has six partitions per normal/audit/DLQ topic with 7/14/30-day time retention and 50GiB byte retention per partition. Effective retention is the smaller bound. Elasticsearch keeps at least the accepted 30-day replay window; daily cleanup is conservative at UTC bucket boundaries. Completed application snapshots have a 90-day minimum cleanup policy. Source retention and capacity are operator requirements, not supplied physical storage.

Reproducible worksheet: raw/day = arrival rate × mean serialized bytes × 86,400. At 1,000/s and the measured 1,856 bytes, raw/day is about 160GB before compression, indexing and replication. At the earlier provisional 10,000/s × 1,000 bytes × 1,800s × 1.5 margin, source buffer need is 27GB. The defaults must not be interpreted as seven days at either rate.

Drain time = backlog / (processing rate − continuing arrivals). If processing cannot exceed arrivals, drain time is unbounded. Evaluate the busiest partition, reserve at least 30% free filesystem capacity, and measure Kafka RF and ES index/replica amplification. Daily indices use one primary and zero replicas locally; production needs independently placed copies.

## Fault model and remaining production inputs

RF1/ISR1 development becomes unavailable during broker loss. The independent three-broker local fixture verifies RF3/ISR2 process quorum, persistent container recreation and bounded rejection without quorum. It still does not prove survival of losing the host.

Production requires real source inventory, measured arrival and byte distributions, independent Kafka/ES failure domains, external snapshots, real credentials/certificates, capacity budget, audit ordering requirements and an alert owner. [Operations](operations.md) gives the preparation and execution steps. These inputs do not block the agreed isolated local release.
