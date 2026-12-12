# Operations and release procedures

The accepted target is the isolated local Docker deployment. Keep data volumes during every application update. The completed verification is in the [release report](release-report.md). Configuration is pinned in compose.yaml, compose.ha.yaml and deploy/.

## Start, credentials and TLS

Follow [development setup](../DEVELOPMENT.md). Enable agent, monitoring and testing profiles when needed. Compose .env values are distinct from host shell variables. AGENTS_JSON maps tokens to allowed sites and optional log_types/expires_at. Rotation can temporarily admit old and new tokens for one site; their admission quota is shared. Remove or expire the old token after the agent switches and source identities reconcile.

```powershell
$env:APEX_AGENT_TOKEN='<matching site credential>'
$env:AGENTS_JSON='[{"token":"<matching site credential>","site":"demo"}]'
go run ./cmd/deploy -build -image apexanalytic:release
```

This creates a local TLS certificate/CA and serializes deployments using .cache/rollout/deploy.lock. Clients use the CA file .cache/rollout/runtime/cert.pem. Use deployment-managed certificates for real domains. Kafka TLS uses system roots, KAFKA_TLS=true and optional KAFKA_USER/KAFKA_PASSWORD. ES_URL can use HTTPS and ES_API_KEY. Restrict private admin/metrics network access; pprof additionally requires a separate ADMIN_TOKEN. Do not reuse agent credentials for administrative profiles.

Local infrastructure exposes only loopback ports. Production needs Kafka write ACLs for receivers, read/group plus DLQ-write ACLs for workers, reviewed replay privileges, and separate ES create/get/bulk versus template/retention/snapshot administration. Kibana users need the appropriate site-filtered read roles.

## Health and incident response

Prometheus runs at localhost:9091 and Alertmanager at localhost:9093. Exporters cover Kafka lag/replica health, Elasticsearch and filesystem capacity, Vector buffers/discards, app request/worker/producer bounds and runtime memory/goroutines. Independent ops canaries send through the central HTTP receiver and poll actual search every 30s with a 20s deadline. Source collection is separately monitored and fault-tested.

Alertmanager's local destination is an independent fsynced operations history in ops-data, visible through docker exec apexanalytic-ops-1 cat /data/alerts.ndjson. The source-unavailable alert was deliberately triggered and its delivery verified. This is the local alert destination; configuring a real on-call endpoint is a production deployment action.

DLQ age means oldest *retained history*, including resolved records, not unresolved incidents. Match replay confirmation ledgers to determine outstanding incidents. The sampler assumes the provisioned six partitions. Retention-headroom metrics conservatively use the seven-day normal time window; byte retention and filesystem pressure can shorten it. Inspect actual disk, lag and source inventories together.

Incident order: check readiness and visibility canary; inspect Kafka quorum, lag, oldest pending age and disk; inspect ES item errors/mappings; restore the blocked sink; throttle arrivals or expand storage before retention expires; reconcile acknowledged/source identities. A live process is not proof of successful delivery. Full disk must cause upstream blocking or explicit rejection at critical sources.

## Source recovery

401/403/413 are permanent to Vector 0.45 and may discard queued events. 429/503 and lost responses retry. Invalid credentials require stopping collection, restoring a valid scoped token and reconciling retained sources. A full buffer blocks; retain original files for recovery.

A tested forced restart at full buffer automatically recovered 8,999/9,000 source-persisted records. A controlled retained-file rescan recovered all 9,000 unchanged. This is a precentral checkpoint/synchronization limitation; keep a retained source copy, and never equate checkpoint advancement with central acknowledgment.

```powershell
go run ./cmd/source-ledger -input 'fixtures/incident*.ndjson' -output artifacts/incident-source.ndjson
./scripts/recover-source.ps1 -Pattern '/logs/incident*.ndjson'
go run ./cmd/loadtest -reconcile-only -ledger artifacts/incident-source.ndjson -recovery-timeout 10m
./scripts/recover-source.ps1 -Complete
```

The script recreates only Vector with ignore_checkpoints enabled for the reviewed retained selection and keeps its disk/checkpoint volume. It does not delete source files. Restore the default collector after full ID/content reconciliation. Source retention, stable IDs and immutable timestamps must outlive outage plus drain plus margin. If files have expired or the physical source disk is lost, this procedure cannot reconstruct them.

## Controlled DLQ replay

Export only the reviewed finite DLQ envelope set to incident.ndjson. Protect it like source data. Hash-only semantic quarantine has no replayable raw payload and must be repaired at the source.

```powershell
go run ./cmd/replay -input incident.ndjson -limit 100
go run ./cmd/replay -input incident.ndjson -limit 100 -apply -operation incident-20261116 -ledger artifacts/incident-replay.ndjson -interval 100ms
```

The default is validation only. Apply requires a stable operation ID and fsynced exclusive ledger. A confirmed identity is skipped on rerun; an uncertain attempt may repeat using the same ID/index/fingerprint. Keep the manifest and ledger, reconcile in ES, and archive unresolved incidents before DLQ retention expires. Repeated failed replay and expired events are rejected, preventing loops and resurrection. The tool does not silently correct immutable payloads.

## Storage and search

Daily deterministic indices are apex-v1-<dataset>-YYYY.MM.DD with bounded flattened attributes, one primary and zero replicas locally. Normal and audit have independent consumers. No rolling write alias is used because uniqueness is tied to the concrete daily index.

```powershell
./scripts/apply-aliases.ps1
./scripts/setup-kibana.ps1
go run ./cmd/storage -action retention -days 30
go run ./cmd/storage -action snapshot -init-local-repository
# After reviewing the printed scope:
go run ./cmd/storage -action snapshot -init-local-repository -apply
go run ./cmd/storage -action restore -name '<reviewed snapshot>' -prefix restored-incident
go run ./cmd/storage -action restore -name '<reviewed snapshot>' -prefix restored-incident -apply
go run ./cmd/storage -action prune-snapshots -snapshot-days 90
```

Storage defaults to dry-run. Restore requires an isolated restored- prefix and excludes global state. Snapshot creation through the CLI prunes only completed, owned apex-YYYYMMDDtHHMMSS snapshots older than the minimum 90-day policy; failed/in-progress/custom-named snapshots require review. A periodic maintenance profile runs conservative daily retention and snapshots; initialize and verify the repository first. The local snapshot volume demonstrates restoration, not host-loss backup. Production must configure an external protected repository and regularly restore/reconcile it.

Kibana data view apex-v1-* uses @timestamp. Starter KQL: site_id: "demo"; log.level: ("error" or "fatal"); event.dataset: "web"; event.request_id: "<request>"; apex.log_type: "audit". Query aliases project nested immutable source fields without altering their fingerprints. event.ingested is trusted receiver arrival, not Kafka commit or refresh time.

## Compatible rollout and rollback

```powershell
go run ./cmd/deploy -build-only -image apexanalytic:release -manifest artifacts/release-manifest.json
go run ./cmd/deploy -image apexanalytic:release
go run ./cmd/deploy -workers -image apexanalytic:release
go run ./cmd/deploy -rollback
```

Build resolves a content-addressed image ID and records a source/config digest. Rollout starts the inactive receiver, verifies direct readiness and indexed canary, writes routing atomically, runs nginx -t and reload, checks a TLS canary, then drains the prior receiver. Failed readiness keeps the old route. State and dated manifests live in .cache/rollout. Progressive worker updates verify normal and audit canaries one at a time and restore prior IDs on failure. Application updates leave Kafka, ES, Vector and their volumes in place.

Compatibility is schema v1 across retained normal/audit/DLQ records. Deploy readers before writers; keep compatible readers for the retention and rollback window. No migration changes identity, routing date or immutable fields implicitly.

Receiver shutdown stops admission/readiness and drains up to 25s before closing the producer. Request deadline20s, producer delivery15s, socket read10/write25s, Nginx30s, Vector35s and container grace40s. The indexer finishes its current joined window within 30s while holding rebalance ownership (60s timeout), commits only the completed delivered prefix, releases ownership, leaves the group with a bounded deadline, and closes.

## Production execution outside the selected target

Before moving beyond local acceptance: supply real source apps and DB endpoints; instrument each category with stable IDs; measure real workloads and disk/replica costs; provision Kafka RF3/ISR2 across independent hosts and ES replicas; replace local trust/credentials and attach role ACLs; configure an external snapshot repository and an on-call destination. Repeat the full fault suite on isolated staging, then host-loss, disk-loss, capacity/long soak and rollout tests against those real failure domains. Record results and adjust the supported envelope before directing production traffic.

GitHub workflows perform verification and stage immutable image artifacts; they were statically validated locally. No remote workflow, registry publication or production deployment was performed.
