# Reproduce the local two-site staging exercise

Use Go 1.27.5, Docker Compose with support for `!override` and `!reset`, and PowerShell. Staging uses its own Compose project, loopback ports and named volumes.

```powershell
./scripts/staging.ps1 -Action Init
./scripts/staging.ps1 -Action Up
./scripts/staging.ps1 -Action Scenario -Evidence artifacts/mock-scenario
./scripts/staging.ps1 -Action Restore -SourceEvidence artifacts/mock-scenario -Evidence artifacts/mock-restore
```

Initialization creates runtime-specific agent and PostgreSQL credentials and a local TLS certificate under `.cache/staging`. Reuse the same runtime with existing volumes. Staging binds TLS ingress to 18443, the websites to 18081 and 18082, Elasticsearch to 19200, Kafka to 29092, Kibana to 15601, Prometheus to 19091 and Alertmanager to 19193. `compose.staging.yaml` lists port and image overrides. For custom browser origins, set the matching origin and port variables together. Prebuilt deployments set `APP_IMAGE` and use `-Prebuilt`.

The automated scenario posts two seeded browser payloads to the site-owned frontend endpoint. To exercise the browser event listeners, open `http://localhost:18081` and `http://localhost:18082`, press **Exercise browser telemetry** on both, then add `-Browser` to the scenario invocation.

The scenario writes its manifest, persisted events, HTTP outcomes, search fingerprints and broker quarantine matches to a fresh evidence directory. The primary relay exits after an acknowledged send, then repeats the event when its lease expires. This takes about a minute. The database checks confirm the committed business row and outbox payload and the absence of both rolled-back rows.

After verifying one scenario, reseed the same PostgreSQL and source volumes before another independent run.

```powershell
./scripts/staging.ps1 -Action Reseed -Seed 22
./scripts/staging.ps1 -Action Up -Prebuilt
./scripts/staging.ps1 -Action Alert -Evidence artifacts/mock-alert
./scripts/staging.ps1 -Action Stop
```

The alert exercise stops primary Vector, sends fresh records through both sites, waits for the protected site's fingerprints during the outage, and captures the firing and matching resolved webhook receipts. The restore drill gives an empty Elasticsearch instance read-only access to the snapshot volume and compares each selected fingerprint.

The Compose overlay uses local Kafka and Elasticsearch fixtures. For deployment-managed authentication, enable Kafka's KRaft authorizer and create the six service principals before applying `deploy/kafka/staging-acls.sh`. Supply the receiver and worker principals through `KAFKA_USER`, `KAFKA_PASSWORD`, and `KAFKA_TLS=true`, with the broker's root available to the application. Provision Elasticsearch and Kibana roles with `scripts/provision-staging-elastic.ps1` and assign them to deployment-managed service identities. Bind each tenant's credentials to its own dataset before assigning index-prefix read roles. [Kafka 4.1 authorization](https://kafka.apache.org/41/security/authorization-and-acls/) · [Kibana 8 role API](https://www.elastic.co/docs/api/doc/kibana/v8/operation/operation-put-security-role-name)

Mount managed certificate and key files at the ingress paths and mount the matching trust root for Vector and the relay. The local overlay uses one certificate as the leaf and trust anchor. A managed chain with a separate anchor needs the trust mount pointed at that anchor. The role provisioning scripts target an already authenticated deployment.

## Deploy across independent failure domains

Place Kafka replicas on three independent hosts and assign a distinct `broker.rack` to each failure domain. Use replication factor 3 and `min.insync.replicas=2` for the three application topics. Keep producer acknowledgements at `all`. Place the KRaft controller quorum across independent domains as well. Record ISR and partition lag before and after each host outage. [Kafka broker configuration](https://kafka.apache.org/41/configuration/broker-configs/) · [Kafka topic configuration](https://kafka.apache.org/41/generated/topic_config.html)

Place Elasticsearch shard copies on separate data nodes. Assign `node.attr.zone` and set `cluster.routing.allocation.awareness.attributes=zone`. Configure at least one replica in the deployed index template, then verify shard placement and health on newly created indices. [Elasticsearch shard allocation awareness](https://www.elastic.co/docs/deploy-manage/distributed-architecture/shard-allocation-relocation-recovery/shard-allocation-awareness)

Register a snapshot repository whose underlying storage survives loss of an Elasticsearch host. Give the primary cluster write access and register the same repository as read-only on the restore destination. Restore to an empty destination and compare known event IDs and fingerprints before using the repository for recovery. The local Compose drill uses a separate named repository volume and an empty Elasticsearch process on the same host. [Elasticsearch shared snapshot repository](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/fs-repository-settings)

## Install a locally staged bundle

Validate the archive against its companion checksum, then validate and load the bundled image.

```powershell
$manifest = Get-Content install-manifest.json -Raw | ConvertFrom-Json
if ((Get-FileHash apexanalytic-image.tar -Algorithm SHA256).Hash -ne $manifest.image_sha256) {
    throw 'Image checksum mismatch'
}
docker image load -i apexanalytic-image.tar
if ((docker image inspect --format '{{.Id}}' $manifest.image) -ne $manifest.image_id) {
    throw 'Image identity mismatch'
}
$env:APP_IMAGE = $manifest.image
./scripts/staging.ps1 -Action Init
./scripts/staging.ps1 -Action Up -Prebuilt
./scripts/staging.ps1 -Action Scenario -Evidence artifacts/install-check
```

For an upgrade, retain the runtime and volumes, record the old image ID, load the new bundle, set `APP_IMAGE` to the new image ID and run `Up -Prebuilt`. Reseed and confirm the scenario. For a local overlay rollback, set `APP_IMAGE` to the recorded image and run `Up -Prebuilt` again. The base deployment's blue/green and progressive worker procedures are in [Operations](operations.md).
