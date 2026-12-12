# apexAnalytic

Go log delivery from retained sources through Vector, TLS Nginx, Kafka and Elasticsearch to Kibana. The receiver acknowledges a complete NDJSON batch only after Kafka confirms every normal or quarantine disposition. The indexer commits only a completed delivered partition prefix.

Stages 00–17 are implemented and verified for the user-selected isolated local Docker target. Read the [release report](docs/release-report.md), [stage handoffs](docs/implementation-status/README.md), [contract](docs/contract.md) and [operations](docs/operations.md).

## Start

Requires Docker Compose and a running Docker engine, or Go 1.27.5 with reachable Kafka and Elasticsearch.

```powershell
Copy-Item .env.example .env
# Replace both matching example credentials with a random secret.
docker compose up --build -d receiver indexer indexer-audit kibana
docker compose --profile agent --profile monitoring up -d vector prometheus alertmanager ops kafka-exporter es-exporter node-exporter
```

Compose reads .env; host Go commands use shell environment variables. For host tools set AGENTS_JSON and APEX_AGENT_TOKEN to the same site credential in .env. Set APP_IMAGE to an immutable release tag when reusing a staged image.

```powershell
$env:AGENTS_JSON='[{"token":"replace-with-your-random-32-byte-secret","site":"demo"}]'
$env:APEX_AGENT_TOKEN='replace-with-your-random-32-byte-secret'
go run ./cmd/deploy -build -image apexanalytic:local
./scripts/setup-kibana.ps1
```

The deployment command creates local TLS material and routes https://localhost:8443 to a canary-verified blue or green receiver. Trust only the generated local CA at .cache/rollout/runtime/cert.pem for local clients. Windows execution policy may require an allowed shell invocation for repository PowerShell scripts.

Receiver localhost:8080, Elasticsearch localhost:9200, Kibana localhost:5601, Prometheus localhost:9091 and the operations fixture localhost:9095 are bound to loopback. Kibana uses the apex-v1 data view. The sample Vector source reads fixtures/*.ndjson; actual sources must mount retained files and a durable agent state volume.

## Two-site staging

Run the [mock site, upgrade, restore and alert exercises](docs/staging.md) in the isolated staging Compose project.

## Verify

```powershell
go test ./...
go vet ./...
go build ./cmd/...
# Linux with GCC, including Windows through WSL:
wsl -d Ubuntu -- bash scripts/check-linux.sh
```

See [testing](docs/testing.md) for the real dependency/fault matrix, vulnerability scans and measured workloads. The source SDK, backend frontend endpoint, normalizers and transactional audit outbox are in pkg/source and internal/outbox; [source integration](docs/sources.md) explains their use.

The local release envelope is 1,000 offered events/s on the measured fixture workload. Higher rates are overload experiments, not a production capacity promise. Retained source rescanning is required for certain Vector pre-acknowledgment crash windows. Physical host/disk loss, real website instrumentation and remote deployment are outside the selected local acceptance target.
