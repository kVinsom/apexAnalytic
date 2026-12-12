# Infrastructure development roadmap · stages 18–24

**Release objective.** A developer can install a tagged version in an empty environment, start two synthetic sites and trace known events through collection, search, recovery and rollback. Both sites can use one small mock application with different configurations. A real website becomes a later integration milestone.

**Starting evidence.** Stages 00–17 delivered the Go services, source adapters, PostgreSQL outbox, deployment tools and local acceptance suite. Later fixes and benchmarks apply to a newer candidate. Its recorded BEN-24 run reconciled all 1,678,432 acknowledged events, but achieved 932.48 offered events/s against a 950 events/s minimum. Later full-system measurements remain incomplete in that record. Use the current build identity for new evidence. [Local release report](../release-report.md) · [Review and verification](../review-fix-verification.md)

## Execution algorithm

Work through stages 18–24 in order. Within each stage, execute the numbered actions, check the exit condition and record the revision, commands, observed results and evidence paths in `docs/implementation-status/NN.md`. If a gate fails, preserve its evidence, fix the cause and repeat the affected checks in a fresh run directory. Reuse earlier benchmark results where the runner verifies the inputs and build identity.

### 18. Define mock projects and expected results

1. Inventory the existing six category fixtures, schema, source adapters, outbox and fault tests. Choose one synthetic business action, such as changing an order status. Give each run a seed and an explicit UTC start time inside the supported replay window.
2. Specify two site identities, credentials and source directories. One site supplies ordinary and noisy traffic. The other supplies a stream whose progress can be measured independently. Define normal, transaction rollback, duplicate, conflicting-content, invalid-input and credential-rotation scenarios.
3. Write a scenario manifest with expected immutable content and dispositions before building the senders. Assign one ID per event occurrence and a shared request ID for related events. Keep separate records for generation, source persistence, HTTP outcomes, indexing and quarantine. For a rolled-back transaction expect zero committed audit rows.

**Exit condition.** The same seed and start time reproduce the expected IDs and content. Distinct events within a request keep distinct IDs. Each deliberate failure has an expected and observable outcome.

### 19. Build the sources and trace one complete transaction

1. Implement a small mock site with a page, an API and a PostgreSQL business table. Reuse the logger, frontend handler, normalizers and outbox. Provide a scenario command and retain source files across restarts.
2. Connect each category through its intended source entry point.

| Category | Mock action | Evidence to collect |
| --- | --- | --- |
| Access | Send a request through the site's Nginx | Normalized row with request correlation and query secrets removed |
| Application | Emit two log events during the request | Two stable IDs with the same request ID |
| Frontend | Trigger a JavaScript error and an unhandled rejection on the page | The site-owned endpoint persists redacted events with release metadata |
| Infrastructure | Feed a retained journal export or Docker log fixture to the normalizer | Rereading the original cursor or file offset reproduces the same ID |
| Security | Deny a synthetic login | Site-scoped outcome with credentials excluded |
| Audit | Commit one order change and roll back another | Only the committed change has a deliverable audit event |

3. Trace file-backed records through Vector, ingress, Kafka, the indexers and Elasticsearch. Run the audit relay against the transactional outbox. Compare indexed content with the manifest and check visibility in Kibana. Kill the relay after send and before marking delivery, restart it and reconcile. Verify that one site cannot submit an event as the other.

**Exit condition.** A repeatable scenario exercises all six categories for the two mock tenants. Source and central ledgers account for the committed audit event, duplicate deliveries, explicit rejections and quarantines.

### 20. Make staging deployable from a clean environment

1. Add an isolated staging profile or overlay with its own project name, ports, volumes and secrets. Parameterize source paths, TLS endpoint, trust roots, service addresses and image digest. Route the actual Vector sink through the TLS proxy and verify its certificate.
2. Provision scoped agent credentials, Kafka permissions for receiver, workers and replay, and Elasticsearch/Kibana roles for indexing, maintenance and site-scoped reads. Supply local test certificates and secrets at runtime. Document the inputs for deployment-managed certificates and secrets.
3. Automate bootstrap of topics, mappings, data view, monitoring and mock sites. Exercise the blue/green receiver switch and progressive worker deployment with two compatible image digests. Test both a fresh install and an upgrade with existing volumes.

**Exit condition.** Both installations pass the stage 19 scenario. A wrong certificate, unauthorized site read and invalid agent credential each fail at their intended boundary. A failed candidate leaves the working route available.

### 21. Verify resilience, backup and restoration

1. Reuse the three-broker RF3/ISR2 fixture. Define deployment settings for independent Kafka hosts, replicated Elasticsearch and an external snapshot repository. In local development, use owned volumes and a separately addressed backup target.
2. Seed known IDs, stop one broker, remove quorum and restore it. Pause Elasticsearch while mock sites continue writing. Record confirmed and uncertain outcomes, backlog, recovery time and time to reconcile.
3. Snapshot the seeded indices and restore them into a fresh destination. Verify each selected ID and fingerprint. Exercise loss of an owned data volume in a disposable fixture. Record which failures require restoration.

**Exit condition.** Local process-loss and restore drills have reproducible results and complete reconciliation within the declared scope. Keep physical host-loss validation open until independently hosted replicas and an off-host backup are available.

### 22. Exercise alerts, scheduled maintenance and source recovery

1. Route Alertmanager to a mock on-call webhook that records the affected instance, firing time and resolution. Break one site while the other sends healthy traffic. If aggregate signals mask the failure, add a bounded per-agent signal. Verify the receipt belongs to this incident.
2. Exercise retention and snapshot schedules with a controlled clock or seeded old data. Verify that only eligible data is selected, a partial snapshot prevents pruning and a retained snapshot restores successfully.
3. Reproduce the full-buffer Vector restart and permanent HTTP rejection against retained source files. Build the source ledger, repair the cause, rescan the selected files with the existing recovery script and reconcile. If unattended recovery is required, implement a bounded job with one incident owner, persisted progress, a retry limit and an alert for unresolved records.

**Exit condition.** The mock destination receives the current failure and resolution. Scheduled maintenance produces a restorable backup. Recovery accounts for every retained ID, including the known case where automatic restart recovered 8,999 of 9,000 records. Record whether the release requires an operator to initiate the rescan.

### 23. Qualify correctness, security and capacity

1. Freeze the candidate revision, image digests, corpus, topology and runner settings. Run the offline checks, unit/schema tests, Linux race tests, fuzzing and full Docker fault suite with fault and quorum cases enabled. Exercise the Linux Docker host path in CI.
2. Use BEN-23 to measure generator capacity. Diagnose the recorded BEN-24 shortfall and repeat the 30-minute ordinary run. Record achieved offered rate, scheduler deficit, rejection, overflow, HTTP latency, search freshness and full-content reconciliation.
3. Apply the existing ordinary gates of at least 950 offered events/s at the 1,000/s target, HTTP p99 below two seconds, sampled search latency below ten seconds, at most 0.1% combined rejection and generator overflow, and complete acknowledged-event reconciliation. Continue with BEN-25 through BEN-30, including noisy/protected sites, outage recovery, rollout under traffic and the six-hour BEN-29 profile at 100 events/s.
4. Run Go dependency and executable vulnerability scans and a container OS-package scan on the candidate images. Record scanner/database dates, findings, fixes or accepted exceptions. Repeat affected checks after any code, dependency or image changes.

**Exit condition.** The candidate report identifies hardware, image, topology, workload and measured results for each capacity claim. Missing samples, failed ordinary gates and interrupted endurance runs remain open until rerun. [Testing instructions](../testing.md) · [Benchmark cases, runner and gates](../benchmark-plan/08-executable-runner.md)

### 24. Package and release the infrastructure

1. Review and commit the intended source and deployment files, excluding local secrets and generated event ledgers. Identify the release candidate by version and commit. Run CI from that commit and match its artifacts to the candidate tested in stage 23. Requalify a rebuilt candidate if its binaries or configuration differ.
2. Extend the artifact-staging workflow to publish versioned images and an install bundle to the chosen release destination. Rehearse with a local registry during development. Include digests, checksums, setup, mock scenario, recovery, upgrade and rollback instructions.
3. Install the packaged artifacts on a clean target, run the stage 19 scenario and verify a search canary. Upgrade from the previous compatible build under synthetic traffic, roll back and reconcile acknowledged IDs. Promote the tested digests and publish release notes when a release destination is configured.

**Exit condition.** Another developer can install the versioned infrastructure and run the mock projects from the bundle. Record the artifact location and distinguish a locally staged candidate from a published release. State the measured capacity, source-recovery procedure and failure domains exercised.

## First real project, when available

Replace one mock site with the project's adapters, retained paths and scoped credentials. Bind the audit outbox to its business transaction and route alerts to the responsible operator. Keep the second mock site as a control. Repeat the six-category check and measure the site's actual traffic, storage and recovery before expanding deployment.
