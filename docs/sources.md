# Source integration and recovery

pkg/source provides an fsynced NDJSON logger, source normalization and a site-owned frontend handler. internal/outbox provides PostgreSQL transactional audit enqueue and leased relay. All six fixture categories validate against both the Go parser and the published JSON Schema.

| Category | Implemented path | Verified scope |
| --- | --- | --- |
| Access | examples/nginx-access.conf and cmd/normalize -source access | Fixture normalization, native request ID, URL query removal, duration_ns conversion |
| Application | source.Logger with per-event random ID and shared request_id | Durable append, redaction, escaped multiline stack traces and distinct event identity |
| Frontend | examples/frontend.js to source.FrontendHandler on a site-owned backend | Origin/header/body limits, fixed-bucket rate limit, release metadata; browser before backend persistence remains best effort |
| Infrastructure | cmd/normalize -source journald or docker | Stable journal cursor or original Docker file ID plus byte offset; repeated identical messages at different offsets remain distinct |
| Security | Backend source.Logger event with security category | Redaction and source/site contract fixtures |
| Audit | internal/outbox plus examples/outbox.sql in the business transaction | Real PostgreSQL rollback, crash after central delivery before marking, lease reclaim and concurrent entity ordering; downstream identities reconcile |

These are implemented reusable integrations, verified with fixtures and the local database/pipeline. No real owner website, production journal or external business database was supplied or modified.

Create identity and immutable timestamps before an uncertain append retry. Logger.Write creates an ID before writing and returns success after file Sync; callers needing retry after an error should prepare Input.ID, Occurred and Created themselves. Logger errors are explicit. A memory-only logging call is not a committed audit event.

Use a single writer per file. Opening an incomplete final line fails with the
retained bytes intact. Recover that tail before reopening, or rotate to a
separate file and retain the original for investigation. An append error
prevents further writes through that logger.

Normalize examples:

```powershell
Get-Content access.json | go run ./cmd/normalize -source access -site demo -service web -host web-1 -dataset access -out access.ndjson
Get-Content journal.json | go run ./cmd/normalize -source journald -site demo -service system -host web-1 -dataset system -out system.ndjson
Get-Content docker.json | go run ./cmd/normalize -source docker -file-id '<original file identity>' -offset 0 -site demo -service container -host web-1 -dataset docker -out docker.ndjson
```

Retain the original Docker file identity and exact starting byte offset during rereads. Do not derive distinct event IDs from message content. Persist export cursors and source files until reconciliation. JSON escaping keeps multiline content within one NDJSON event.

Audit Enqueue requires actor, action, target, result and transaction_id, stable identity and per-entity sequence. The relay claims at most 100 eligible rows using SKIP LOCKED and 60s leases. Only the earliest undelivered entity sequence can be sent. The relay renews each still-owned lease before invoking the callback with a 30-second deadline. Each claim has its own token, and the callback must respect its context deadline. Mark delivered only after the reliable callback confirms central acceptance. Apply the pending-only index in the outbox schema to existing tables before measuring relay performance. If the relay crashes after send, the next owner repeats the same payload/ID. Audit order is a source/entity contract.

Vector 0.45 preserves /var/lib/vector for checkpoint and disk sink state. Files use rename/create rotation and remain uncompressed/included until consumed, with a 72h retention target and sufficient disk. copytruncate, vacuumed journals and deleted container logs can narrow recovery. Do not generate IDs during Vector transformation.

The actual pinned Vector binary retries429/503/lost responses but can discard401/403/413. Full-buffer forced restart also exposed one precentral checkpoint-boundary gap in a 9,000-record fixture; retained-file rescan recovered all 9,000 unchanged. Source recovery is therefore explicit, using scripts/recover-source.ps1 and cmd/source-ledger, as described in [operations](operations.md). Central acknowledgment durability and precentral collection are separate guarantees.

Source cleaning removes secret keys and recognizable token/password text; valid JSON escapes control characters. Central invalid-event quarantine stores hash/reason only. Valid mapping/conflict DLQ retains validated immutable envelopes. Protect source/DLQ/archives, and define source-specific redaction for secrets hidden in arbitrary free text.
