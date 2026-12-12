# Final verification record

Acceptance target: isolated local Docker on this machine, as selected by the user. Evidence collected2026-11-16 UTC; final local completion 2026-11-17. See [release report](../release-report.md) for immutable provenance, measurements, risks and exact capacity scope.

| Check | Executed command or condition | Result / local evidence |
| --- | --- | --- |
| Unit/schema/fixture/ownership | go test ./... | Pass; artifacts/final-unit-tests.txt |
| Static analysis and build | go vet ./...; go build ./cmd/... | Pass; artifacts/final-vet.txt |
| Linux race and vet | wsl -d Ubuntu -- bash scripts/check-linux.sh | Pass with GCC and Go 1.27.4; artifacts/final-linux-race.txt |
| Linter | golangci-lint v2.15.0 run | 0 issues; artifacts/final-lint.txt |
| Source vulnerability scan | govulncheck v1.9.0 ./... | No vulnerabilities found; artifacts/final-security.txt |
| Image executable scan | govulncheck v1.9.0 -mode=binary artifacts/receiver-linux | No vulnerabilities found; artifacts/final-image-security.txt |
| Workflow syntax | actionlint v1.7.12 -shellcheck= -pyflakes= | Pass; artifacts/final-actionlint.txt |
| Event fuzz | go test ./internal/event -fuzz=FuzzParse -fuzztime=5s | Pass;125,729 executions in final run |
| Transport fuzz | go test ./internal/ingest -fuzz=FuzzBoundedTransport -fuzztime=5s | Pass;66,202 executions |
| Bulk fuzz | go test ./internal/elasticsearch -fuzz=FuzzBulkResponse -fuzztime=5s | Pass;35,512 executions |
| Actual Vector config | vector0.45.0 validate --no-environment | Pass; artifacts/final-vector-validation.txt |
| Compose and PowerShell | All profiles and HA config --quiet; PowerShell Parser.ParseFile | Pass |
| Full real integration | go test -tags integration ./integration -count=1 -v -timeout15m with both fault/HA flags set to 1 | All 17 top-level tests pass in 275.279s; artifacts/final-integration-tests.txt |
| Ordinary30-minute run | Arrival1k/s, gzip, six categories, continuing ordinary traffic during noisy test | All 1,799,488 acknowledged IDs/content match; artifacts/release-steady-final-reconciliation.txt |
| Noisy/protected | 10k/1k concurrent60s | All 596,352/59,968 acknowledged IDs match; independent full final reconciliations |
| Rollback under load | TLS2k/s75s with prior-image rollback and new-image rollout | All 148,768 acknowledgments match; artifacts/rollout-rollback.json |
| Final burst | Target20k/s 10s, achieved19,750.4/s with batch 128 | 111,232 acknowledged and matching;86,272 explicit rejections; artifacts/final-burst-128.json |
| Postburst ordinary traffic | TLS 1k/s for 60s after burst, final image | All 59,872 acknowledged events match; no rejection/uncertainty/drop; p99 16.999ms |
| Source buffer recovery | Actual Vector full buffer/SIGKILL/retained rescan | Automatic8999, final 9000/9000 unchanged; gap explicitly documented |
| Final image and deployment | Build/source manifest, SHA256 runtime comparison, canaries, worker updates, image archive | Pass; artifacts/final-release-manifest.json and runtime-binary-equivalence.json |
| Search/maintenance setup | Actual aliases, Kibana bootstrap, prune-snapshots dry-run and guarded selection tests | Pass; artifacts/final-aliases.txt, kibana-setup.txt, snapshot-prune-dry-run.txt |

The full fault run included real broker publication before lost response, exact post-ES/pre-commit child crash, group rebalance milestone, unavailable DLQ, offset gaps, snapshot restore, PostgreSQL crash/leases, actual Vector protocol behavior and independent alert receipt. See the report's fault matrix rather than counting helper tests as separate failure scenarios.

Earlier raw failed attempts remain in artifacts. They include fixed test-harness/metric parser issues, old vulnerable toolchains, and original90-second reconciliation deadlines. Final named reports above are authoritative successful evidence. The real precentral Vector gap remains an explicit operational limit and is not relabeled a harness problem.

Reproduce using [testing](../testing.md). Do not run destructive fault flags against production. Remote GitHub workflow execution, production topology/credentials, actual website integration, physical-host failure and 6h soak were not executed; exact preparation is in [operations](../operations.md).
