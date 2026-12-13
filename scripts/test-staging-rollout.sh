#!/usr/bin/env bash
set -euo pipefail

previous=${1:?Supply the previous compatible revision}
evidence="$PWD/artifacts/staging-rollout"
previous_tree="$RUNNER_TEMP/apex-previous"
export COMPOSE_PROJECT_NAME="apexanalytic-ci-rollout-${GITHUB_RUN_ID:?}"
export APP_IMAGE=apexanalytic:rollout-previous
export SSL_CERT_FILE="$PWD/.cache/rollout/runtime/cert.pem"
candidate=apexanalytic:rollout-candidate
compose=(docker compose -f compose.yaml -f deploy/compose.bluegreen.yaml)
mkdir -p "$evidence"

finish() {
    local result=$?
    if [[ -n ${traffic_pid:-} ]]; then
        kill "$traffic_pid" 2>/dev/null || true
        wait "$traffic_pid" 2>/dev/null || true
    fi
    if (( result != 0 )); then
        "${compose[@]}" logs --no-color > "$evidence/compose.log" || true
    fi
    "${compose[@]}" stop || true
    exit "$result"
}
trap finish EXIT

git worktree add --detach "$previous_tree" "$previous"
(cd "$previous_tree" && go run ./cmd/deploy -build-only -image "$APP_IMAGE" -manifest "$evidence/previous-image.json")
go run ./cmd/deploy -build-only -image "$candidate" -manifest "$evidence/candidate-image.json"
previous_id=$(jq -er .ImageID "$evidence/previous-image.json")
candidate_id=$(jq -er .ImageID "$evidence/candidate-image.json")
[[ $previous_id != "$candidate_id" ]]
docker build --tag apexanalytic:rollout-unready - <<'EOF'
FROM apexanalytic:rollout-candidate
ENTRYPOINT ["/bin/false"]
EOF

for tool in deploy loadtest benchprobe; do
    go build -o "$RUNNER_TEMP/apex-$tool" "./cmd/$tool"
done
docker compose up -d --no-build --wait --wait-timeout 120 receiver indexer indexer-audit
"$RUNNER_TEMP/apex-deploy" -image "$previous_id" > "$evidence/initial.json"
jq -e --arg id "$previous_id" '.CurrentImage == $id' "$evidence/initial.json"

traffic_start=$SECONDS
"$RUNNER_TEMP/apex-loadtest" -rate 100 -duration 3m -recovery-timeout 2m \
    -url https://localhost:8443 -ca "$SSL_CERT_FILE" \
    -ledger "$evidence/traffic.ndjson" -report "$evidence/traffic.json" > "$evidence/traffic.log" 2>&1 &
traffic_pid=$!
for ((attempt = 0; attempt < 20; attempt++)); do
    if [[ -s "$evidence/traffic.ndjson" ]]; then break; fi
    sleep 1
done
[[ -s "$evidence/traffic.ndjson" ]]

"$RUNNER_TEMP/apex-deploy" -image "$candidate_id" > "$evidence/promotion.json"
jq -e --arg id "$candidate_id" '.CurrentImage == $id' "$evidence/promotion.json"
"$RUNNER_TEMP/apex-deploy" -rollback > "$evidence/rollback.json"
jq -e --arg id "$previous_id" '.CurrentImage == $id' "$evidence/rollback.json"
"$RUNNER_TEMP/apex-deploy" -image "$candidate_id" > "$evidence/redeploy.json"
"$RUNNER_TEMP/apex-deploy" -workers -image "$candidate_id" > "$evidence/workers.json"
jq -e --arg old "$previous_id" --arg new "$candidate_id" \
    '.Image == $new and .Previous.indexer == $old and .Previous["indexer-audit"] == $old' "$evidence/workers.json"
if "$RUNNER_TEMP/apex-deploy" -image apexanalytic:rollout-unready > "$evidence/unready.log" 2>&1; then
    echo 'Unready candidate was promoted' >&2
    exit 1
fi
grep -F 'candidate not ready; existing routing retained' "$evidence/unready.log"
diff -u <(jq -S . .cache/rollout/state.json) <(jq -S . "$evidence/redeploy.json")
"$RUNNER_TEMP/apex-benchprobe" -receiver https://localhost:8443 > "$evidence/final-canary.json"
(( SECONDS - traffic_start < 180 ))
wait "$traffic_pid"
traffic_pid=
jq -e '.OfferedEPS >= 95 and .P99Millis < 2000 and .Accepted > 0 and
    (.Rejected + .GeneratorDropped) <= (.Offered * 0.001) and
    .Reconciliation.Expected == .Accepted and .Reconciliation.Indexed == .Accepted and
    .Reconciliation.Pending == 0 and .Reconciliation.Corrupt == 0' "$evidence/traffic.json"
