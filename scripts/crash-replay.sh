#!/usr/bin/env bash
set -euo pipefail

docker compose up -d --wait
cargo run -- setup
cargo run -- produce --count 1

set +e
cargo run -- consume --once --crash-after-sink
status=$?
set -e

if [[ $status -ne 86 ]]; then
  echo "expected simulated crash exit code 86, got $status" >&2
  exit 1
fi

echo "consumer crashed after sink commit; restarting without crash injection"
cargo run -- consume --once
cargo run -- inspect

duplicate_count="$(
  docker compose exec -T postgres psql -U postgres -d replication_lab -Atc \
    "SELECT count(*) FROM (SELECT consumer_name, commit_lsn, event_index, count(*) FROM cdc_sink_events GROUP BY 1,2,3 HAVING count(*) > 1) duplicates"
)"

if [[ "$duplicate_count" != "0" ]]; then
  echo "duplicate sink effects detected" >&2
  exit 1
fi

echo "PASS: replay occurred without duplicate sink effects"

