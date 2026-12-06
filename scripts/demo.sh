#!/usr/bin/env bash
set -euo pipefail

docker compose up -d --wait
cargo run -- setup
cargo run -- produce --count 3
cargo run -- consume --once
cargo run -- inspect

