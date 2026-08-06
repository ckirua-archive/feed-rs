#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

criterion_args=("${@---quick}")

cargo bench -p hip3-feed-ws --bench ingestion -- "${criterion_args[@]}"
cargo bench -p deribit-feed-ws --bench ingestion -- "${criterion_args[@]}"
cargo bench -p kraken-feed --bench ingestion -- "${criterion_args[@]}"
cargo bench -p okx-feed --bench ingestion -- "${criterion_args[@]}"
