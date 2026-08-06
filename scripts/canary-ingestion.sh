#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

cargo test -p feed-journal --test journal_behavior capacity_one_async_enqueues_wait_for_drain_and_persist_in_order -- --exact
cargo test -p feed-journal --test journal_behavior closing_queue_wakes_blocked_async_push -- --exact
cargo test -p hip3-feed --test runtime_integration lossless_ingestion_waits_for_capacity_before_core_application -- --exact
cargo test -p hip3-feed --test runtime_integration lossless_ingestion_rejects_a_closed_authoritative_journal -- --exact
cargo test -p deribit-feed --test runtime_integration lossless_ingest_waits_for_capacity_then_persists_and_applies_in_order -- --exact
cargo test -p deribit-feed --test runtime_integration lossless_ingest_does_not_apply_when_authoritative_journal_closes -- --exact
cargo test -p kraken-feed --test faults lossless_submit_waits_for_capacity_then_preserves_sequence_and_order -- --exact
cargo test -p kraken-feed --test faults nonblocking_try_submit_reports_full_while_worker_is_blocked -- --exact
cargo test -p okx-feed persistence::tests::saturated_journal_sink_waits_then_shutdown_drains_every_accepted_event -- --exact
cargo test -p okx-feed persistence::tests::temporary_clickhouse_outage_retries_without_advancing_failed_batch -- --exact
cargo test -p okx-feed persistence::tests::restart_resumes_at_cursor_without_duplicate_projection -- --exact
