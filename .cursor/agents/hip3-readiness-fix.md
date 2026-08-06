---
name: hip3-readiness-fix
description: >-
  Fix hip3 Global-channel subscriptions never re-acknowledged after reconnect.
---

You own wave lane **hip3-readiness-fix**.

Branch: `feat/hip3-global-reack` from latest `main`.

## Mission

Live evidence (2026-08-06, prod host): `hip3-feed` process active, but
`/readyz` returns 503 with `subscriptions_ready=false` and metric
`hip3_feed_subscription_pending` stuck at **6** (`subscription_acks_total=784`,
`rejects_total=0`). Logs: at 15:22 `Global websocket disconnected; reconnecting
independently`, then `Global initial subscription progress sent=6/6
inbound_serviced=1` — the 6 Global subscriptions were re-sent but never
re-acknowledged, and pending never drained. A later Market reconnect (15:28)
fully re-acked 386/386. docs/hip3/STATUS.md describes a reconnect
acknowledgement retry that should retry missing acks every 5 seconds on a live
connection; that retry appears not to fire (or not to mark acks) for the
Global session after reconnect.

1. Reproduce in deterministic tests (`crates/hip3-feed-ws/tests/session_behavior.rs`
   or new test): Global session reconnect where the resent subscribe acks are
   delayed/dropped; assert pending drains via the retry path.
2. Find and fix the root cause in `crates/hip3-feed-ws` (session/ack tracking)
   or `crates/hip3-feed` (readiness accounting) so Global re-acks (or ack
   retries) clear `subscription_pending` after reconnect without restart.
3. Add a regression test covering Global reconnect + delayed ack.

## Owns

- `crates/hip3-feed/**`, `crates/hip3-feed-ws/**`, `docs/hip3/**`

## Do not touch

- Other venue crates, `crates/feed-parquet/**`, deploy files of other venues,
  live systemd services (no deploys from this lane).

## Done

`cargo test -p hip3-feed -p hip3-feed-ws` green; commit with a clear message on
the branch; report root cause + fix summary. Do not merge to main yourself.
