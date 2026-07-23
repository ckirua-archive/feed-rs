# Deploy overview (feed-rs)

Three separate binaries and systemd units. Ports, ClickHouse databases, env
prefixes, and journal paths stay isolated.

| Binary | Feed TCP | Health | CH DB | Env prefix | Unit | Deploy tree |
|--------|----------|--------|-------|------------|------|-------------|
| `hip3-feed` | `6002` | `6003` | `hyperliquid` | `HL_` | `hip3-feed.service` | [`deploy/hip3/`](../deploy/hip3/) |
| `deribit-feed` | `6103` | `6104` | `deribit_btc` | `DERIBIT_` | `deribit-feed.service` | [`deploy/deribit/`](../deploy/deribit/) |
| `kraken-feed` | `6203` | `6204` | `kraken_eu` | `KRAKEN_` | `kraken-feed.service` | [`deploy/kraken/`](../deploy/kraken/) |

Deploy env files under `deploy/*/…env.example` are the source of truth for ports.
Deribit docs previously drifted to `6003`/`6004`; they are corrected to `6103`/`6104`.

Per-venue runtime notes:

- Hip-3: [`docs/hip3/`](hip3/)
- Deribit: [`docs/deribit/`](deribit/)
- Kraken: [`docs/kraken/`](kraken/)

Production path cutover from the legacy single-venue repos is documented in
[`MIGRATION.md`](MIGRATION.md) and is intentionally a follow-up (do not edit live
systemd during the monorepo import).
