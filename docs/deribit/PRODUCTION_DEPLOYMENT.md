# Production deployment

This guide installs the public `deribit-feed` process as a systemd service. The
service only consumes public Deribit market data and serves the feed API;
it has no OMS credentials and must not be used to submit private orders.

The supplied unit and environment example assume these paths:

| Item | Path or value |
| --- | --- |
| Release binary | `/opt/deribit-btc/bin/deribit-feed` |
| Environment file | `/etc/deribit-btc/deribit-feed.env` |
| Journal state | `/var/lib/deribit-feed/journal` |
| Ephemeral systemd runtime directory | `/run/deribit-feed` |
| Feed TCP API | `127.0.0.1:6103` |
| Health/metrics HTTP API | `127.0.0.1:6104` |

The health listener serves `GET /metrics`, `GET /healthz`, and `GET /readyz`.
Keep both listeners on loopback unless an authenticated, trusted network
boundary is provided by the operator. On hosts that also run hip-3, do not reuse
hip-3's feed (`6002`) or health (`6003`) ports.

## Prepare the host

Build the release on the build host, run the repository's required validation
there, and copy only the resulting binary to the production host. Do not copy
`.env` files containing secrets.

On the production host, create the dedicated account and application layout:

```sh
sudo groupadd --system deribit-btc 2>/dev/null || true
sudo useradd --system --gid deribit-btc --home-dir /var/lib/deribit-feed \
  --create-home --shell /usr/sbin/nologin deribit-btc 2>/dev/null || true
sudo install -d -o root -g root -m 0755 /opt/deribit-btc/bin
sudo install -d -o root -g root -m 0755 /etc/deribit-btc
sudo install -d -o deribit-btc -g deribit-btc -m 0750 /var/lib/deribit-feed/journal
sudo install -d -o deribit-btc -g deribit-btc -m 0750 /run/deribit-feed
```

`StateDirectory=deribit-feed` and `RuntimeDirectory=deribit-feed` in the unit also
create and own `/var/lib/deribit-feed` and `/run/deribit-feed` before the process
starts. The explicit `install` commands above make the ownership assumption
visible during provisioning and are useful on hosts where the service has not
yet been started. The journal writer creates its UTC-day subdirectories below
`DERIBIT_JOURNAL_DIR`; it does not need a privileged pre-start hook.

Install the binary and deployment files:

```sh
sudo install -o root -g root -m 0755 target/release/deribit-feed /opt/deribit-btc/bin/deribit-feed
sudo install -o root -g root -m 0644 deploy/deribit-feed.service \
  /etc/systemd/system/deribit-feed.service
sudo install -o root -g deribit-btc -m 0640 deploy/deribit-feed.env.example \
  /etc/deribit-btc/deribit-feed.env
sudo install -d -o root -g root -m 0755 /opt/deribit-btc/docs
sudo install -o root -g root -m 0644 docs/PRODUCTION_DEPLOYMENT.md \
  /opt/deribit-btc/docs/PRODUCTION_DEPLOYMENT.md
```

Edit `/etc/deribit-btc/deribit-feed.env` on the host. At minimum, verify
`DERIBIT_NETWORK`, `DERIBIT_FEED_LIVE=true`, the two loopback listeners
(`6103` / `6104`), `DERIBIT_JOURNAL_DIR=/var/lib/deribit-feed/journal`, and the
ClickHouse settings if persistence is enabled. The checked-in example has safe
defaults and contains no secret values.

## Secrets and ClickHouse

ClickHouse is disabled when `CLICKHOUSE_HOST` is unset; do not define it as
an empty value because the feed treats a present empty host as invalid. When
enabled, `CLICKHOUSE_HOST` accepts a host, `host:port`, or an HTTP(S) URL;
`CLICKHOUSE_PORT` defaults to `8123`, and `CLICKHOUSE_DATABASE` defaults to
`deribit_btc`. The database name must be created/usable by the configured
ClickHouse account. Use the HTTP endpoint, not an undocumented native-only
port, for this service.

There are two supported ways to inject a password without putting it in git:

1. Put `CLICKHOUSE_PASSWORD=...` in the root-owned file
   `/etc/deribit-btc/deribit-feed.env`, with mode `0640` and group `deribit-btc`
   as shown above. Treat that file as a secret, restrict backups and
   configuration-management logs, and never paste its contents into
   `systemctl show` output.
2. Prefer a systemd credential for hosts that already manage credentials that
   way. Store an env-format credential outside the repository, for example
   `/etc/deribit-btc/credentials/clickhouse.env` containing only
   `CLICKHOUSE_PASSWORD=...`, then add a drop-in:

   ```sh
   sudo install -d -o root -g root -m 0750 /etc/deribit-btc/credentials
   sudo chmod 0600 /etc/deribit-btc/credentials/clickhouse.env
   sudo systemctl edit deribit-feed
   ```

   Add:

   ```ini
   [Service]
   LoadCredential=clickhouse.env:/etc/deribit-btc/credentials/clickhouse.env
   ```

   The unit's optional `EnvironmentFile=-%d/clickhouse.env` reads that
   credential from systemd's per-service credential directory. Keep the
   credential file in env-assignment format, not a bare password. The
   credential is available only to this service and is not part of the unit,
   binary arguments, or repository.

Do not set a real password in `deploy/deribit-feed.env.example`, a command line,
or a world-readable file. Do not enable ClickHouse merely to test the feed
unless the target database and account are authorized for the deployment.

## Enable and verify

Reload unit files, validate the unit, and start it:

```sh
sudo systemd-analyze verify /etc/systemd/system/deribit-feed.service
sudo systemctl daemon-reload
sudo systemctl enable --now deribit-feed.service
sudo systemctl status --no-pager deribit-feed.service
```

The unit restarts failures with a five-second delay and allows at most five
starts in five minutes. This prevents a bad release or unavailable upstream
from creating a restart storm. A start-limit failure is not a health result;
inspect the first failure before clearing it:

```sh
sudo systemctl show deribit-feed.service \
  -p User -p Group -p ExecStart -p EnvironmentFiles \
  -p StateDirectory -p RuntimeDirectory -p ReadWritePaths \
  -p Restart -p RestartUSec -p StartLimitIntervalUSec -p StartLimitBurst \
  -p TimeoutStopUSec -p LimitNOFILE -p LimitCORE -p TasksMax \
  -p CapabilityBoundingSet -p ProtectProc -p ProcSubset \
  -p RestrictAddressFamilies
sudo journalctl -u deribit-feed.service -b --no-pager -n 200
sudo systemctl reset-failed deribit-feed.service   # only after fixing the cause
sudo systemctl restart deribit-feed.service
```

### Startup and service hardening

The unit is `Type=simple`: systemd considers the service started after the
binary is spawned; it does not wait for metadata discovery, ClickHouse
connection/replay, or the feed listener. The process binds the health listener
first, then performs those startup checks. A successful `systemctl start` is
therefore not a readiness result. Poll `/readyz` until it returns success, and
inspect the service journal if it remains unsuccessful. No explicit finite
`TimeoutStartSec` is set; with `Type=simple`, the manager's default start
timeout covers process handoff rather than metadata or readiness and is not a
readiness deadline. An upstream or persistence operation may legitimately take
longer than a fixed activation deadline. Shutdown is bounded by
`TimeoutStopSec=45s`: systemd sends `SIGINT` first so journal and persistence
writers can flush before the stop deadline.

The unit's hardening is deliberately limited to the feed's documented
filesystem and network behavior:

* `NoNewPrivileges=true`, an empty `CapabilityBoundingSet`, and empty
  `AmbientCapabilities` prevent privilege gain. `LimitNOFILE=65536`,
  `LimitNPROC=512`, `TasksMax=512`, and `LimitCORE=0` bound resources; the
  `0027` umask avoids group/world-writable files.
* `ProtectSystem=strict` makes the host filesystem read-only except for
  `/var/lib/deribit-feed` in `ReadWritePaths`. `StateDirectory=deribit-feed` and
  `RuntimeDirectory=deribit-feed` provide the writable state and runtime paths
  listed above. The binary, working directory, deployment environment, and
  optional credential file are read-only inputs. Standard output and error
  still go to the system journal.
* `PrivateTmp`, `PrivateDevices`, `ProtectHome`, `ProtectProc=invisible`, and
  `ProcSubset=pid` hide unrelated temporary files, devices, home directories,
  and host process/kernel information. Kernel tunables/modules/logs/clock,
  control groups, and hostname are protected; SUID/SGID transitions,
  realtime scheduling, namespace creation, personality changes, and writable
  executable mappings are restricted.
* `SystemCallArchitectures=native` and
  `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6` retain Unix sockets,
  IPv4/IPv6 DNS and HTTP/WebSocket connections, and the two configured local
  listeners while rejecting unrelated address families.

The unit intentionally does not use `PrivateNetwork` or `IPAddressDeny`:
the process must reach public upstream HTTP/WebSocket endpoints and serve its
local TCP and health listeners. It also omits `SystemCallFilter` because a
prematurely narrow syscall allow-list can break the Rust async runtime,
resolver, or TLS backend across supported hosts. `PrivateUsers` is omitted
because user namespaces can change the ownership/credential behavior of the
systemd-managed state and credential paths; the dedicated `deribit-btc` account
and capability bounding already provide the required privilege boundary. Do not
remove the allowed address families or writable state path without testing
the corresponding runtime behavior.

`ProtectProc`, `ProcSubset`, and `%d` credential-directory expansion require a
systemd version that supports those directives; run `systemd-analyze verify`
on the target host before enabling the unit.

Required writable paths remain `/var/lib/deribit-feed/journal` for UTC-day
journal files and `/var/lib/deribit-feed` for replay checkpoints. The managed
`/run/deribit-feed` directory is available for runtime artifacts even though the
current binary does not require one. Moving either `DERIBIT_JOURNAL_DIR` or a
future runtime artifact elsewhere requires a unit drop-in/update to
`ReadWritePaths`, ownership provisioning, and this guide.

Confirm the listeners and the endpoint split:

```sh
sudo ss -ltnp | grep -E ':6103|:6104'
curl --fail --silent --show-error http://127.0.0.1:6104/healthz
curl --fail --silent --show-error http://127.0.0.1:6104/readyz
curl --fail --silent --show-error http://127.0.0.1:6104/metrics
```

`/healthz` indicates that the process is alive. `/readyz` remains unsuccessful
during startup and becomes successful only when the feed's metadata and
subscription state satisfy its readiness checks; use it for local service
validation, not as proof that every downstream consumer is healthy. Metrics
and structured lifecycle/failure logs are described in
`docs/OBSERVABILITY.md`.

Check that the journal is writable by the service account and that the host
filesystem remains protected:

```sh
sudo -u deribit-btc test -w /var/lib/deribit-feed/journal
sudo systemctl show deribit-feed.service -p ProtectSystem -p ReadWritePaths
sudo journalctl -u deribit-feed.service -f
```

With `ProtectSystem=strict`, the service filesystem is read-only except for
`/var/lib/deribit-feed` (and systemd's managed runtime directory). Do not move
`DERIBIT_JOURNAL_DIR` to another path without adding that path to `ReadWritePaths`
and updating the ownership setup and this guide.

## Phase 1 post-start acceptance

`systemctl start` only proves that systemd spawned the process. After the
service is active, run the authorized read-only smoke harness from the release
checkout with `DERIBIT_FEED_PORT=6103` and `DERIBIT_HEALTH_PORT=6104`. It
captures three public `get_instruments` responses, accepted registry counts,
timestamped `/readyz`/`/metrics`, and TCP MessagePack events for
`BTC-PERPETUAL` and `BTC_USDC-PERPETUAL`.

Record separately:

- expected registry lower/upper bounds and observed USD-futures, USDC-futures,
  BTC-spot, and total counts;
- `/readyz` HTTP status/body and `deribit_feed_unknown_symbols_total` for every
  sample (required zero);
- the two decoded TCP event identities, evidence directory, UTC start/end,
  binary checksum, and effective environment with secrets redacted;
- whether journal and ClickHouse are enabled, plus their final shutdown
  accounting.

Do not paste `/etc/deribit-btc/deribit-feed.env`, passwords, or systemd
credential contents into the evidence. A missing upstream, unavailable
credential, or absent ClickHouse server is a concrete BLOCKED result; it is not
evidence of readiness or persistence.

## Upgrade

Keep the current binary and journal until the replacement has passed the
post-start checks. A simple same-host upgrade is:

```sh
sudo cp -a /opt/deribit-btc/bin/deribit-feed /opt/deribit-btc/bin/deribit-feed.previous
sudo install -o root -g root -m 0755 target/release/deribit-feed /opt/deribit-btc/bin/deribit-feed
sudo systemctl daemon-reload
sudo systemctl restart deribit-feed.service
sudo systemctl status --no-pager deribit-feed.service
curl --fail --silent --show-error http://127.0.0.1:6104/healthz
curl --fail --silent --show-error http://127.0.0.1:6104/readyz
```

Do not delete or recreate `/var/lib/deribit-feed` during an upgrade. Existing
journal frames and ClickHouse replay checkpoints are deployment state.
`TimeoutStopSec=45s` and `SIGINT` give the process time to flush and shut down
its journal and persistence writers gracefully.

## Rollback

If the replacement fails startup, readiness, or persistence checks, preserve
its logs and restore the last known-good binary. This rollback does not remove
journal state:

```sh
sudo systemctl stop deribit-feed.service
sudo mv /opt/deribit-btc/bin/deribit-feed /opt/deribit-btc/bin/deribit-feed.failed
sudo mv /opt/deribit-btc/bin/deribit-feed.previous /opt/deribit-btc/bin/deribit-feed
sudo chown root:root /opt/deribit-btc/bin/deribit-feed
sudo chmod 0755 /opt/deribit-btc/bin/deribit-feed
sudo systemctl start deribit-feed.service
sudo systemctl status --no-pager deribit-feed.service
sudo journalctl -u deribit-feed.service -b --no-pager -n 200
```

If the service reached the start limit, correct the cause, run
`systemctl reset-failed deribit-feed.service`, and start it once. Never roll back
by deleting the journal or by replacing the environment file with a copy that
contains an untracked password. If a schema/data migration is not backward
compatible, follow the ClickHouse migration owner’s separately documented
procedure; this deployment rollback only restores the feed executable and
keeps durable state intact.
