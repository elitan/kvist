# High availability

[← Self-hosting](self-hosting.md) · [README](../README.md)

Kvist runs a 2-node PacificA primary/standby cluster backed by an S3-compatible bucket (or a shared `file://` directory for local testing). Object storage conditional writes (`If-Match` / `If-None-Match`) act as the `ConfigStore` for epochs and primary leases, so you do not need etcd, Consul, or a 3-node Raft quorum.

## Topology

- **Primary** serves read/write Postgres traffic, streams WAL frames and 4 KiB CoW pages to the standby over `--ha-repl-listen`, and renews its lease in `ConfigStore`.
- **Standby** applies streamed WAL frames, sends `KACK` durability acknowledgements, serves read-only queries (`pg_is_in_recovery() = true`), and promotes automatically when the primary lease expires or is surrendered.
- **`ConfigStore` + WAL fallback bucket** stores cluster epoch/lease state and holds degraded WAL segments when the standby is unreachable.

Start two nodes pointing at the same cluster ID and config store (set `KVIST_S3_ACCESS_KEY_ID`, `KVIST_S3_SECRET_ACCESS_KEY`, `KVIST_HA_REPL_SECRET`, and `KVIST_ADMIN_TOKEN` on both nodes; bind `--ha-repl-listen` to a private interface in production):

```sh
# Node A
kvistdb --data-dir /var/lib/kvist-a --listen 0.0.0.0:5432 --http-listen 10.0.0.1:8080 --ha-node-id node-a --ha-cluster-id prod --ha-config-store s3://my-bucket/prod --ha-role auto --ha-repl-listen 127.0.0.1:5433 --ha-advertise-pg 10.0.0.1:5432 --ha-advertise-repl 10.0.0.1:5433 --ha-sync-mode s3-wal-fallback --ha-sync-standbys node-b

# Node B
kvistdb --data-dir /var/lib/kvist-b --listen 0.0.0.0:5432 --http-listen 10.0.0.2:8080 --ha-node-id node-b --ha-cluster-id prod --ha-config-store s3://my-bucket/prod --ha-role auto --ha-repl-listen 127.0.0.1:5433 --ha-advertise-pg 10.0.0.2:5432 --ha-advertise-repl 10.0.0.2:5433 --ha-sync-mode s3-wal-fallback --ha-sync-standbys node-a
```

See `kvistdb --help` for the full flag list and [Self-hosting](self-hosting.md#configuration) for the matching HA and S3 environment variables.

## Durability modes and `s3-wal-fallback` (RPO = 0)

| Mode | Steady state | During standby outage | RPO |
|---|---|---|---|
| `s3-wal-fallback` (default) | Waits for standby `KACK` | Advances epoch in `ConfigStore` and waits for WAL segments to land in S3 (`degraded_s3_wal: true`) | `0` |
| `strict` | Waits for standby `KACK` | Fails commits (`57014`) after `ack_timeout` until the standby reconnects | `0` |
| `async` | Local fsync only | Continues locally without waiting for peers | Non-zero |

In `s3-wal-fallback`, if the primary crashes while degraded, the standby replays every sealed and unsealed S3 WAL segment up to `s3_wal_durable_lsn` before accepting writes at `term + 1`.

Every PostgreSQL wire write commit (`INSERT`/`UPDATE`/`DELETE`, `COMMIT`, `COPY`, DDL, `ANALYZE`) awaits `KACK` or `s3-wal-fallback` durability asynchronously before returning `CommandComplete` to the client; read-only `SELECT` queries skip the durability barrier.

## Client routing and proxy forwarding

### Direct PostgreSQL drivers

Standard `libpq`-compatible drivers (`psql`, `psycopg`, `pg`, `tokio-postgres`, `sqlx`) find the active primary automatically when configured with both hosts and `target_session_attrs=read-write`:

```text
postgresql://postgres:<password>@10.0.0.1:5432,10.0.0.2:5432/postgres?sslmode=require&target_session_attrs=read-write
```

Standbys report `SELECT pg_is_in_recovery()` as `true` and reject writes with SQLSTATE `25006` (`read_only_sql_transaction`). When a standby promotes, `pg_is_in_recovery()` flips to `false` immediately.

### `kvist-proxy` remote-primary forwarding

When sitting behind `kvist-proxy`, attach a `PrimaryResolver` (or update the route's `RouteTarget::RemotePrimary`) from the coordinator's `primary_pg_addr`. The proxy replays the client startup handshake (with optional TLS and `kvist.branch` forwarding) to the current primary so applications keep a single stable endpoint across failovers.

## Health-check probes and Prometheus metrics

Enable `--http-listen` (or `KVIST_HTTP_LISTEN`) to expose HTTP/1.1 probes and Prometheus metrics on each node:

- `GET /healthz` — liveness probe. Returns `200` for `primary`, `standby`, `starting`, `fenced`, and degraded `s3-wal-fallback` (`status: "degraded"`), and `503` only when `stopped`.
- `GET /readyz` — readiness probe for load balancers:
  - `/readyz` or `/readyz?role=primary` returns `200` only on the active primary (`503` otherwise).
  - `/readyz?role=standby` returns `200` only on a live standby (for read-replica pools).
  - `/readyz?role=any` returns `200` on either a live primary or standby.
- `GET /metrics` — Prometheus text exposition (`text/plain; version=0.0.4; charset=utf-8`), available in both standalone and HA modes without `KVIST_ADMIN_TOKEN`. Exports process liveness/uptime (`kvistdb_up`, `kvistdb_uptime_seconds`, `kvistdb_ha_enabled`), HA role/term/recovery/degraded/lease/LSN/lag gauges (`kvistdb_ha_*`), local store metrics (`kvistdb_branches_total`, `kvistdb_snapshots_total`, `kvistdb_commits_total`, `kvistdb_page_read_ewma_seconds`, `kvistdb_writeback_throttled`), query admission QoS (`kvistdb_admission_*`), and query memory/OOM shedding telemetry (`kvistdb_query_memory_*`, `kvistdb_query_oom_rejected_total`, `kvistdb_standard_memory_shed_total`).

## Planned zero-downtime switchover

Set `KVIST_ADMIN_TOKEN` on both nodes (mutating HA endpoints return `403` when unset) and use `kvistdb ha` to inspect and switch over cleanly. You can also set `KVIST_HA_URL` instead of repeating `--url`.

1. Verify both nodes are healthy and the standby is caught up (`local_lsn == standby_caught_up_lsn`):

```sh
kvistdb ha status --url http://10.0.0.1:8080
kvistdb ha status --url http://10.0.0.2:8080 --json
```

2. Hand off the current primary. `step-down` waits for the standby to reach `local_lsn`, demotes the local store to read-only, flushes any remaining fallback frames, and surrenders the lease in `ConfigStore`:

```sh
kvistdb ha step-down --url http://10.0.0.1:8080 --timeout 15
```

3. Promote the standby to `term + 1` (if automatic failover is disabled, or to trigger immediate promotion):

```sh
kvistdb ha promote --url http://10.0.0.2:8080 --json
```

Pass `--token <token>` on `step-down` or `promote` if you prefer a flag over `KVIST_ADMIN_TOKEN` (the environment variable keeps the secret out of process lists).

## Split-brain and fencing recovery

- **Monotonic self-fencing:** The primary tracks lease validity with a monotonic clock (`LocalLeaseGuard`), immune to NTP or wall-clock jumps. If it loses contact with `ConfigStore` and cannot renew before the safety margin expires, it transitions to `fenced`, evicts active Postgres sessions, and rejects writes with SQLSTATE `25006` before any standby can take over.
- **Active-lease guard on promote:** `kvistdb ha promote` fails with `HTTP 409 Conflict` if the current primary's lease has not expired or been surrendered.
- **Emergency `--force` promotion:** Only run `kvistdb ha promote --url http://10.0.0.2:8080 --force` when the old primary is confirmed dead or network-isolated and cannot serve writes; bypassing an active lease on a healthy primary risks split-brain until the old node self-fences.
- **Rejoining a former primary:** Once a new primary holds a higher `term` in `ConfigStore`, a fenced or restarted old primary automatically rejoins as a standby and catches up from the new primary.
