# Self-hosting

[← Back to the README](../README.md)

Kvist ships as two binaries:

| Binary | What it is | Authentication |
|---|---|---|
| `kvistdb` | The database server on its own | A separate password for each [branch](branching.md). Turn on [TLS](#the-kvistdb-server) before you accept connections from other machines |
| `kvist` (built as `app` from source) | Database, web dashboard, REST API and branch proxy | Dashboard login, API keys, and a separate SCRAM-SHA-256 password for every [branch](branching.md) |

## Install

> [!NOTE]
> The first Kvist release is not published yet, so the installer, the images on GHCR and the Homebrew formula do not work today. Until then, [build from source](#build-from-source) or build the Docker images yourself.

### Prebuilt binaries

For Linux (x86\_64 and ARM64) and Apple Silicon macOS. The installer checks the SHA-256 checksums:

```sh
# Standalone database server (`kvistdb`)
curl -fsSL https://raw.githubusercontent.com/elitan/kvist/main/scripts/install.sh | sh

# Both `kvistdb` and the full `kvist` server (dashboard + REST API + proxy)
curl -fsSL https://raw.githubusercontent.com/elitan/kvist/main/scripts/install.sh | sh -s -- --with-server
```

Set `KVIST_VERSION=v0.3.0` to pin a release or `KVIST_INSTALL_DIR=/usr/local/bin` to change the target directory (default: `~/.local/bin`).

### Docker

Every release publishes images for `linux/amd64` and `linux/arm64` to GHCR. They run as the non-root user `kvist` and keep their data in the `/data` volume:

```sh
# The full server (dashboard on :3000, Postgres on :54320)
docker run -d --name kvist \
  -p 3000:3000 \
  -p 54320:54320 \
  -v kvist-data:/data \
  ghcr.io/elitan/kvist:latest

# Only the database (Postgres on :5432)
docker run -d --name kvistdb \
  -p 127.0.0.1:5432:5432 \
  -v kvistdb-data:/data \
  ghcr.io/elitan/kvistdb:latest
```

To build locally from the multi-stage [`Dockerfile`](../Dockerfile):

```sh
docker build -t kvist .                  # full server (`kvist` target, default)
docker build --target kvistdb -t kvistdb . # standalone database (`kvistdb` target)
```

### Homebrew

Every release has a `kvist.rb` formula with its checksums. Once it is published to a tap:

```sh
brew install elitan/tap/kvist
```

### Build from source

Build the standalone database with `cargo install --locked --path crates/kvist-db`, or build the full version with `just setup && just build` and run `./target/release/app`. Building the full server needs Rust, Bun and [just](https://github.com/casey/just). Check the installed version with `kvistdb --version` or `kvist --version`.

## The `kvistdb` server

To accept encrypted connections from other machines:

```sh
kvistdb --listen 0.0.0.0:5432 --tls-cert cert.pem --tls-key key.pem
```

Clients choose whether to use TLS, so connect with `sslmode=require` or stricter. `kvistdb` reads the certificate when it starts, so restart it after renewing. The full server [reloads its certificate](#proxy-tls) by itself.

Each branch has its own password. Get its connection string with `kvistdb branch url <name>`. With `--no-password`, everyone who can reach the port can open every branch.

The `kvistdb branch` commands reach the server through a Unix socket in the data folder, which only your user can open.

Time travel and `--at` reach back 7 days. Older history is dropped every hour, or when you run `VACUUM`. Branches and snapshots are always kept. Change the limit with `--retention-hours <N>`, or keep everything with `--retention-hours forever`. Freed space in the data file is reused, and unused space at the end of the file goes back to the disk. After deleting a lot of data it can take a few writes and another `VACUUM` before the file gets small, as pages still in use are not moved.

The full server has no such option. It uses the point-in-time window of each project instead (see [Backups](#backups-and-restore)), but always keeps the last hour, and cleans up at most every 6 hours.

To cap how many Copy-on-Write delta bytes any single branch can grow before writes fail with PostgreSQL SQLSTATE `53100` (`disk_full`), pass `--max-branch-bytes <BYTES>` to `kvistdb` or set `KVIST_MAX_BRANCH_BYTES` on either server (`0` or unset leaves branches unlimited).

### Multi-tenant branch isolation

In `kvistdb`, `main` runs in the protected tier (lock-free priority admission, unrestricted timeouts, full dirty-page writeback headroom, and full query memory headroom), while every other branch runs in the standard tier (async priority admission with lock-holder bypass, 50% dirty-page writeback watermark under protected writes, and 70% global query memory shedding watermark). By default `kvistdb` caps global query memory to a quarter of machine or container memory between 256 and 1024 MiB (`--max-query-memory-mb` / `KVIST_MAX_QUERY_MEMORY_MB`; set `0` for unlimited) and limits each non-`main` branch to 4 concurrent queries before queuing (`--standard-branch-max-concurrent-queries` / `KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES`). Optionally set non-overridable ceilings for non-`main` branches with `--standard-branch-work-mem-mb`, `--standard-branch-statement-timeout-ms`, `--standard-branch-idle-in-tx-timeout-ms`, and `--standard-branch-transaction-timeout-ms` (or the matching environment variables in [Configuration](#configuration)).

### High availability (PacificA failover)

Run two `kvistdb` nodes backed by a shared S3-compatible bucket (or `file://` directory for local testing) for automatic zero-RPO failover with no external consensus service:

```sh
kvistdb --data-dir /var/lib/kvist-a --listen 0.0.0.0:5432 --http-listen 127.0.0.1:8080 --ha-node-id node-a --ha-cluster-id prod --ha-config-store s3://my-bucket/prod --ha-role auto --ha-repl-listen 127.0.0.1:5433 --ha-advertise-pg 10.0.0.1:5432 --ha-advertise-repl 10.0.0.1:5433 --ha-sync-mode s3-wal-fallback --ha-sync-standbys node-b
```

With `--http-listen`, `kvistdb` serves `/healthz` (liveness), `/readyz` (`200` on primary, `503` on standby or fenced; add `?role=standby` or `?role=any` for read probes), `GET /metrics` (Prometheus text exposition for HA, store, admission QoS, and query memory metrics, available in both standalone and HA modes), and `GET /ha/status`. Set `KVIST_ADMIN_TOKEN` to enable authenticated `POST /ha/step-down` and `POST /ha/promote` switchover endpoints (`Authorization: Bearer <token>`; disabled when unset), or operate them with `kvistdb ha status`, `kvistdb ha step-down`, and `kvistdb ha promote`. Set `KVIST_HA_REPL_SECRET` on both nodes and bind `--ha-repl-listen` to a private interface in production to authenticate replication traffic. See the [High availability guide](high-availability.md) for topology, `s3-wal-fallback`, driver routing, planned switchover, and fencing recovery.

### Memory

Kvist keeps data pages in memory, so that it does not have to read them again:

- `kvistdb` uses up to 256 MB, also on large machines, because there can be many of them on one machine.
- The full server uses a quarter of the memory of the machine, or of the container if that has a limit, but at least 256 MB and at most 1 GB. All projects share it.

Set `KVIST_CACHE_MB` to choose another size for either of them. If your tables and indexes are larger than 256 MB, a larger size makes queries on them faster:

```sh
KVIST_CACHE_MB=2048 kvistdb
```

Leave room for the rest. Queries and connections need memory too, and so do changes that are not yet in the data file: up to 256 MB for each project.

## Connect

All branches share one proxy port (`54320` by default). Put the branch name in the username and use that branch's password (from **Connect** in the dashboard, or `/api/v1/branches/{slug}/connection`):

```sh
psql "postgresql://postgres%40feat-checkout:<password>@127.0.0.1:54320/postgres?sslmode=disable"
```

Or use Neon's `options` if your driver does not like `@` in the username:

```sh
psql "postgresql://postgres:<password>@127.0.0.1:54320/postgres?sslmode=disable&options=endpoint%3Dfeat-checkout"
```

For a project other than the default one, put its slug first: `my-project%2Ffeat-checkout`.

### Proxy address

`KVIST_PROXY_HOST` is the IP address the proxy listens on. `KVIST_PROXY_PUBLIC_HOST` is the name or address that clients use, and that connection strings show. To accept connections from other machines at `db.example.com`:

```sh
KVIST_PROXY_HOST=0.0.0.0
KVIST_PROXY_PUBLIC_HOST=db.example.com
```

### Proxy TLS

Set `KVIST_PROXY_TLS_CERT` and `KVIST_PROXY_TLS_KEY` to PEM files, and connect with `sslmode=require`. Set `KVIST_PROXY_REQUIRE_TLS=1` as well to refuse connections without TLS. It does nothing without a certificate.

The server looks for a new certificate every 30 seconds and on `SIGHUP`. Open connections stay open. If the new files are not valid, it keeps using the old certificate.

With `KVIST_PROXY_SNI_DOMAIN=db.example.com`, clients can also choose the branch by host name: `feat-checkout.db.example.com`, or `feat-checkout.my-project.db.example.com` for another project.

## REST API

Create a branch that deletes itself after 24 hours:

```sh
curl -X POST http://localhost:3000/api/v1/branches \
  -H "Authorization: Bearer $KVIST_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"name": "pr-42", "ttlHours": 24}'
```

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/health` | Check the control-plane database, the root branches and the free disk space |
| `GET` | `/metrics` | Prometheus metrics (needs `METRICS_TOKEN`, a login, or an API key without a project or prefix) |
| `GET` | `/api/v1/openapi.json` | OpenAPI 3.1 document with all parameters and responses |
| `GET` `POST` | `/api/v1/projects` | List or create projects |
| `GET` `DELETE` | `/api/v1/projects/{slug}` | Inspect or delete a project |
| `GET` `POST` | `/api/v1/branches` | List or create branches. Create from a branch, a `snapshotId`, or the past with `atTimestamp` or `atCommit` |
| `GET` `PATCH` `DELETE` | `/api/v1/branches/{slug}` | Inspect a branch, change its expiry and protection, or delete it |
| `GET` | `/api/v1/branches/{slug}/connection` | Get the connection strings and password |
| `POST` | `/api/v1/branches/{slug}/rotate-password` | Change the password and end open sessions |
| `POST` | `/api/v1/branches/{slug}/reset` | Make the branch a fresh copy of its parent |
| `GET` | `/api/v1/branches/{slug}/logs` | Latest slow and failed queries |
| `GET` `POST` | `/api/v1/branches/{slug}/snapshots` | List or take snapshots |
| `GET` | `/api/v1/branches/{slug}/diff` | Changed definitions and rows against the parent, or `?base=` |
| `GET` | `/api/v1/branches/{slug}/diff/sql` | Runnable PostgreSQL DDL for schema changes against the parent, or `?base=` (`?twoWay=true` for 2-way) |
| `POST` | `/api/v1/branches/{slug}/query` | Run SQL |
| `GET` | `/api/v1/branches/{slug}/metrics` | Storage and activity of the branch, with its sessions |
| `GET` | `/api/v1/branches/{slug}/roles` | List roles |
| `GET` | `/api/v1/branches/{slug}/databases` | List databases |

Run SQL and get the rows as JSON:

```sh
curl -X POST http://localhost:3000/api/v1/branches/pr-42/query \
  -H "Authorization: Bearer $KVIST_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT 1 AS one", "readOnly": true}'
```

The answer is `{"result": {"columns": [...], "rows": [...], ...}}`, with at most 5,000 rows or 10 MB. A query can take 30 seconds. Add `asOfCommit` to read the past. Writing to a protected branch needs `"confirmProtectedWrite": true`.

Every branch path also exists as `/api/v1/projects/{slug}/branches/{branch}`. The short form uses the project of the key, or else the first one. Add `?project=` to choose another, or `"project"` to the body when you create a branch. `GET /api/v1/branches` lists the branches of all projects unless you choose one. Errors are `{"error": "..."}` with a matching status code. If your SQL failed when it ran, there is also `postgres` with the `code`, `message`, `detail` and `hint` of PostgreSQL.

You can also [use the `kvistdb` command](branching.md#manage-a-full-server) instead of calling the API yourself.

### API keys

Create keys in **API & Settings**. Each key has a role:

| Role | Allows |
|---|---|
| `read` | See branches, without passwords, and run SQL that only reads |
| `write` | Also create, change, reset and delete branches, and get their connection strings |
| `admin` | Also change branch protection, and create and delete projects |

You can limit a key further:

- **Project:** the key only works for that project, and stops working when the project is deleted.
- **Branch prefix:** the key only works for branches whose slug starts with the prefix, such as `agent-`. It can still copy the root branch and compare with it, but not write to it.
- **Expiry:** the key stops working at that time.

Only an `admin` key without a project or prefix can create projects or call the dashboard's own RPC endpoints.

## Backups and restore

Open **Backups & PITR** in the dashboard to change these settings for each project:

| Setting | Default |
|---|---|
| Point-in-time window: how far back you can restore | 7 days |
| Full backups | Every 24 hours |
| Keep backups for | 365 days |
| Copy backups to S3 or Cloudflare R2 | Off |

For off-site copies, set `KVIST_S3_ACCESS_KEY_ID` and `KVIST_S3_SECRET_ACCESS_KEY`, enter the endpoint and bucket in the dashboard, and use **Test S3 connection**.

> [!WARNING]
> A copy to S3 is one compressed file. It is built in memory, and S3 takes at most 5 GB at once. If a copy fails, the whole backup fails: the local one is removed too, and an alert is sent. Leave S3 off for larger projects.

Full backups on a schedule and point-in-time restore cover the root branch (`main`), not its child branches.

You can restore a backup or a moment in the past to a new branch, or in place. For a moment in the past you get the nearest saved point: the last commit at that time or before. The dashboard shows its exact time before you restore, and `branches.recoveryPoint` returns it. `backups.status` has the earliest time you can pick (`pitrEarliestAt`). Restoring in place first takes a snapshot of the current state, and is refused for protected branches. If the local copy of a backup is gone, it is downloaded from S3. The whole backup is checked with SHA-256 before anything is restored.

A restore that takes longer than about 20 s goes on in the background. The dashboard shows how it ends. If you use the API in a script, note that this answer also has HTTP status 200, so check `status` in the body. The key needs full access:

```bash
rpc() { curl -sS "http://localhost:3000/rpc/$1" -H "Authorization: Bearer $KVIST_API_KEY" -H 'content-type: application/json' -d "$2"; }

out=$(rpc backups.recoverFromBackup '{"backupId":"<id>","mode":"restore_in_place"}')
# "done", or "running" with an id to ask for. An error has no status.
status=$(jq -r .status <<<"$out"); id=$(jq -r .restore.id <<<"$out")
while [ "$status" = running ]; do
  sleep 5
  out=$(rpc backups.getRestore "{\"id\":\"$id\"}"); status=$(jq -r .status <<<"$out")
done
[ "$status" = done ] || echo "check the branch: $(jq -r '.error // .message' <<<"$out")"
```

`backups.create` can answer `running` too. Then `backups.list` shows when the backup is ready.

Ask with `backups.getRestore`, which never starts a restore. Calling `backups.recoverFromBackup` again after the end restores the backup once more. The result is kept for an hour, but not across a restart of the server. After that the answer is `unknown restore`: look at the branch before you start again.

A backup can't be deleted while it is restored. If the server stops before the end, the branch usually keeps its old data, and a new branch is not there.

A backup is one file with all data and history, so it needs as much free disk space as the project's data file.

Only full backups are copied to S3, so changes since the last one are lost if you lose the disk.

Users, projects, settings and the list of backups are in the control-plane database, which has its own backups. To move to a new machine you need these too:

```sh
kvist backup            # Back up the control-plane database now
kvist restore --latest  # Restore the newest one, with the server stopped
```

This also happens every day at 03:00 UTC (`BACKUP_SCHEDULE`). Set `BACKUP_S3_BUCKET` and the other `BACKUP_S3_*` variables to store these backups in S3 as well. Neither backup has the `kvistdb.secret` file that each project keeps in `KVIST_DATA_DIR`. The password of `main` is made from it, so copy it too, or `main` gets a new password.

## Stop and upgrade

On `SIGTERM` or `SIGINT`, both servers stop accepting connections and tell idle clients that they are going away (SQLSTATE `57P01`). Transactions and running queries can finish for up to 30 seconds. Change that with `KVIST_DRAIN_TIMEOUT_SECS`, or `--drain-timeout-secs <N>` for `kvistdb`. After that they are ended and rolled back. Backups and restores stop right away. A second signal ends the server without waiting.

> [!NOTE]
> `docker stop` kills the container after 10 seconds. Nothing that was committed is lost, but use `docker stop -t 40` if transactions may need longer.

To upgrade without refusing a connection, replace the program file and send `SIGUSR2`:

```sh
mv kvistdb-new /usr/local/bin/kvistdb   # not cp, which would write into the running program
kill -USR2 <pid>
```

The server starts the new program with the same arguments and environment, and gives it the listening sockets. If the new program can't start, for example because of a broken certificate or a failing migration, the old one goes on. Otherwise the old one stops as above. The new one opens the data when the old one is done, and new clients wait until then. So how long they wait depends on your longest transaction, and `KVIST_DRAIN_TIMEOUT_SECS` is the limit. Clients that were connected have to connect again. Their queries can no longer be cancelled from another connection, such as with Ctrl-C in `psql`.

The new program has another process ID. With a supervisor that watches the first one, such as systemd, let systemd open the sockets instead. Then `systemctl restart` refuses nobody either:

```ini
# kvistdb.socket
[Socket]
ListenStream=127.0.0.1:5432

[Install]
WantedBy=sockets.target
```

```ini
# kvistdb.service
[Service]
ExecStart=/usr/local/bin/kvistdb --data-dir /var/lib/kvistdb
TimeoutStopSec=40
```

The full server has two sockets. Use one `.socket` file for each, with `FileDescriptorName=pg` for Postgres and `FileDescriptorName=http` for the dashboard, and add `Service=kvist.service` to both and `Sockets=` with both names to the service. In a container, replace the container.

## Security

- **Dashboard:** needs a login. The first visit asks you to create an admin, or set `KVIST_ADMIN_EMAIL` and `KVIST_ADMIN_PASSWORD`.
- **REST API:** refuses every request until you create an [API key](#api-keys).
- **Databases:** every branch has its own password, which does not open any other branch. Changing it ends open sessions. Use [TLS](#proxy-tls) if clients connect over a network.
- **Protected branches:** can't be deleted, reset or restored in place, and writes from the SQL editor and REST API need a confirmation. Database connections can still write.

## Monitoring

- The **Monitoring** tab of a branch shows its sessions, and can cancel a query or end a session. It also shows the queries that take the most time, and the latest slow and failed ones. Values in the SQL are replaced with `?` before it is stored. All of this is in memory: at most 256 queries and 256 log entries per branch, gone after a restart.
- The **Activity** page shows who changed what.
- `/metrics` is for Prometheus, and `/api/v1/health` for a load balancer or uptime check.
- `KVIST_ALERT_WEBHOOK_URL` gets a message when a backup fails, for example. With `KVIST_ALERT_WEBHOOK_SECRET`, it is signed with HMAC-SHA256 in the header `X-Kvist-Signature-256`.

## Configuration

All environment variables are optional (see [`.env.example`](../.env.example)):

| Variable | Default | Description |
|---|---|---|
| `HOST` / `PORT` | `0.0.0.0` / `3000` | Address and port of the dashboard and REST API |
| `DATABASE_URL` | `sqlite:data/app.db` | SQLite database for users, projects and settings |
| `KVIST_DATA_DIR` | `data/kvist` | Where the databases and their backups are stored |
| `KVIST_PROXY_HOST` / `KVIST_PROXY_PORT` | `127.0.0.1` / `54320` | IP address and port for Postgres clients |
| `KVIST_PROXY_PUBLIC_HOST` / `KVIST_PROXY_PUBLIC_PORT` | bind host/port (`localhost` if wildcard) | Host and port in the connection strings |
| `KVIST_PROXY_TLS_CERT` / `KVIST_PROXY_TLS_KEY` | unset | PEM files to turn on TLS for Postgres clients |
| `KVIST_PROXY_TLS_RELOAD_SECS` | `30` | How often to look for a new certificate (`0`: only on `SIGHUP`) |
| `KVIST_PROXY_REQUIRE_TLS` | `false` | Refuse Postgres clients without TLS. Needs a certificate and key |
| `KVIST_PROXY_SNI_DOMAIN` | unset | Choose the branch by [host name](#proxy-tls) below this domain |
| `KVIST_AUTH_DISABLED` | `false` | Turn off the dashboard login (dev only) |
| `KVIST_DB_AUTH_DISABLED` | `false` | Turn off the passwords of branches (dev only) |
| `KVIST_ADMIN_EMAIL` / `KVIST_ADMIN_PASSWORD` / `KVIST_ADMIN_NAME` | unset | Create the first admin without the setup screen |
| `KVIST_ALLOW_SIGNUP` | `false` | Let anyone who can open the dashboard create an account |
| `KVIST_ADMIN_ALLOW_LOCALHOST` | `false` | Open `/_admin` without a login from the same machine (dev only) |
| `KVIST_ALLOW_OPEN_API` | `false` | Open `/api/v1` to everyone while there are no API keys (dev only) |
| `KVIST_S3_ACCESS_KEY_ID` / `KVIST_S3_SECRET_ACCESS_KEY` | unset | Credentials for [copies of backups](#backups-and-restore) and HA S3 config stores. `S3_*` and `AWS_*` names work too |
| `KVIST_S3_ENDPOINT` / `KVIST_S3_REGION` | AWS S3 / `us-east-1` | Optional S3 endpoint and region for `kvistdb` HA `s3://` config stores (`S3_*` and `AWS_*` fallbacks work too) |
| `KVIST_HTTP_LISTEN` | unset | Optional HTTP health, Prometheus `/metrics`, and HA admin address for `kvistdb` (`--http-listen`) |
| `KVIST_ADMIN_TOKEN` | unset | Bearer token for `kvistdb` `POST /ha/step-down` and `POST /ha/promote` (endpoints stay disabled when unset) |
| `KVIST_HA_NODE_ID` / `KVIST_HA_CLUSTER_ID` | unset | Node and cluster IDs that opt `kvistdb` into [high availability](#high-availability-pacifica-failover) (`--ha-node-id`, `--ha-cluster-id`) |
| `KVIST_HA_CONFIG_STORE` | unset | HA `ConfigStore` and WAL fallback URI (`file://`, `s3://`, `http://`, or `https://`; `--ha-config-store`) |
| `KVIST_HA_ROLE` / `KVIST_HA_REPL_LISTEN` | `auto` / `127.0.0.1:5433` | Initial HA role (`auto`, `primary`, `standby`) and replication bind address (`--ha-role`, `--ha-repl-listen`) |
| `KVIST_HA_ADVERTISE_PG` / `KVIST_HA_ADVERTISE_REPL` | listen addresses | Postgres and replication addresses published in `ConfigStore` (`--ha-advertise-pg`, `--ha-advertise-repl`) |
| `KVIST_HA_SYNC_MODE` / `KVIST_HA_SYNC_STANDBYS` | `s3-wal-fallback` / empty | Commit durability mode (`s3-wal-fallback`, `strict`, `async`) and comma-separated sync standby IDs (`--ha-sync-mode`, `--ha-sync-standbys`) |
| `KVIST_HA_REPL_SECRET` | unset | Shared HMAC secret authenticating `kvistdb` HA replication peers (required on non-loopback addresses) |
| `KVIST_ALERT_WEBHOOK_URL` / `KVIST_ALERT_WEBHOOK_SECRET` | unset | Where to send alerts, and the secret to sign them |
| `METRICS_TOKEN` / `KVIST_PUBLIC_METRICS` | unset / `false` | Bearer token for `/metrics`, or open it to everyone |
| `KVIST_SLOW_QUERY_MS` | `250` | Log queries that take at least this long (`0` logs all, `-1` logs only failed ones) |
| `KVIST_ACTIVITY_RETENTION_DAYS` | `90` | Delete entries of the audit log and branch events after this many days (`0` keeps them) |
| `KVIST_IDLE_TIMEOUT_SECS` | `0` | Stop branches without connections after this time, except root branches (`0` keeps them running) |
| `KVIST_PROXY_MAX_CONNECTIONS` / `KVIST_PROXY_MAX_CONNECTIONS_PER_BRANCH` | `1024` / `256` | Most open connections, in total and for one branch |
| `KVIST_DRAIN_TIMEOUT_SECS` | `30` | How long transactions, requests and jobs may take to finish when the server [stops](#stop-and-upgrade). Also works for `kvistdb`. The old name `KVIST_SHUTDOWN_DRAIN_SECS` still works for the full server |
| `KVIST_MIN_FREE_DISK_MB` | `100` | Report the server as unhealthy, and refuse backups and restores, when less disk space is free |
| `KVIST_CACHE_MB` | a quarter of the memory, 256 to 1024 | Memory for data pages, shared by all projects. Also works for `kvistdb`, where the default is 256 (see [Memory](#memory)) |
| `KVIST_MAX_COPY_BYTES` | `268435456` | Largest `COPY FROM STDIN` (256 MiB). Also works for `kvistdb` |
| `KVIST_MAX_BRANCH_BYTES` | unset | Maximum CoW delta bytes per branch (`0` or unset: unlimited). Also works for `kvistdb` |
| `KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS` | unset | Non-overridable `statement_timeout` ceiling in ms for non-protected branches (`0` or unset: unlimited). Also works for `kvistdb` (`--standard-branch-statement-timeout-ms`) |
| `KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS` | unset | Non-overridable `idle_in_transaction_session_timeout` ceiling in ms for non-protected branches (`0` or unset: unlimited). Also works for `kvistdb` (`--standard-branch-idle-in-tx-timeout-ms`) |
| `KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS` | unset | Non-overridable `transaction_timeout` ceiling in ms for non-protected branches (`0` or unset: unlimited). Also works for `kvistdb` (`--standard-branch-transaction-timeout-ms`) |
| `KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES` | `4` | Maximum concurrent queries per non-protected branch before async priority queuing. Also works for `kvistdb` (`--standard-branch-max-concurrent-queries`) |
| `KVIST_INLINE_EXEC` | `true` | Run short cache-hot queries inline on Tokio workers (`0` or `false` offloads every general statement). Also works for `kvistdb` |
| `KVIST_AUTO_ANALYZE` | `true` | Run background lazy auto-`ANALYZE` to populate CBO statistics (`0` or `false` disables it). Also works for `kvistdb` |
| `KVIST_MAX_QUERY_MEMORY_MB` | `kvist`: unset; `kvistdb`: a quarter of memory, 256 to 1024 | Global query memory cap across all branches in MiB (`0`: unlimited); non-protected branches shed at 70% so protected branches keep headroom. Also works for `kvistdb` (`--max-query-memory-mb`) |
| `KVIST_STANDARD_BRANCH_WORK_MEM_MB` | unset | Non-overridable `work_mem` ceiling in MiB for non-protected branches (`0` or unset: unlimited). Unlike PostgreSQL, Kvist aborts queries with SQLSTATE `53200` at the limit rather than spilling to disk. Also works for `kvistdb` (`--standard-branch-work-mem-mb`) |
| `BACKUP_SCHEDULE` / `BACKUP_KEEP` | daily / `14` | When to back up the control-plane database (`off` disables it), and how many to keep |
| `BACKUP_DIR` | `data/backups` | Where those backups are stored |
| `BACKUP_S3_BUCKET` and other `BACKUP_S3_*` | `S3_*` | Store them in S3 as well |

These are for the [`kvistdb` command](branching.md#manage-a-full-server), not the server: `KVIST_URL`, `KVIST_API_KEY`, `KVIST_PROJECT`, and `KVIST_HA_URL` (default `--url` for `kvistdb ha`). `kvistdb branch exec` sets `DATABASE_URL` and `KVIST_BRANCH` for the command it runs, and `kvistdb import` uses `KVIST_BRANCH` if you leave out `--branch`.

The web framework, [northstack](https://github.com/elitan/northstack), has more settings, such as `LOG_FORMAT` and `REQUEST_TIMEOUT_SECS`. Its `app` command is `kvist` here.
