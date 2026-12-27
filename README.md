<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img src="docs/assets/logo-light.svg" alt="Kvist" width="220">
  </picture>
</p>

<h1 align="center">Give every AI agent its own database.</h1>

<p align="center">
  Kvist is a Postgres-compatible database that branches instantly.<br>
  Each agent gets its own copy of your data. If it breaks something, throw the branch away.
</p>

<p align="center">
  <a href="https://github.com/elitan/kvist/actions/workflows/test.yml"><img src="https://github.com/elitan/kvist/actions/workflows/test.yml/badge.svg?branch=main" alt="CI status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#use-it-with-your-agents">Use it with agents</a> ·
  <a href="#why-trust-a-new-database">Why trust it?</a> ·
  <a href="#when-not-to-use-kvist">When not to use it</a> ·
  <a href="#docs">Docs</a>
</p>

https://github.com/user-attachments/assets/a9b88ee4-426f-4358-81d9-6d080127ee7c

Agents do better work with real data, but one bad command can ruin it. If they all share one test database, they also break each other's work.

With Kvist, every agent gets its own branch:

- **Instant.** Creating 1,000 branches of a 100,000-row database took 59 ms on an M5 Mac.
- **Tiny.** Those 1,000 branches added about 1 MB of disk. A branch only stores what the agent changes.
- **Light.** A branch isn't another server. With 1,000 connections open, each writing to its own branch, one Kvist server used 68 MB of memory.
- **Separate.** Each branch has its own connection string and password. An agent can't switch to another branch from SQL.
- **Disposable.** Delete the branch when the task is done. There is nothing to restore.

It works the same way for test runs, CI, preview environments and local development.

## Install

You need [Rust](https://rustup.rs) and a C compiler. The build takes a few minutes:

```sh
cargo install --locked --git https://github.com/elitan/kvist kvist-db
kvistdb --listen 127.0.0.1:5433
```

Then connect from another terminal:

```sh
psql "$(kvistdb branch url main)"
```

### Or let your coding agent install it

Paste this into Claude Code, Codex, Cursor or any other coding agent:

```text
Install Kvist on this machine. It is a Postgres-compatible database that
gives every AI agent its own branch: https://github.com/elitan/kvist

1. Install the kvistdb command. It needs Rust (https://rustup.rs) and a C
   compiler, so ask me before you install those if they are missing:
   cargo install --locked --git https://github.com/elitan/kvist kvist-db
   Ensure ~/.cargo/bin is on PATH.
2. Start this in the background: kvistdb --listen 127.0.0.1:5433
   If the port is taken, use the next free one. Keep it on 127.0.0.1.
3. Test it. Run "kvistdb branch create kvist_test", which prints a
   connection string. Use it with psql to create a small table. Show me
   that the table does not exist on main, using the connection string from
   "kvistdb branch url main". Then run "kvistdb branch delete kvist_test".
4. Tell me how to stop and restart it, and how to get the connection string
   for main.
5. Ask if I want you to add the Kvist instructions for agents, found in
   README.md in the repo, to a project of mine.

Do not change any of my existing projects or databases without asking.
```

<details>
<summary>Installer, Docker and Homebrew (from the first release)</summary>

> [!NOTE]
> The first Kvist release is not published yet, so nothing in this section works today.

The installer downloads a prebuilt `kvistdb` for Linux (x86\_64 and arm64) or macOS (Apple Silicon), and checks its SHA-256:

```sh
curl -fsSL https://raw.githubusercontent.com/elitan/kvist/main/scripts/install.sh | sh
```

With Docker:

```sh
docker run -d --name kvistdb \
  -p 127.0.0.1:5433:5432 \
  -v kvistdb-data:/data \
  ghcr.io/elitan/kvistdb:latest
```

The server in the container does not know about port 5433, so change the port in the connection string that this prints:

```sh
docker exec kvistdb kvistdb branch url main --data-dir /data
```

To also install the full `kvist` server (dashboard, REST API and branch proxy), pass `--with-server` to the installer, use `ghcr.io/elitan/kvist:latest`, or use the [Homebrew formula](docs/self-hosting.md#homebrew).

</details>

## Use it with your agents

### Give each agent a branch

```sh
kvistdb branch create agent_1
```

This prints a normal Postgres connection string. Give it to the agent as `DATABASE_URL`, and it can run migrations, change data and drop tables without touching anything else.

When it's done, or when it goes wrong:

```sh
kvistdb branch reset agent_1     # a fresh copy of main
kvistdb branch delete agent_1    # or throw it away
```

Add `--ttl 2h` when you create a branch and it deletes itself.

### Run a command on its own branch

This creates a branch, runs the tests with `DATABASE_URL` set to it, and deletes it again, also when the tests fail:

```sh
kvistdb branch exec test_1 --ephemeral --ttl 1h -- npm test
```

### One branch per git worktree

This creates a branch for the git branch you are on, or finds it again, and puts its connection string in `.env`:

```sh
kvistdb branch sync --env-file .env
```

[More about `branch sync`](docs/branching.md#a-branch-for-every-git-branch).

### Bring your data

Import a dump from PostgreSQL or Neon:

```sh
pg_dump "$OLD_DATABASE_URL" | kvistdb import - --branch main
```

[What the import skips and what it refuses](docs/branching.md#import-a-dump-from-postgresql-or-neon).

### Or let agents create their own

Load your development data into `main`, then add this to your project's `AGENTS.md` or `CLAUDE.md`:

```md
## Database

Never connect to the `main` database branch. For each task:

1. Create a branch with a short, unique name, such as my_task:
   kvistdb branch create my_task
2. Use the connection string it prints as DATABASE_URL during the task.
3. When the task is done, delete the branch:
   kvistdb branch delete my_task
```

### Give agents tools instead

`kvistdb mcp` is an [MCP](https://modelcontextprotocol.io) server with tools to look at a schema, try out SQL, and create, query, compare, reset and delete branches. Agents can read and copy `main` with it, but not change it. For Claude Code:

```sh
claude mcp add kvist -- kvistdb mcp
```

### Create branches from your own platform

The [full Kvist server](docs/self-hosting.md) adds a REST API and a web dashboard. Give a branch a time limit and it deletes itself:

```sh
curl -X POST http://localhost:3000/api/v1/branches \
  -H "Authorization: Bearer $KVIST_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"name": "agent-42", "ttlHours": 24}'
```

The response includes the connection string and per-branch password to give your agent, so each agent can only access its own branch. An agent that creates its own branches can get an [API key](docs/self-hosting.md#api-keys) that only works for those.

The `kvistdb branch`, `kvistdb import` and `kvistdb mcp` commands work with the full server too: set `KVIST_URL` and `KVIST_API_KEY`.

### Works with your tools

Use `psql`, Prisma, Drizzle, Kysely, `node-postgres`, `postgres.js`, `sqlx` or `tokio-postgres`. [What we test with each of them](docs/sql.md#drivers-and-orms). [Vector and full-text search](docs/sql.md#full-text-and-vector-search) are built in, and the indexes branch with your data.

## Why we built it

We have used [Neon](https://neon.com) for around two years and love the branching. But CPU, network traffic and lots of branches add up, and we want to host our data closer to our users in Sweden.

Our first versions ran a real PostgreSQL server for every branch. Copying the data was quick, but each branch was one more server to start and keep running. So we wrote an engine where one server holds all the branches.

## How is it that fast?

A new branch doesn't copy anything. It points to the same data as its parent, and only the parts an agent changes are written again.

## Why trust a new database?

You should be skeptical. We wrote the storage engine and SQL layer from scratch in Rust, so we try hard to break them. Every change is tested against damaged files, failing disks, cut connections and answers recorded from PostgreSQL 18. We also did larger runs, on an earlier version:

- **1,000,000 operations with 49,815 simulated crashes:** no corruption.
- **[Hermitage](https://github.com/ept/hermitage) isolation tests:** 8 of 8 pass at `SERIALIZABLE`.
- **[sqllogictest](https://www.sqlite.org/sqllogictest/) subset:** 12,719 of 12,725 checks pass.
- **Five TPC-H queries:** same results as PostgreSQL 18.

<details>
<summary>Run them yourself</summary>

```sh
# Storage tests, with a smaller crash simulation and fuzzing
cargo test --release -p kvist-store

# The full crash simulation. Allow more than 20 minutes and 5 GB of memory
cargo test --release -p kvist-store dst_one_million_ops -- --ignored --nocapture

# Isolation tests, and a comparison with your own PostgreSQL if initdb and pg_ctl are on your PATH
cargo test -p kvist-db

# Speed next to your own PostgreSQL, which also needs pgbench
cargo run --release -p kvist-db --example bench_vs_postgres
cargo run --release -p kvist-db --example official_pgbench_and_tpch

# sqllogictest. Put its test files in .refs/sqllogictest/test first
cargo run --release -p kvist-db --example official_sqllogictest
```

</details>

## When not to use Kvist

- **You run agents you don't trust on your own user account.** A connection string only opens its own branch, but an agent that can run `kvistdb` commands can get the one for `main`. Use a container or another user. See [how to keep an agent on its branch](docs/branching.md#keeping-an-agent-on-its-branch).
- **You need a proven production database.** Kvist is young. Keep the original of any data you can't lose somewhere else.
- **You need the most transactions per second.** In our `pgbench` runs, PostgreSQL was about 1.5× faster at reads and 2.5× faster at writes, with 8 clients on an M5 Mac.
- **You rely on many Postgres extensions.** Kvist speaks the Postgres protocol but is not Postgres. It has `vector`, `pg_trgm` and `rum` built in, and parts of `postgis`, `pgcrypto` and `uuid-ossp`, but no others. See [what works and what doesn't](docs/sql.md).

### Alternatives

| | Choose it when |
|---|---|
| **[PostgreSQL](https://www.postgresql.org)** | You want the proven default and don't need branches |
| **[Neon](https://neon.com)** | You want real Postgres with branches, hosted for you |
| **[Doltgres](https://github.com/dolthub/doltgresql)** | You want full version control for your data |
| **Kvist** | You want instant, disposable databases for agents on your own machine or server |

## Docs

- [Branching](docs/branching.md): commands, passwords, imports and keeping agents on their branch
- [SQL](docs/sql.md): what works, known gaps, time travel, search and other extras
- [Self-hosting](docs/self-hosting.md): dashboard, REST API, backups, security and configuration
- [TypeScript SDK](packages/README.md): live queries for Node and React

To work on Kvist itself, run `just setup` once, `just check` after each change and `just verify` at the end. `just` lists the other commands, and [AGENTS.md](AGENTS.md) has the rules for the code.

*Kvist* is Swedish for *twig*.

## License

[MIT](LICENSE)
