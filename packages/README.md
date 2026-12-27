# TypeScript SDK (`@kvist/live` and `@kvist/react`)

[← Back to the README](../README.md)

Live queries for Kvist: a query runs again when a commit changes the data that it read, and all queries on a page show the same commit. It works with Kysely, Drizzle, `pg` and tRPC. The packages are not on npm yet, so use them from this repository.

It is built on SQL that any client can use:

- `SET [LOCAL] kvist.as_of_commit = <commit id or 'latest'>` reads one commit from the branch's own history, up to [the history that the server keeps](../docs/self-hosting.md#the-kvistdb-server).
- `SET [LOCAL] kvist.track_reads = on` records what the queries of a transaction read.
- `SELECT kvist_register_read_set($1)` registers that under a name, and `kvist_unregister_read_set($1)` removes it.
- `LISTEN kvist_reactive` tells which names a commit on this branch changed.

## Quick start (Kysely and React)

```ts
import { Kysely, PostgresDialect } from "kysely";
import { Pool } from "pg";
import { createKvistLive, kyselyAdapter, surviveLostConnections } from "@kvist/live";

const connectionString = process.env.DATABASE_URL!;
const pool = surviveLostConnections(new Pool({ connectionString }));
const db = new Kysely<Database>({ dialect: new PostgresDialect({ pool }) });

export const kvistLive = createKvistLive({
  runner: kyselyAdapter(db, { maxConnections: pool.options.max }),
  connectionString,
  warnOnFullTableScan: process.env.NODE_ENV !== "production",
});

// Runs again when a commit changes anything that the whole function read.
export const dashboardQuery = kvistLive.defineQuery(
  "orders.dashboard",
  async ({ trx, input, auth }: { trx: any; input: { orgId: string }; auth: { userId: string } }) => {
    const member = await trx
      .selectFrom("org_members")
      .select(["role"])
      .where("org_id", "=", input.orgId)
      .where("user_id", "=", auth.userId)
      .executeTakeFirst();
    if (!member) throw Object.assign(new Error("Forbidden"), { code: "FORBIDDEN" });

    const orders = await trx
      .selectFrom("orders")
      .selectAll()
      .where("org_id", "=", input.orgId)
      .execute();

    return { role: member.role, orders };
  },
  { authKey: (auth) => auth.userId },
);

await kvistLive.start();
```

Connect a `KvistLiveSession` to each WebSocket on the server, and wrap the page in `KvistLiveProvider` with its URL. [`demo-simple`](demo-simple/server.ts) is a complete example. In React:

```tsx
import { useLiveQuery, KvistDevTools } from "@kvist/react";

export function Dashboard({ orgId }: { orgId: string }) {
  const dash = useLiveQuery("orders.dashboard", { orgId });
  const unread = useLiveQuery("notifications.unreadCount", { orgId });
  // Both always show the same commit.
  return (
    <>
      <pre>{JSON.stringify({ dash: dash.data, unread: unread.data })}</pre>
      {process.env.NODE_ENV === "development" && <KvistDevTools />}
    </>
  );
}
```

## Branches

A connection never leaves its branch, so the engine opens a separate connection pool for each one. Branches are listed and created outside SQL, over the same socket as the `kvistdb branch` commands:

```ts
import { createKvistLive, kvistdbBranches, kyselyAdapter, surviveLostConnections } from "@kvist/live";

const branches = kvistdbBranches({ dataDir: "./kvistdb-data" }); // default: same as `kvistdb`

export const kvistLive = createKvistLive({
  runner: kyselyAdapter(db),
  connectionString, // `kvistdb branch url main`
  branches,
  connect: (url) => {
    // Node would otherwise exit when a branch is deleted while its pool is open.
    const pool = surviveLostConnections(new Pool({ connectionString: url }));
    const branchDb = new Kysely<Database>({ dialect: new PostgresDialect({ pool }) });
    return kyselyAdapter(branchDb, { maxConnections: pool.options.max });
  },
});

const { branch } = await kvistLive.forkBranchAtCommit("agent_1", await kvistLive.currentCommit());
await kvistLive.mutate((trx) => trx.deleteFrom("orders").execute(), { branch }); // main is untouched
await kvistLive.deleteBranch(branch);
```

- The branch switcher, "fork" button and commit list in `KvistDevTools` need `branches` and `connect`, and `allowDevTools: true` in the `KvistLiveSession`. Set that only for people who may see every branch. Without `branches` and `connect`, the engine uses only the branch in `connectionString`.
- Wrap `pg.Pool` instances passed to Kysely or Drizzle with `surviveLostConnections(pool)` so Node does not exit on an unhandled `error` event when a branch is deleted (`pgPoolAdapter` does this automatically).
- `kvistdbBranches()` can open every branch. Keep it in your backend and give each agent only its own connection string (`branches.url("agent_1")`).
- `branches.commits(name, limit)` returns at most 500 commits, newest first. For the next page, pass `{ beforeCommit }` with the last `commitId` you got. `{ since: "-1h", before: "-30m" }` picks a time range. `kvistLive.listCommits` takes the same options.
- It needs `kvistdb` on the same machine. For another setup, pass your own object with the `KvistBranches` methods.

## Page loads and the connection pool

The live queries on a page load in parallel if the engine knows the size of your connection pool. One page can then use up to just under half of the pool (4 of 10, at most 8). Extra queries of a page only start when no other page waits for its first one, and updates after a commit do not wait for them.

- `pgPoolAdapter` and `drizzleAdapter` find the size themselves.
- Kysely hides its pool, so pass the size: `kyselyAdapter(db, { maxConnections: pool.options.max })`. Without it, a page loads one query after the other.
- In `connect`, do the same for the pools of other branches. Each branch has its own limit.
- `maxParallelLoads` in `createKvistLive` sets another limit, up to the pool size minus two. `1` turns parallel loads off.
- With parallel loads the pool fills up sooner, so with a pool of 10 any one of these can block it earlier than with `1`: handlers and other code on the same pool that both take a second connection (six loading pages and one such transaction), handlers that hold three connections (two pages), or queries that never end (six pages). Handlers that use only `trx` and finish cannot cause this.

**Use only `trx` in a live query handler.** A query through `db` or the pool needs a second connection while the first one is held, so enough of them at once wait for each other forever. It also reads outside the snapshot, and changes to that data do not update the live query.

## Adapters

- **Kysely:** `kyselyAdapter(db)`
- **Drizzle:** `drizzleAdapter(db, (sqlText, params) => ...)`. In `connect`, also pass `() => pool.end()` as the third argument.
- **Raw `pg.Pool`:** `pgPoolAdapter(pool)`
- **tRPC v11:** `toTrpcSubscription(kvistLive, queryDef, { input, auth, signal })`

Run the tests with `just test-sdk`, after `just setup`.
