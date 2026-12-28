# SQL

[← Back to the README](../README.md)

Kvist speaks the PostgreSQL protocol and aims for the SQL that most applications use. We compare its answers with PostgreSQL 18. To clients it reports version 17. To create and manage branches, see [Branching](branching.md).

## What works

| Area | Supported |
|---|---|
| Protocol | Simple and extended queries, pipelining, text and binary values, `COPY`, `LISTEN`/`NOTIFY`, query cancellation, SCRAM-SHA-256 and TLS |
| Errors | SQLSTATE codes with the schema, table, column, constraint, detail and hint |
| Types | `SMALLINT`/`INT`/`BIGINT`, `REAL`/`DOUBLE PRECISION`, `NUMERIC`, `BOOL`, `TEXT`/`VARCHAR`/`CHAR`, `BYTEA`, `UUID`, `INET`/`CIDR`, `DATE`, `TIME`/`TIMETZ`, `TIMESTAMP`/`TIMESTAMPTZ`, `INTERVAL`, `JSON`/`JSONB`, arrays, enums, composite types, `TSVECTOR`/`TSQUERY`, `VECTOR(N)`, `GEOMETRY`/`GEOGRAPHY` |
| Tables | Schemas, views, materialized views (`CREATE`/`REFRESH [CONCURRENTLY]`/`ALTER`/`DROP MATERIALIZED VIEW`), sequences, `SERIAL`, identity and stored generated columns, `CREATE TABLE ... AS`, `SELECT ... INTO`, `CREATE TABLE (LIKE ...)`, `ALTER TABLE` (including `NOT VALID`, `VALIDATE`, `RENAME CONSTRAINT`, and row-level security `ENABLE`/`DISABLE`/`FORCE`/`NO FORCE`), `CREATE`/`ALTER`/`DROP POLICY`, `ALTER INDEX ... RENAME TO`, `CHECK`, foreign keys (also between schemas, and with `SET NULL (column)`), `UNIQUE NULLS NOT DISTINCT`, deferrable `UNIQUE` and `PRIMARY KEY` |
| Indexes | `btree`, `gin`, `rum`, `hnsw`, `bm25`, `brin` and in part `gist`. Unique, partial, on expressions and with `INCLUDE` |
| Queries | Joins (including `NATURAL`), `LATERAL`, CTEs (also recursive), subqueries, window functions, `GROUPING SETS`/`ROLLUP`/`CUBE` and `GROUPING()`, ordered-set aggregates (`percentile_cont`, `percentile_disc`, `mode`), `DISTINCT ON`, `ON CONFLICT`, `MERGE`, `RETURNING`, `ILIKE`, `SIMILAR TO`, regular expressions, `EXPLAIN`, `ANALYZE` (`pg_stats`) |
| Code | [Functions](#functions) and procedures in SQL and PL/pgSQL, `DO` blocks, and [triggers](#triggers) |
| Transactions | `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`, savepoints, row locks, `LOCK TABLE`, advisory locks and deadlock detection |

## Drivers and ORMs

CI runs these against a real `kvistdb`, in [`packages/orm-compat`](../packages/orm-compat) and [`sqlx_orm_compat.rs`](../crates/kvist-db/tests/sqlx_orm_compat.rs):

| Client | What is tested |
|---|---|
| Drizzle | `drizzle-kit` push, generated migrations, relational queries, savepoints |
| Kysely | Migrations up and down, joins, CTEs, JSON helpers |
| Prisma | The `@prisma/adapter-pg` driver adapter and its introspection queries, but not the `prisma` CLI |
| `postgres.js` | Prepared statements, cursors, pipelining, `COPY`, error fields |
| `sqlx` | `sqlx::migrate!`, connection pool, typed parameters |
| `tokio-postgres` | Most of our own tests |

`node-postgres` is what Drizzle, Kysely and Prisma connect with in these tests. `psql` works too, including `\d`, `\dt`, `\di`, `\ds`, `\dn`, `\dT`, `\l` and `\copy`, but not `\du`.

## Not supported

PostgreSQL accepts these and Kvist does not. Our tests check that each is still an error. The list is not complete, as many less common functions and options are missing too.

```sql
-- Objects
CREATE TEMP TABLE draft (id INT);
CREATE TABLE admins () INHERITS (users);
CREATE TABLE events (id INT) PARTITION BY RANGE (id);
CREATE DOMAIN email AS TEXT;
CREATE AGGREGATE total (INT) (sfunc = int4pl, stype = INT);
CREATE RULE keep AS ON DELETE TO users DO INSTEAD NOTHING;
CREATE EXTENSION hstore;

-- Roles: every connection to a branch logs in as postgres (use SET ROLE with row-level security)
CREATE ROLE app;

-- Statements. Prepared statements and cursors of drivers work, as they use the protocol
PREPARE one AS SELECT 1;
DECLARE c CURSOR WITH HOLD FOR SELECT 1;
COPY users TO STDOUT WITH (FORMAT binary);
COPY users FROM STDIN WITH (ON_ERROR ignore);
COPY users FROM STDIN WHERE id > 1;
COPY users TO '/tmp/users.csv';
SET DateStyle = 'German';
SET bytea_output = 'escape';

-- Queries
SELECT * FROM users TABLESAMPLE SYSTEM (10);

-- Types, constraints and indexes
CREATE TABLE prices (price MONEY);
CREATE TABLE flags (flag BIT(8));
CREATE TABLE stays (days DATERANGE);
CREATE TABLE pages (page XML);
CREATE TABLE dots (dot POINT);
CREATE TABLE rooms (id INT, EXCLUDE USING btree (id WITH =));
CREATE TABLE sums (a INT, b INT GENERATED ALWAYS AS (a * 2) VIRTUAL);
INSERT INTO users VALUES (1, 'a') ON CONFLICT (lower(name)) DO NOTHING;
CREATE INDEX users_hash ON users USING hash (name);
CREATE INDEX users_spgist ON users USING spgist (name);
CREATE CONSTRAINT TRIGGER t AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION f();

-- Functions
SELECT to_date('2026', 'YYYY');
SELECT age(now());
SELECT to_tsvector('german', 'Haus');
SELECT uuid_generate_v1();
SELECT ST_MakePoint(1, 2, 3);
SELECT ST_Buffer('POINT(1 2)'::geometry, 1);
SELECT regexp_replace('aa', '(a)\1', 'b');
SELECT 'ab' ~ 'a(?=b)';
```

Event triggers, two-phase commit (`PREPARE TRANSACTION`), logical replication slots, and functions and extensions in C are missing as well.

## Differences from PostgreSQL

**Statements and types**

- `GRANT` and `REVOKE` are accepted but do nothing.
- Deferred foreign keys are checked at the end of each statement, not at commit. Deferred `UNIQUE` and `PRIMARY KEY` constraints are checked at commit or `SET CONSTRAINTS ... IMMEDIATE`.
- `JSON` columns are stored like `JSONB`, and `CHAR(n)` like `VARCHAR(n)`: it is not padded, and spaces at the end count.
- `TIMESTAMPTZ '...'` in a prepared statement is read in the time zone of the session each time it runs. PostgreSQL reads it once, in `PREPARE`.
- Indexes on functions of your own that take or return dates or times are only used by sessions in UTC.
- POSIX time zones with their own summer time, such as `CET-1CEST`, are not supported. Use names like `Europe/Stockholm`.
- The name of a table is a type for arguments, results and variables of functions, but not for columns and casts.
- In `FROM generate_series(1, 2) AS s(n)`, `s` is a row with the column `n`, not a number. Use `n`.
- Times always keep microseconds: the precision in `TIME(0)` or `TIMESTAMP(3)` is ignored.
- Views are read-only without an `INSTEAD OF` trigger, also simple ones that PostgreSQL can update.
- `FOR SHARE` locks rows as strictly as `FOR UPDATE`.

**Indexes**

- An index on an expression is only used for `=` with a constant or parameter, and only if it is not partial. `gin` indexes also work for text search and trigrams.
- A `brin` index is stored like a `btree`, so it is not smaller, but finds rows faster. Its storage parameters are ignored.
- `INCLUDE (...)` only changes the catalog, as every index already leads to the whole row. A column that is also in the key is an error.
- `gist` only works with `gist_trgm_ops`, and on `GEOMETRY` and `GEOGRAPHY`, where queries do not use it yet.

**Functions and triggers**

- [Functions you make](#functions) in PL/pgSQL can nest at most 64 calls deep, and less if they need much stack. In indexes and generated columns they have to be marked `IMMUTABLE`, also simple SQL functions that PostgreSQL would look into.
- A function you make can't have the name of a built-in one, also not in another schema. If an `INSERT`, `UPDATE` or `DELETE` calls it, it doesn't see the rows written by that statement so far. Trigger functions do.
- With `ORDER BY` and `LIMIT`, a function called in a subquery of the select list also runs for the rows that `LIMIT` leaves out.
- A function that takes the rows of a table also accepts those of another one, by position. Two functions with the same name for tables with the same columns can't be told apart, which is an error.
- In a regular expression such as `(x|xy)`, the first alternative that matches wins, not the longest.
- `COPY ... FROM` fires `FOR EACH STATEMENT` triggers once for each part of the data, not once for all of it. A foreign key fires those of the other table once for each level of the cascade, not once for each parent row, and not at all if there are no rows.
- A cascade changes the rows of all levels before the first `AFTER` trigger runs. So an `AFTER` trigger does not see grandchildren that PostgreSQL would delete only later.
- If two parts of a `WITH` change the same table in the same way, each has its own transition table. PostgreSQL has one for both.
- The defaults of all rows of an `INSERT`, such as `nextval()`, are computed before the first `BEFORE` trigger runs.
- A function or `||` can make a text or `BYTEA` of at most 100 MB, not 1 GB, and `generate_series` at most 10 million rows, unless a `LIMIT` ends it before.

**Errors**

- Messages don't include the position in the query, so `psql` can't point at the mistake.
- Some notices are not sent.
- Missing tables and columns are reported when a statement is prepared, but some other mistakes only when it runs. An unknown function is one of those.

Found something else? [Open an issue](https://github.com/elitan/kvist/issues) with the query.

## Time travel

Read the current branch as it was earlier:

```sql
SELECT * FROM users AS OF '-5m';
```

This reaches back [7 days by default](self-hosting.md#the-kvistdb-server).

Or pin the connection to an exact commit. It is read-only until you set it back:

```sql
SELECT kvist_current_commit();
SET kvist.as_of_commit = 42;       -- must be in this branch's history
SET kvist.as_of_commit = 'latest';
```

## Row locks and timeouts

`SELECT ... FOR UPDATE` locks rows until the transaction ends, with `NOWAIT` and `SKIP LOCKED` for job queues. It waits as long as needed unless you set `lock_timeout`. `statement_timeout` and Ctrl-C in `psql` stop a running query.

A client that disconnects also stops its statement: a running statement looks for its client every `client_connection_check_interval`. The default is 1 second. In PostgreSQL it is 0, which never looks and lets the statement finish. So if a client sends a write and leaves before the answer, the write is rolled back if it is still running at a look. A client that leaves does not stop a `COMMIT` that has started. `statement_timeout` or a cancel can still stop it until its changes are made, and then nothing is committed.

While `CREATE INDEX`, `DROP INDEX` or an `ALTER TABLE` that reads or writes all rows runs, others can read the table, but writes to it wait. The statement itself first waits for open transactions that have written to the table. `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY` and `ALTER TABLE ... VALIDATE CONSTRAINT` let others write. If someone does, they have to start again, and after two such tries they make writes wait, too. In a transaction, they do that at once.

If you embed Kvist in a program with a current-thread Tokio runtime, a disconnect is only seen after the statement.

## Sequences, enums and generated columns

These work as in PostgreSQL, also in migrations:

```sql
CREATE TYPE order_status AS ENUM ('new', 'paid');
ALTER TYPE order_status ADD VALUE 'packed' BEFORE 'paid';
ALTER TYPE order_status RENAME VALUE 'new' TO 'open';
ALTER TYPE order_status RENAME TO order_state;

CREATE SEQUENCE invoice_no START 1000 INCREMENT 10;
ALTER SEQUENCE invoice_no RESTART WITH 5000;

CREATE TABLE orders (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  invoice BIGINT DEFAULT nextval('invoice_no'),
  state order_state NOT NULL DEFAULT 'open',
  price NUMERIC(10, 2) NOT NULL,
  quantity INT NOT NULL,
  total NUMERIC GENERATED ALWAYS AS (price * quantity) STORED
);
```

A value is not handed out again after a rollback or a crash. A branch continues from where its parent was, so both can hand out the same values.

## Import and export

`COPY` reads and writes the text and CSV formats, so `\copy` in `psql` works:

```sql
COPY orders (price, quantity) FROM STDIN WITH (FORMAT csv, HEADER);
COPY (SELECT id, total FROM orders) TO STDOUT WITH (FORMAT csv, HEADER);
```

One `COPY ... FROM` takes at most 256 MiB. Set `KVIST_MAX_COPY_BYTES` on the server to change that.

## Large results

Rows of `SELECT * FROM orders` are sent while they are read, so the first ones arrive at once and the server keeps only a small part of them in memory. The connection sees the table as it was when the query began.

That works for `COPY ... TO`, and for queries on one table with:

- any `WHERE` and `LIMIT`
- columns, and expressions made of operators, `CASE`, casts and common built-in functions such as `coalesce`, `lower`, `date_trunc` or `->>`
- `ORDER BY` primary key, or an indexed column whose order is close to that of the table, such as `created_at`. With a condition that only this index covers, as in `WHERE user_id = 5 ORDER BY created_at` with one index on both, any order works

Other queries, such as joins, `GROUP BY` or another `ORDER BY`, build the whole result in memory first.

## Live updates

```sql
LISTEN kvist_branch_main;          -- on main: fires on every commit
NOTIFY deploys, 'release-v3.2';
```

Notifications stay on their own branch.

For live queries in React, see the [TypeScript SDK](../packages/README.md).

## Functions

`CREATE FUNCTION` works with `LANGUAGE sql` and `LANGUAGE plpgsql`. Functions are part of a branch, like tables.

```sql
CREATE FUNCTION greeting(u users) RETURNS TEXT LANGUAGE sql STABLE
AS $$ SELECT format('Hello, %s!', u.name) $$;

CREATE FUNCTION greetings(size INT DEFAULT 10) RETURNS TABLE (id INT, message TEXT)
LANGUAGE plpgsql AS $$
BEGIN
  RETURN QUERY SELECT u.id, greeting(u) FROM users u ORDER BY u.name LIMIT size;
END $$;

SELECT * FROM greetings(5);
```

Overloads, default and named arguments, `OUT`, `VARIADIC`, `STRICT` and `SETOF` work. `SECURITY DEFINER` changes nothing, as every connection to a branch can do everything on it. A function that returns `TRIGGER` is for [triggers](#triggers).

A `CHECK` can call any function. Generated columns and indexes need functions that are `IMMUTABLE`:

```sql
CREATE FUNCTION slug(title TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE
AS $$ SELECT lower(regexp_replace(title, '\W+', '-', 'g')) $$;

CREATE TABLE posts (
  id INT PRIMARY KEY,
  title TEXT CHECK (slug(title) <> ''),
  slug TEXT GENERATED ALWAYS AS (slug(title)) STORED
);
CREATE UNIQUE INDEX posts_slug ON posts (slug(title));
INSERT INTO posts (id, title) VALUES (1, 'Hello World');

SELECT * FROM posts WHERE slug(title) = 'hello-world'; -- uses the index
```

`DROP FUNCTION` fails while a table needs the function. With `CASCADE`, it also drops those constraints, generated columns and indexes. As in PostgreSQL, `CREATE OR REPLACE FUNCTION` does not compute stored values and index entries again.

## Triggers

`CREATE TRIGGER` works like in PostgreSQL. Triggers are part of a branch, like their table.

```sql
CREATE FUNCTION touch() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;

CREATE TRIGGER touch BEFORE UPDATE ON orders
FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*)
EXECUTE FUNCTION touch();
```

- `BEFORE` and `AFTER` work for `INSERT`, `UPDATE [OF columns]`, `DELETE` and `TRUNCATE`, `FOR EACH ROW` or `FOR EACH STATEMENT`. `INSTEAD OF` works on views.
- `AFTER` triggers can read all changed rows with `REFERENCING OLD TABLE AS a NEW TABLE AS b`.
- Triggers fire in the order of their names. If one fails, the whole statement is undone.
- Resetting or restoring a branch does not fire triggers.

## Extensions

`CREATE EXTENSION` and `DROP EXTENSION` work for the extensions below, and `pg_extension` lists them. All of it is built in, so it also works without `CREATE EXTENSION`. A `VERSION` is stored as you give it, but changes nothing.

| Extension | What works |
|---|---|
| `vector` | [Vector search](#full-text-and-vector-search) |
| `pg_trgm` | All functions and operators, except `<<->` and its variants. Indexes with `gin_trgm_ops` or `gist_trgm_ops` |
| `pgcrypto` | `digest`, `gen_random_bytes`, `gen_random_uuid`, `gen_salt` (`bf`, `md5`) and `crypt` |
| `rum` | Indexes on `TSVECTOR` columns, for `@@`. They are the same as `gin` indexes |
| `uuid-ossp` | `uuid_generate_v4` |
| `plpgsql` | The language of [functions](#functions) and triggers. Always installed |
| `postgis` | [`GEOMETRY` and `GEOGRAPHY`](#geometry-and-geography) in two dimensions, with the most common functions |

An index with a trigram class speeds up `LIKE`, `ILIKE`, `%`, `<%` and `<<%`:

```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX docs_title ON docs USING gin (title gin_trgm_ops);

SELECT id, title FROM docs WHERE title ILIKE '%branch%';
SELECT id, title FROM docs WHERE title % 'instnt branchng' ORDER BY title <-> 'instnt branchng';
```

## Geometry and geography

Columns can be `GEOMETRY` or `GEOGRAPHY`, with or without a type and an SRID. Clients get EWKB, as from PostGIS:

```sql
CREATE TABLE markets (id INT PRIMARY KEY, boundary GEOMETRY(MultiPolygon, 4326));
CREATE TABLE places (id INT PRIMARY KEY, location GEOGRAPHY(Point, 4326));
CREATE INDEX markets_boundary ON markets USING gist (boundary);
INSERT INTO markets VALUES (1, 'MULTIPOLYGON(((18 59, 19 59, 19 60, 18 60, 18 59)))');
INSERT INTO places VALUES (1, 'POINT(18.0686 59.3293)');

-- Which market is each place in?
SELECT p.id, m.id
FROM places p
JOIN markets m ON ST_Covers(m.boundary, p.location::geometry);

-- Places within 500 meters
SELECT id
FROM places
WHERE ST_DWithin(location, ST_SetSRID(ST_MakePoint(18.07, 59.33), 4326)::geography, 500);
```

| Kind | Functions |
|---|---|
| Predicates | `ST_Covers`, `ST_CoveredBy`, `ST_Contains`, `ST_Within`, `ST_Intersects`, `ST_DWithin` |
| Distance | `ST_Distance`: in the unit of the coordinates for `GEOMETRY`, in meters for `GEOGRAPHY` |
| Input | `ST_MakePoint`, `ST_Point`, `ST_GeomFromText`, `ST_GeomFromEWKT`, `ST_GeomFromWKB`, `ST_GeomFromEWKB`, `ST_GeomFromGeoJSON`, `ST_GeogFromText` |
| Output | `ST_AsText`, `ST_AsEWKT`, `ST_AsBinary`, `ST_AsEWKB`, `ST_AsGeoJSON`, `ST_X`, `ST_Y`, `ST_SRID`, `ST_SetSRID` |

- `gist` indexes on these columns are accepted, but queries do not use them yet: they compare every row.
- `GEOGRAPHY` is always SRID 4326. `ST_Covers` and `ST_CoveredBy` can only look for points in one; cast both sides to `GEOMETRY` for other shapes.
- Z and M coordinates and curves are an error.
- Optional arguments such as `use_spheroid` or the number of digits, the functions `geometry()` and `geography()`, and operators such as `<->` and `&&` are missing.

## Full-text and vector search

These indexes live on the same copy-on-write pages as your tables, so they branch with your data. The `VECTOR` type is built in, with or without `CREATE EXTENSION vector`.

```sql
CREATE INDEX docs_fts ON docs USING bm25(body);
CREATE INDEX docs_vec ON docs USING hnsw(embedding vector_cosine_ops);
CREATE INDEX docs_tsv ON docs USING gin(to_tsvector('english', body));

-- Full-text search
SELECT id, title
FROM docs
ORDER BY bm25_score(body, 'instant branching') DESC
LIMIT 10;

-- Vector search
SELECT id, title
FROM docs
ORDER BY embedding <=> '[0.12, 0.88, 0.10]'
LIMIT 10;
```

An `hnsw` index speeds up one operator. Name it when you create the index:

| Operator | Distance | Operator class |
|---|---|---|
| `<->` | Euclidean | `vector_l2_ops` (default) |
| `<=>` | Cosine | `vector_cosine_ops` |
| `<#>` | Negative inner product | `vector_ip_ops` |

Other operators still work, but compare every row. `ivfflat` indexes are created as `hnsw`, and index settings such as `WITH (m = 16)` have no effect. A `WHERE` clause never costs results: if the index does not yield `LIMIT` matching rows, Kvist compares all rows that match.

PostgreSQL text search works too, with the same results and ranks as in PostgreSQL:

```sql
SELECT id, title, ts_rank(to_tsvector('english', body), query) AS rank
FROM docs, websearch_to_tsquery('english', '"instant branching" or fork -merge') query
WHERE to_tsvector('english', body) @@ query
ORDER BY rank DESC
LIMIT 10;
```

You can also store documents in a `TSVECTOR` column, including a generated one, and index that with `gin`. The configurations are `english` (the default) and `simple`.

To combine both rankings with Reciprocal Rank Fusion, pass their ranks to `rrf_score(rank_a, rank_b)`. With a `LIMIT`, ordering by `bm25_score` uses the index and only scores documents that contain one of the words.
