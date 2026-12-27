-- What is said about a column that does not exist: the name that was probably meant, or why one with
-- that name cannot be used.
CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT, created_at TIMESTAMPTZ);
CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, total INT, name TEXT, åäö TEXT, "Mixed Case" INT);
CREATE SCHEMA app; CREATE TABLE app.teams (id INT, title TEXT);
CREATE VIEW uv AS SELECT id, name AS label FROM users;
CREATE FUNCTION tf() RETURNS TABLE (alpha INT, beta INT) LANGUAGE sql AS 'SELECT 1, 2';

-- Names of tables, and how close a name has to be
SELECT nme FROM users;
SELECT nme FROM users AS u;
SELECT u.nme FROM users AS u;
SELECT users.nme FROM users;
SELECT 1 FROM users WHERE emial = 'x';
SELECT 1 FROM users ORDER BY emial;
SELECT 1 FROM users GROUP BY emial;
SELECT 1 FROM users GROUP BY id HAVING max(emial) = 'x';
SELECT name AS label FROM users ORDER BY labl;
SELECT 1 FROM users u JOIN orders o ON u.id = o.usr_id;
SELECT 1 FROM users u JOIN orders o ON u.idd = o.user_id;
SELECT nme FROM users u JOIN orders o ON true;
SELECT nme FROM users u JOIN orders o USING (id);
SELECT nme FROM users u, orders o, users v;
SELECT totl FROM users u, orders o;
SELECT 1 FROM users u JOIN orders o ON o.totl = 1 JOIN app.teams t ON true;
SELECT 1 FROM users u JOIN orders o ON titl = 1 JOIN app.teams t ON true;
SELECT 1 FROM users u JOIN orders o ON title = 'a' JOIN app.teams t ON true;
SELECT titl FROM app.teams;
SELECT app.teams.titl FROM app.teams;
SELECT public.users.nme FROM users;
SELECT nope FROM users;
SELECT xx FROM users;
SELECT ix FROM users;
SELECT i FROM users;
SELECT idx FROM users;
SELECT idxy FROM users;
SELECT user_nme FROM users;
SELECT creatd_at FROM users;
SELECT createdat FROM users;
SELECT created_on FROM users;
SELECT creation_at FROM users;
SELECT aao FROM orders;
SELECT åäx FROM orders;
SELECT åax FROM orders;
SELECT åxx FROM orders;
SELECT "Mixed Cas" FROM orders;
SELECT "Nme" FROM users;
SELECT NMEE FROM users;

-- Subqueries, `WITH` and views
SELECT x FROM (SELECT id AS xy, name FROM users) s;
SELECT xyy FROM (SELECT id AS xy, name FROM users) s;
SELECT xyy FROM (SELECT id AS xy, name FROM users);
SELECT nmae FROM (SELECT nme FROM users) s;
WITH c AS (SELECT id AS ident FROM users) SELECT idnt FROM c;
WITH c AS (SELECT idnt FROM users) SELECT idnt FROM c;
WITH c(ident) AS (SELECT id FROM users) SELECT idnt FROM c d;
SELECT labl FROM uv;
SELECT (SELECT totl FROM orders o) FROM users u;
SELECT (SELECT emial FROM orders o) FROM users u;
SELECT (SELECT nme FROM orders o) FROM users u;
SELECT 1 FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.usr_id = u.id);
SELECT 1 FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.idd);
SELECT 1 FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.emial);

-- The name of the table counts, too
SELECT u.totl FROM users u, orders o;
SELECT u.total FROM users u, orders o;
SELECT u.total FROM users u, orders uu;
SELECT u.totl FROM users u, orders uu;
SELECT u.total FROM users u, orders uuuu;
SELECT u.total FROM users u, orders uuuuu;

-- Tables that the name cannot refer to
SELECT 1 FROM users u, (SELECT emial) s;
SELECT 1 FROM users u, (SELECT email) s;
SELECT 1 FROM users u, LATERAL (SELECT emial) s;
SELECT 1 FROM (SELECT emial) s, users u;
SELECT 1 FROM users u, (SELECT emial FROM orders) s;

-- Writes
INSERT INTO users (id, nme) VALUES (1, 'a');
INSERT INTO users (id, name) VALUES (1, nme);
INSERT INTO users (id, name) VALUES (1, name);
INSERT INTO users (id, name) VALUES (1, 'a'), (2, nme);
INSERT INTO users (id, name) SELECT id, emial FROM orders;
INSERT INTO users (id, name) SELECT id, email FROM orders;
INSERT INTO users (id, name) SELECT id, usr_id FROM orders;
INSERT INTO users (id, name) SELECT id, nme FROM orders;
INSERT INTO users (id, name) VALUES (1, 'a') RETURNING nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (idd) DO NOTHING;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET nme = 'a';
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = excluded.nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = users.nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = 'b' WHERE nme = 'c';
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = 'b' RETURNING nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO NOTHING RETURNING nme;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) WHERE nme = 'a' DO NOTHING;
INSERT INTO users AS u (id, name) VALUES (1, 'a') RETURNING nme;
UPDATE users SET nme = 'a';
UPDATE users SET name = emial;
UPDATE users u SET name = emial;
UPDATE users u SET name = 'x' WHERE emial = 'a';
UPDATE users u SET name = 'x' RETURNING emial;
UPDATE users u SET name = o.totl FROM orders o;
UPDATE users u SET name = nme FROM orders o;
UPDATE users u SET name = 'x' FROM orders o JOIN app.teams t ON emial = 'a';
UPDATE users u SET name = 'x' FROM orders o JOIN app.teams t ON email = 'a';
UPDATE users u SET name = 'x' FROM (SELECT emial) s;
UPDATE users u SET name = 'x' FROM (SELECT email) s;
UPDATE users u SET name = (SELECT totl FROM orders);
DELETE FROM users WHERE emial = 'a';
DELETE FROM users u WHERE u.emial = 'a';
DELETE FROM users u USING orders o WHERE o.usr_id = u.id;
DELETE FROM users u USING orders o WHERE nme = '';
DELETE FROM users RETURNING emial;

-- Functions in `FROM`
SELECT alpa FROM tf();
SELECT bta FROM tf() AS f;
SELECT x.alpa FROM tf() AS x;
SELECT generate_serie FROM generate_series(1, 2);
SELECT nn FROM generate_series(1, 2) AS num;
SELECT nu FROM generate_series(1, 2) AS num;
SELECT nu FROM generate_series(1, 2) AS g(num);
SELECT unnst FROM unnest(ARRAY[1]);
SELECT ordinalty FROM unnest(ARRAY[1]) WITH ORDINALITY;
SELECT keyy FROM jsonb_each('{}');
SELECT valu FROM jsonb_each('{}') AS e;
SELECT * FROM lower('a') WHERE lowr = 'a';
SELECT unnst FROM round(1.2);
SELECT * FROM round(1.2);
SELECT column3 FROM (VALUES (1, 2)) v;
SELECT colum1 FROM (VALUES (1, 2));
SELECT colum1 FROM (VALUES (1)) v;
SELECT aa FROM (VALUES (1)) v(aab);

-- Set operations and `VALUES`
SELECT 1 FROM users u UNION SELECT nme FROM users;
SELECT id FROM users UNION SELECT id FROM orders ORDER BY idd;
SELECT name FROM users UNION SELECT name FROM orders ORDER BY nme;
VALUES (1), (2) ORDER BY colum1;

-- System columns and catalogs
SELECT ctd FROM users;
SELECT ctidd FROM users;
SELECT 1 FROM users u, (SELECT ctid) s;
INSERT INTO users (id, name) VALUES (1, ctid);
SELECT cti FROM (SELECT ctid FROM users) s;
WITH c AS (SELECT ctid FROM users) SELECT cti FROM c;
SELECT rlname FROM pg_class;
SELECT table_nme FROM information_schema.tables;
SELECT typnamee FROM pg_type t;
SELECT tablename FROM information_schema.tables;

-- Other places in a query
SELECT nme FROM users LIMIT emial;
SELECT 1 FROM users LIMIT emial;
SELECT sum(id) OVER (PARTITION BY emial) FROM users;
SELECT emial, nme FROM users;
SELECT nme FROM users u, LATERAL (SELECT emial) s;
SELECT nme FROM users ORDER BY emial;
SELECT count(*) FILTER (WHERE emial = '') FROM users;
SELECT 1 FROM users u JOIN (SELECT id, usr_id FROM orders) o ON true;
SELECT o.idd FROM users u JOIN (SELECT id, user_id FROM orders) o ON o.id = u.id;

-- Only columns of expressions have hints
SELECT 1 FROM users u JOIN orders o USING (naem);
SELECT usr.name FROM users;
SELECT nam.id FROM users;

-- Expressions of tables
ALTER TABLE users ADD CHECK (nme <> '');
CREATE INDEX ON users (nme);
CREATE INDEX ON users (lower(nme));
CREATE INDEX ON users (id) WHERE nme = '';
ALTER TABLE users DROP COLUMN nme;
ALTER TABLE users ADD COLUMN g INT GENERATED ALWAYS AS (idd + 1) STORED;
CREATE TABLE zz (abcd INT CHECK (abc > 1));
CREATE TABLE zz (abcd INT, e INT GENERATED ALWAYS AS (abc) STORED);
CREATE TABLE zz (abcd INT DEFAULT abc);
CREATE VIEW zz AS SELECT nme FROM users;
EXPLAIN SELECT nme FROM users;

-- Other statements
COPY (SELECT nme FROM users) TO STDOUT;
COPY users (nme) FROM STDIN;

-- More of `WITH`
WITH n AS (SELECT 1 AS aaa), m AS (SELECT aab FROM n) SELECT 1;
WITH m AS (UPDATE users SET name = 'a' RETURNING nme) SELECT 1;
WITH m AS (DELETE FROM users WHERE nme = 'a') SELECT 1;
WITH m AS (INSERT INTO users(id) VALUES (1) RETURNING idd) SELECT 1;
WITH m AS (SELECT 1 AS totl) INSERT INTO users(id) SELECT tot FROM m;
WITH RECURSIVE r AS (SELECT 1 AS num UNION ALL SELECT nu + 1 FROM r) SELECT num FROM r;
SELECT nme FROM users, users u;
SELECT nme FROM users u CROSS JOIN LATERAL (SELECT u.name AS nam) s;
SELECT emial FROM (SELECT email, name FROM users) s, (SELECT email AS emal FROM users) t;

-- More of set operations
SELECT id FROM users UNION SELECT idd FROM app.teams;
SELECT 1 AS foo UNION SELECT foo;
SELECT 1 AS foo UNION SELECT fooo;
SELECT 1 AS foo UNION SELECT 2 UNION SELECT fooo;
SELECT 1 AS foo UNION (SELECT 2 AS fob UNION SELECT fooo);
SELECT 1 AS foo UNION SELECT 2 AS fooo UNION SELECT 3 ORDER BY fooz;
SELECT 1 AS foo UNION SELECT 2 AS bar ORDER BY bar;
(SELECT 1 AS foo ORDER BY fooo) UNION SELECT 2;

-- `LATERAL` and joins
SELECT 1 FROM users u, orders o, (SELECT name) s;
SELECT 1 FROM users u, orders o, (SELECT email) s;
SELECT 1 FROM users u JOIN (SELECT email) s ON true;
SELECT 1 FROM users u LEFT JOIN (SELECT email) s ON true;
SELECT 1 FROM users u RIGHT JOIN (SELECT email) s ON true;
SELECT 1 FROM users u FULL JOIN (SELECT email) s ON true;
SELECT 1 FROM users u, (orders o JOIN (SELECT email) s ON true);
SELECT 1 FROM users u, (SELECT 1 WHERE EXISTS (SELECT email)) s;
SELECT 1 FROM users u, (SELECT 1 FROM orders o, (SELECT email) x) s;
SELECT 1 FROM users u, (SELECT 1 FROM orders o, LATERAL (SELECT email) x) s;
SELECT 1 FROM users u, orders o JOIN app.teams t ON emial = 'a';
SELECT 1 FROM users u, (orders o JOIN app.teams t ON emial = 'a');
SELECT 1 FROM orders o JOIN app.teams t ON emial = 'a', users u;
SELECT 1 FROM orders o JOIN app.teams t ON email = 'a', users u;
SELECT 1 FROM orders o JOIN app.teams t ON email = 'a' JOIN users u ON true;
SELECT 1 FROM (orders o JOIN app.teams t ON emial = 'a') JOIN users u ON true;
SELECT 1 FROM (orders o JOIN app.teams t ON emial = 'a'), users u;
SELECT 1 FROM users u, generate_series(1, idd);
SELECT 1 FROM users u, generate_series(1, id) g, unnest(ARRAY[idd]);
SELECT 1 FROM generate_series(1, idd), users u;
SELECT 1 FROM users u, unnest(ARRAY[emial]);
SELECT 1 FROM users u, (SELECT 1 FROM generate_series(1, id)) s;
SELECT 1 FROM users u, (SELECT 1 FROM generate_series(1, (SELECT id))) s;
SELECT 1 FROM users u, (orders o RIGHT JOIN (SELECT email) s ON true);
SELECT 1 FROM users u, orders o RIGHT JOIN (SELECT total) s ON true;

-- Other tables that an `INSERT` has
INSERT INTO users (id, name) SELECT id, name FROM orders RETURNING nme;
INSERT INTO users (id, name) SELECT id, name FROM orders RETURNING totl;
INSERT INTO users (id, name) VALUES (1, 'a'), (2, 'b') RETURNING colum1;
INSERT INTO users (id, name) VALUES (1, 'a') RETURNING colum1;
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (idd) DO UPDATE SET name = 'b';
INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) WHERE nme = 'a' DO UPDATE SET name = 'b';
INSERT INTO users (id, name) SELECT id, name FROM orders ON CONFLICT (id) DO UPDATE SET name = nme;
INSERT INTO users (id, name) SELECT id, name AS nmae FROM orders ON CONFLICT (id) DO UPDATE SET name = nmae;
INSERT INTO users (id, name) VALUES (1, (SELECT emial FROM orders));
INSERT INTO users (id, name) VALUES (idd, 'a');
INSERT INTO users (id, name) VALUES (id, 'a');
INSERT INTO users VALUES (1, 'a', emial);
INSERT INTO users (id) SELECT x FROM (VALUES (1)) v(xy);
INSERT INTO users (id) (VALUES (1), (idd));
INSERT INTO users (id) SELECT 1 UNION SELECT idd;
UPDATE users SET (name, email) = (SELECT nme, 1 FROM orders);
UPDATE users SET (name, email) = (nme, 'x');
UPDATE users SET name = 'a' FROM users u WHERE nme = 'b';

-- More places in a query
SELECT (SELECT emial) FROM users;
SELECT (SELECT 1 FROM users WHERE totl = 1) FROM orders;
SELECT 1 FROM users u WHERE id IN (SELECT usr_id FROM orders);
SELECT 1 FROM users u WHERE id IN (SELECT o.usr_id FROM orders o WHERE o.id = u.id);
SELECT 1 FROM users u WHERE id = ANY (SELECT usrid FROM orders);
SELECT email FROM (SELECT id, nme FROM users) s WHERE emial = 1;
SELECT nme.x FROM users nme;
SELECT u FROM users uu;
SELECT uuu FROM users uu;
SELECT row_to_json(usr) FROM users;
SELECT lower(emial) FROM users;
SELECT CASE WHEN emial = '' THEN 1 END FROM users;
SELECT DISTINCT ON (emial) id FROM users;
SELECT emial::text, 1 FROM users;
SELECT (emial) FROM users;
SELECT (u.emial).x FROM users u;
SELECT (nme).x FROM users u;
SELECT * FROM users WHERE id = $1 AND nme = $2;
SELECT nme FROM users FOR UPDATE;
SELECT rank() OVER w FROM users WINDOW w AS (ORDER BY nme);
SELECT emial;
SELECT idd FROM users WHERE false;

-- Too many or no matches
SELECT "NAM" FROM users;
SELECT nnn FROM (SELECT 1 AS nna, 2 AS nnb, 3 AS nnc) s;
SELECT nnn FROM (SELECT 1 AS nna, 2 AS nnb, 3 AS nnc, 4 AS nn) s;
SELECT nnnnn FROM (SELECT 1 AS nnnab, 2 AS nnncd, 3 AS nnnna) s;
SELECT nnnnn FROM (SELECT 1 AS nnnab, 2 AS nnncd, 3 AS nnnef, 4 AS nnnna) s;
SELECT nnnnn FROM (SELECT 1 AS nnnab, 2 AS nnncd, 3 AS nnnef, 4 AS nnngh) s;
SELECT "a.b" FROM (SELECT 1 AS "a.""c") s;

-- Triggers and changes of tables
CREATE TABLE tt (id INT, name TEXT);
CREATE FUNCTION trf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE TRIGGER tr BEFORE INSERT ON tt FOR EACH ROW WHEN (new.nme = '') EXECUTE FUNCTION trf();
CREATE TRIGGER tr BEFORE INSERT ON tt FOR EACH ROW WHEN (nme = '') EXECUTE FUNCTION trf();
CREATE TRIGGER tr BEFORE UPDATE OF nme ON tt FOR EACH ROW EXECUTE FUNCTION trf();
ALTER TABLE tt ADD COLUMN namee TEXT CHECK (nam <> '');
ALTER TABLE tt ADD COLUMN gg TEXT GENERATED ALWAYS AS (g) STORED;
ALTER TABLE tt ADD COLUMN ggg TEXT GENERATED ALWAYS AS (gggg) STORED;
CREATE TABLE t2 (id INT, PRIMARY KEY (idd));
CREATE TABLE t2 (id INT, CHECK (t2.idd > 1));
ALTER TABLE tt ADD UNIQUE (nme);

-- More of catalogs
SELECT nspnme FROM pg_catalog.pg_namespace n;
SELECT nspnme FROM pg_catalog.pg_namespace n JOIN pg_class c ON c.relnamespac = n.oid;
SELECT c.relnam FROM pg_catalog.pg_class c;
SELECT colum_name FROM information_schema.columns c WHERE table_name = 'users';
SELECT column_nam FROM information_schema.columns c WHERE table_name = 'users';

-- Lookups by key, and aggregates
SELECT 1 FROM users WHERE nme = 'a' AND id = 1;
SELECT 1 FROM users WHERE id = 1 AND users.nme = 'a';
UPDATE users SET name = nme WHERE id = 1;
DELETE FROM users WHERE id = 1 AND nme = 'a';
SELECT count(idd) FROM users;
SELECT max(u.idd) FROM users u;
SELECT count(*) FROM users u WHERE u.idd = 1;
BEGIN;
SELECT 1 FROM users WHERE id = 1 AND nme = 'b';
ROLLBACK;

-- Functions run their own statements
CREATE FUNCTION bad_plpgsql() RETURNS INT LANGUAGE plpgsql AS 'BEGIN PERFORM nme FROM users; RETURN 1; END';
SELECT bad_plpgsql();
CREATE FUNCTION bad_catalog() RETURNS INT LANGUAGE plpgsql AS 'BEGIN PERFORM rlname FROM pg_class; RETURN 1; END';
SELECT bad_catalog();
CREATE FUNCTION bad_write() RETURNS INT LANGUAGE plpgsql AS 'BEGIN UPDATE users SET name = emial; RETURN 1; END';
SELECT bad_write();
INSERT INTO users (id, name) VALUES (1, 'a');
CREATE FUNCTION bad_value() RETURNS INT LANGUAGE plpgsql AS 'DECLARE x TEXT; BEGIN x := (SELECT nme FROM users); RETURN 1; END';
SELECT bad_value();
CREATE FUNCTION bad_condition() RETURNS INT LANGUAGE plpgsql AS 'BEGIN IF EXISTS (SELECT 1 FROM users WHERE emial = ''a'') THEN RETURN 1; END IF; RETURN 2; END';
SELECT bad_condition();
CREATE FUNCTION bad_result() RETURNS TEXT LANGUAGE plpgsql AS 'BEGIN RETURN (SELECT rlname FROM pg_class LIMIT 1); END';
SELECT bad_result();
CREATE FUNCTION hint_of() RETURNS TEXT LANGUAGE plpgsql AS 'DECLARE h TEXT; BEGIN PERFORM nme FROM users; EXCEPTION WHEN undefined_column THEN GET STACKED DIAGNOSTICS h = PG_EXCEPTION_HINT; RETURN h; END';
SELECT hint_of();
COPY (SELECT rlname FROM pg_class) TO STDOUT;
INSERT INTO tt VALUES (1, 'a');
ALTER TABLE tt ALTER COLUMN id TYPE BIGINT USING idd::bigint;
