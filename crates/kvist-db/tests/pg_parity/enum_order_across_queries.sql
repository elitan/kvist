-- The columns of subqueries, functions and rows of a composite type keep their order.
CREATE TYPE mood AS ENUM ('z','m','a')
CREATE TYPE r2 AS (n int, k mood, e int)
CREATE TABLE t (id int, k mood, c r2, g int)
INSERT INTO t VALUES (1,'a',ROW(1,'a',3),1),(2,'z',ROW(1,'z',3),1),(3,'m',ROW(1,'m',3),2)
SELECT id FROM t ORDER BY (k, id)
SELECT id FROM t ORDER BY ROW(k,1) DESC
SELECT * FROM (SELECT (c).*, id FROM t) x ORDER BY k
SELECT * FROM (SELECT (c).*, id FROM t) x WHERE k > 'z' ORDER BY k
SELECT * FROM (SELECT (c).*, 'q' AS q, k AS k2, id FROM t) x ORDER BY k2
WITH w AS (SELECT (c).*, k AS k2 FROM t) SELECT max(k), min(k2), max(k2) FROM w
CREATE VIEW v AS SELECT id, (c).*, k AS k2, g FROM t
SELECT * FROM v ORDER BY k2
SELECT max(k2), max(g), max(k) FROM v
SELECT * FROM generate_series(1,2) s, t ORDER BY k, s
SELECT * FROM (SELECT * FROM generate_series(1,2) s, (SELECT 1 AS one) o, t) x WHERE k > 'z' ORDER BY k, s
SELECT * FROM (SELECT * FROM (SELECT 1 AS one) o, t) x ORDER BY k
SELECT t.id, x.kk FROM t, LATERAL (SELECT t.k AS kk) x WHERE x.kk > 'z' ORDER BY x.kk
SELECT t.id, x.kk FROM t LEFT JOIN LATERAL (SELECT t.k AS kk, t.id) x ON x.kk > 'z' ORDER BY x.kk DESC, 1
SELECT id FROM t WHERE (SELECT k) > 'z' ORDER BY id
SELECT (SELECT k FROM t WHERE id = 1) > 'm'
SELECT (SELECT max(k) FROM t) > 'm', (SELECT max(k) FROM t)
SELECT id, (SELECT max(u.k) FROM t u WHERE u.k < t.k) FROM t ORDER BY 1
CREATE FUNCTION f() RETURNS TABLE (n int, a mood) LANGUAGE sql AS 'SELECT id, k FROM t'
CREATE FUNCTION g() RETURNS SETOF mood LANGUAGE sql AS 'SELECT k FROM t'
CREATE FUNCTION h() RETURNS SETOF t LANGUAGE sql AS 'SELECT * FROM t'
CREATE FUNCTION i() RETURNS SETOF r2 LANGUAGE sql AS 'SELECT c FROM t'
CREATE FUNCTION o(OUT x mood, OUT y int) LANGUAGE sql AS $$SELECT 'm'::mood, 1$$
SELECT * FROM f() WHERE a > 'z' ORDER BY a
SELECT * FROM f() x(p,q) ORDER BY q
SELECT * FROM f() WITH ORDINALITY x ORDER BY a DESC
SELECT * FROM g() ORDER BY g
SELECT * FROM g() q WHERE q > 'z' ORDER BY 1
SELECT max(k) FROM h()
SELECT * FROM i() ORDER BY k
SELECT * FROM o() WHERE x > 'z'
SELECT max(a), min(a) FROM f()
SELECT * FROM jsonb_each('{"a":1}') j, t WHERE k > 'z' ORDER BY k
SELECT * FROM (SELECT * FROM jsonb_each('{"a":1}') j, t) x ORDER BY k
SELECT * FROM unnest('{a,m,z}'::mood[]) u ORDER BY u
SELECT * FROM unnest('{a,m,z}'::mood[], '{1,2}'::int[]) WITH ORDINALITY u(a,b,c) ORDER BY a
SELECT 'a' UNION SELECT k FROM t ORDER BY 1
SELECT k FROM t UNION SELECT 'a' ORDER BY 1
SELECT * FROM (VALUES ('a'), ('m'::mood), ('z')) v(x) ORDER BY x
WITH RECURSIVE r(k, n) AS (SELECT 'z'::mood, 1 UNION ALL SELECT CASE WHEN k > 'z' THEN 'a'::mood ELSE 'm' END, n + 1 FROM r WHERE n < 3) SELECT * FROM r ORDER BY k, n
WITH RECURSIVE r(k, n) AS (SELECT 'z'::mood, 1 UNION ALL SELECT 'a', n + 1 FROM r WHERE n < 3) SELECT max(k) FROM r
WITH t AS (SELECT * FROM t) SELECT id FROM t ORDER BY k
WITH a AS (SELECT k, id FROM t), b AS (SELECT * FROM a) SELECT id FROM b ORDER BY k
SELECT ROW(k,id) < ROW('m'::mood,1) FROM t ORDER BY id
SELECT k FROM t WHERE k IN ('zzz')
SELECT k IS DISTINCT FROM 'zzz' FROM t
SELECT CASE WHEN id = 1 THEN k ELSE 'zzz' END FROM t
SELECT * FROM t JOIN (SELECT id, k AS kj FROM t) y USING (id) ORDER BY kj
SELECT * FROM (SELECT * FROM t JOIN (SELECT id, k AS kj FROM t) y USING (id)) x ORDER BY id
SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.k < t.k) ORDER BY id
SELECT id, array_agg(k ORDER BY k) FROM t GROUP BY id ORDER BY id
SELECT array_agg(k ORDER BY (k, id)) FROM t
SELECT id, rank() OVER (ORDER BY (k,1)) FROM t ORDER BY id
SELECT ROW(t.*) < ROW(1,'m',NULL,1) FROM t ORDER BY id
CREATE TABLE a (id int, k mood, ks mood[])
INSERT INTO a VALUES (1,'a','{a}'), (2,'z','{z,m}'), (3,'m',NULL)
SELECT ARRAY['x', k] FROM a
SELECT 'a' IN (k, 'z') FROM a ORDER BY id
SELECT lag(k, 1, 'z') OVER (ORDER BY id) FROM a
SELECT * FROM (SELECT NULL AS k UNION ALL SELECT k FROM a) x ORDER BY k
SELECT id FROM a ORDER BY (SELECT k), id
SELECT u, o FROM a, unnest(ks) WITH ORDINALITY x(u, o) ORDER BY u, o
SELECT relname FROM pg_class c, a WHERE k > 'z' AND relname = 'a' ORDER BY k
CREATE FUNCTION p(x mood) RETURNS mood LANGUAGE sql AS 'SELECT x'
CREATE FUNCTION p(x int) RETURNS int LANGUAGE sql AS 'SELECT x'
SELECT id FROM a ORDER BY p(k)
SELECT p('a'::mood) > 'm', p(2) > 1
CREATE VIEW pv AS SELECT id FROM a WHERE p(k) = 'a'
ALTER TYPE mood RENAME VALUE 'a' TO 'aa'
SELECT * FROM pv
