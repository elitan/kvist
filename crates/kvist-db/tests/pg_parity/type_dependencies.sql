-- Without a type, a composite type loses the field, and the column of a table stays.
CREATE TYPE e AS ENUM ('a', 'b')
CREATE TYPE addr AS (street text, kind e)
CREATE TYPE outer_addr AS (n int, i addr)
CREATE TABLE cust (id int PRIMARY KEY, home addr, os addr[], o outer_addr DEFAULT '(1,"(x,a)")', d addr DEFAULT ROW('x', 'a')::addr, k e, s text DEFAULT 'a'::e, CHECK ((home).kind <> 'b'), CONSTRAINT named CHECK (s <> ('b'::e)::text))
CREATE INDEX i1 ON cust (((home).kind))
CREATE INDEX i2 ON cust (id) WHERE home = ROW('x', 'a')::addr
INSERT INTO cust VALUES (1, ROW('Main st', 'a'), ARRAY[ROW('q', 'b')::addr, NULL], ROW(3, ROW('z', 'b')::addr))
INSERT INTO cust (id) VALUES (2)
DROP TYPE e
DROP TYPE e CASCADE
SELECT * FROM cust ORDER BY id
SELECT (home).street, (o).i FROM cust ORDER BY id
SELECT (home).kind FROM cust
INSERT INTO cust (id, home) VALUES (3, ROW('New st'))
SELECT * FROM cust WHERE home = ROW('New st')::addr
SELECT * FROM cust WHERE o = '(1,"(x)")'::outer_addr ORDER BY id
SELECT conname FROM pg_constraint WHERE conrelid = 'cust'::regclass AND contype = 'c'
SELECT indexname FROM pg_indexes WHERE tablename = 'cust' ORDER BY 1
ALTER TABLE cust DROP COLUMN d
DROP TYPE addr
DROP TYPE addr CASCADE
SELECT * FROM cust ORDER BY id

-- Everything else that uses a type is dropped with it, but not the bodies of functions.
CREATE TYPE u AS ENUM ('a', 'b')
CREATE FUNCTION fu(x u) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE FUNCTION fd(x text DEFAULT 'a'::u) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE FUNCTION fb() RETURNS text LANGUAGE sql AS $$SELECT 'x'$$
CREATE TABLE tu (id int, s text DEFAULT 'a'::u, CHECK (s <> ('b'::u)::text))
CREATE VIEW vu AS SELECT 'a'::u AS c
CREATE VIEW vv AS SELECT * FROM vu
DROP TYPE u CASCADE
INSERT INTO tu VALUES (1, 'b')
INSERT INTO tu (id) VALUES (2)
SELECT * FROM tu ORDER BY id
SELECT proname FROM pg_proc WHERE proname IN ('fu', 'fd', 'fb')
SELECT count(*) FROM pg_views WHERE schemaname = 'public'
CREATE TYPE u AS ENUM ('a')
CREATE VIEW vu AS SELECT 'a'::u AS c
DROP TYPE u
DROP VIEW vu
DROP TYPE u

-- The rows of a table or view are a type, too.
CREATE TABLE r (a int)
CREATE FUNCTION f(x r) RETURNS int LANGUAGE sql AS 'SELECT x.a'
CREATE FUNCTION g() RETURNS SETOF r LANGUAGE sql AS 'SELECT * FROM r'
CREATE FUNCTION h(x r[]) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE FUNCTION ok(x r) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT x.a > 0'
ALTER TABLE r ADD CONSTRAINT positive CHECK (ok(r))
DROP TABLE r
ALTER TABLE r RENAME TO r2
INSERT INTO r2 VALUES (4)
INSERT INTO r2 VALUES (-4)
SELECT f(r2), h(ARRAY[r2]) FROM r2
SELECT * FROM g()
SELECT pg_get_functiondef(oid) FROM pg_proc WHERE proname = 'f'
CREATE FUNCTION f(x r2) RETURNS int LANGUAGE sql AS 'SELECT 2'
CREATE OR REPLACE FUNCTION f(x r2) RETURNS int LANGUAGE sql AS 'SELECT x.a * 10'
SELECT f(r2) FROM r2
ALTER TABLE r2 ADD COLUMN r2 int
INSERT INTO r2 VALUES (-4)
INSERT INTO r2 VALUES (5)
DROP FUNCTION h(r2[])
DROP TABLE r2 CASCADE
SELECT count(*) FROM pg_proc WHERE proname IN ('f', 'g', 'h', 'ok')
CREATE VIEW rv AS SELECT 1 AS a
CREATE FUNCTION f(x rv) RETURNS int LANGUAGE sql AS 'SELECT x.a'
CREATE VIEW rw AS SELECT a + 1 AS b FROM rv
DROP VIEW rv
DROP VIEW rv CASCADE
SELECT count(*) FROM pg_views WHERE schemaname = 'public'

-- New names of types and labels reach composite types, constants, defaults and functions.
CREATE TYPE e AS ENUM ('one', 'two')
CREATE TYPE c AS (v e)
CREATE TABLE t (id int, c c, d c DEFAULT ROW('one')::c, l c DEFAULT '(one)', ar c[] DEFAULT ARRAY[ROW('one')::c], ea e[] DEFAULT '{one,two}', g bool GENERATED ALWAYS AS ((c).v = 'one') STORED, CHECK (c = ROW('one')::c OR (c).v = 'two' OR id > 5))
CREATE INDEX p ON t (id) WHERE (c).v = 'one'
CREATE FUNCTION fe(x e DEFAULT 'one') RETURNS text LANGUAGE sql AS 'SELECT x::text'
CREATE FUNCTION fc(x c DEFAULT ROW('one')::c, y e[] DEFAULT '{one}', z text DEFAULT 'one') RETURNS text LANGUAGE sql AS 'SELECT x::text || y::text || z'
CREATE VIEW v AS SELECT id FROM t WHERE (c).v = 'one' AND c = ROW('one')::c AND 'one' <> 'uno'
INSERT INTO t VALUES (1, ROW('one'))
ALTER TYPE e RENAME VALUE 'one' TO 'uno'
SELECT * FROM t
INSERT INTO t (id, c) VALUES (2, ROW('uno')), (3, ROW('two'))
INSERT INTO t (id, c) VALUES (4, ROW('one'))
SELECT * FROM t ORDER BY id
SELECT * FROM v ORDER BY id
SELECT fe(), fc()
DROP FUNCTION fc
ALTER TYPE e RENAME TO e2
INSERT INTO t (id, c) VALUES (4, ROW('one'))
DROP TYPE e2
CREATE TYPE e AS ENUM ('x')
DROP TYPE e CASCADE
SELECT fe('two')
ALTER TYPE c RENAME TO c2
SELECT count(*) FROM t WHERE c = ROW('uno')::c2
SELECT pg_typeof(c), pg_typeof(ar) FROM t LIMIT 1
SELECT * FROM v ORDER BY id
SELECT ROW('uno')::c
ALTER TYPE c2 RENAME TO e2
ALTER TYPE c2 RENAME TO t

-- In other schemas.
CREATE SCHEMA s
CREATE TYPE s.e AS ENUM ('a', 'b')
CREATE TYPE s.c AS (k s.e, n int)
CREATE TABLE s.t (v s.c)
SET search_path = s, public
CREATE FUNCTION fs(x e) RETURNS e LANGUAGE sql AS 'SELECT x'
CREATE VIEW vs AS SELECT 'a'::e AS k
INSERT INTO t VALUES (ROW('a', 1))
SET search_path = public
ALTER TYPE s.e RENAME TO e9
SELECT s.fs('b'), k FROM s.vs
DROP TYPE s.e9 CASCADE
SELECT * FROM s.t
DROP SCHEMA s CASCADE

-- The search path does not tell which type is meant.
CREATE SCHEMA s
CREATE TYPE public.c AS (a int, b text)
CREATE TYPE s.c AS (a int, b text)
CREATE TABLE t1 (id int, v public.c DEFAULT ROW(1,'x')::public.c, CHECK ((v).a > (ROW(0,'')::public.c).a))
CREATE TABLE t2 (id int, v s.c DEFAULT ROW(1,'x')::s.c)
CREATE VIEW pv AS SELECT (ROW(1,'p')::public.c).b AS x
CREATE VIEW sv AS SELECT (ROW(1,'s')::s.c).b AS x
INSERT INTO t1 VALUES (1, ROW(5,'q'))
INSERT INTO t2 VALUES (1, ROW(5,'q'))
SET search_path = s, public
SELECT * FROM pv
SELECT * FROM sv
DROP TYPE s.c
DROP TYPE s.c CASCADE
SELECT * FROM pv
SELECT * FROM sv
SELECT * FROM public.t1
SELECT * FROM public.t2
INSERT INTO public.t1(id) VALUES (2)
INSERT INTO public.t1 VALUES (3, ROW(0,'q'))
SELECT * FROM public.t1 ORDER BY id
SET search_path = public
DROP VIEW pv
DROP TABLE t1, t2
DROP SCHEMA s CASCADE
DROP TYPE c

-- Casts to the rows of a table, and defaults that call functions.
CREATE TABLE chi(id int, b int)
CREATE FUNCTION rf(x chi) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE VIEW v3 AS SELECT NULL::chi[] AS x
ALTER TABLE chi RENAME TO chi2
SELECT * FROM v3
DROP TABLE chi2 CASCADE
SELECT * FROM v3
CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE FUNCTION g(a int DEFAULT f(2)) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE VIEW fv AS SELECT f(1)
CREATE VIEW gv AS SELECT g()
DROP FUNCTION f(int)
DROP FUNCTION f(int) CASCADE
SELECT g()
SELECT * FROM gv
CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'
CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 2'
CREATE OR REPLACE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 2'
CREATE FUNCTION f(a text) RETURNS int LANGUAGE sql AS 'SELECT 3'
SELECT f(1), f('a'::text)
