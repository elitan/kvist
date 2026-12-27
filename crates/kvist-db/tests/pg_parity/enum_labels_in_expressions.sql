-- Labels are renamed wherever their type comes from something else.
CREATE TYPE mood AS ENUM ('sad','ok','happy','a')
CREATE FUNCTION vf(VARIADIC m mood[]) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT cardinality(m)'
CREATE FUNCTION nf(a int, b mood) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT true'
CREATE TABLE vt (id int, k mood, ks mood[], j text, CONSTRAINT c1 CHECK (vf('sad','ok') = 2), CONSTRAINT c2 CHECK (vf(VARIADIC '{sad,ok}') = 2), CONSTRAINT c3 CHECK (nf(a => id, b => 'sad')), CONSTRAINT c4 CHECK (k IS DISTINCT FROM 'sad'), CONSTRAINT c5 CHECK (ks @> '{ok}'), CONSTRAINT c6 CHECK ('{ok}' <@ ks), CONSTRAINT c7 CHECK (ks && '{ok,sad}'), CONSTRAINT c8 CHECK (CASE WHEN id > 0 THEN k ELSE 'sad' END <> 'sad'), CONSTRAINT c9 CHECK (ARRAY['ok'::mood,'sad'] && ks))
CREATE FUNCTION sf() RETURNS SETOF mood LANGUAGE sql AS $$SELECT 'ok'::mood$$
CREATE FUNCTION tf() RETURNS TABLE (n int, a mood) LANGUAGE sql AS $$SELECT 1, 'happy'::mood$$
INSERT INTO vt VALUES (1,'happy','{ok}','x'),(2,'ok','{ok,sad}','y'),(3,'a','{ok}','z')
CREATE VIEW w1 AS SELECT 'sad' IN (SELECT k FROM vt) AS x, 'ok' IN (SELECT k FROM vt) AS y
CREATE VIEW w2 AS SELECT k FROM vt UNION ALL SELECT 'ok'
CREATE VIEW w3 AS WITH RECURSIVE r(k,n) AS (SELECT 'sad'::mood, 1 UNION ALL SELECT 'ok', n+1 FROM r WHERE n < 3) SELECT * FROM r WHERE k = 'ok'
CREATE VIEW w4 AS SELECT * FROM (VALUES ('sad'::mood), ('ok')) x(k) WHERE k <> 'happy'
CREATE VIEW w5 AS SELECT id, lag(k,1,'ok') OVER (ORDER BY id) AS p FROM vt
CREATE VIEW w6 AS SELECT * FROM tf() WHERE a = 'happy'
CREATE VIEW w7 AS SELECT * FROM sf() AS q WHERE q = 'ok'
CREATE VIEW w8 AS SELECT (id, 'ok') IN (SELECT id, k FROM vt) AS x FROM vt
CREATE VIEW w9 AS SELECT array_append(ks,'ok') AS a, array_position(ks,'ok') AS c FROM vt
CREATE VIEW w10 AS SELECT x.a FROM vt, LATERAL (SELECT CASE WHEN vt.k = 'ok' THEN 'yes' ELSE 'no' END AS a, vt.k AS kk) x WHERE x.kk <> 'happy'
CREATE VIEW w11 AS SELECT (SELECT k FROM vt WHERE id=2) = 'ok' AS x
ALTER TYPE mood ADD VALUE 'z'
ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'
ALTER TYPE mood RENAME VALUE 'sad' TO 'blue'
INSERT INTO vt VALUES (4,'happy','{fine}','x')
INSERT INTO vt VALUES (5,'blue','{fine}','x')
INSERT INTO vt VALUES (6,'happy','{happy}','x')
SELECT * FROM w1
SELECT * FROM w2 ORDER BY k
SELECT * FROM w3
SELECT * FROM w4
SELECT * FROM w5 ORDER BY id
SELECT * FROM w6
SELECT * FROM w7
SELECT * FROM w8 ORDER BY 1
SELECT * FROM w9
SELECT * FROM w10
SELECT * FROM w11
DROP TYPE mood CASCADE
SELECT * FROM w1
SELECT id, j FROM vt ORDER BY id
