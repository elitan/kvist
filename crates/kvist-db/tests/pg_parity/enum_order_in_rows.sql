-- The fields of composite types compare in the order of their enums.
CREATE TYPE e AS ENUM ('low', 'high')
CREATE TYPE c AS (v e, n int)
CREATE TYPE o AS (c c, cs c[])
CREATE TABLE t (id int, c c, o o)
INSERT INTO t VALUES (1, ROW('low', 1), ROW(ROW('low', 1)::c, ARRAY[ROW('high', 1)::c])), (2, ROW('high', 1), ROW(ROW('high', 1)::c, NULL)), (3, NULL, NULL)
SELECT id FROM t WHERE (c).v > 'low'
SELECT id FROM t WHERE c > ROW('low', 1)::c
SELECT id FROM t WHERE ((o).c).v > 'low'
SELECT id FROM t WHERE ((o).cs)[1] > ROW('low', 9)::c
SELECT id FROM t ORDER BY c
SELECT id FROM t ORDER BY (c).v DESC NULLS LAST
SELECT id FROM t ORDER BY o DESC
SELECT max(c), min(c), max((c).v), min((c).v), max(o) FROM t
SELECT greatest(c, ROW('low', 5)::c), least((c).v, 'high') FROM t ORDER BY id
SELECT id, rank() OVER (ORDER BY (c).v), row_number() OVER (ORDER BY c DESC) FROM t ORDER BY id
SELECT array_agg((c).v ORDER BY (c).v), array_agg(c ORDER BY c DESC) FROM t
SELECT a.id, b.id FROM t a JOIN t b ON (a.c).v < (b.c).v
SELECT id FROM (SELECT id, (c).v AS w FROM t) q WHERE w > 'low'
WITH q AS (SELECT id, c FROM t) SELECT id FROM q WHERE (c).v > 'low'
CREATE VIEW w AS SELECT id, c, (c).v AS v FROM t
SELECT id FROM w WHERE v > 'low' AND c > ROW('low', 1)::c
SELECT id FROM t WHERE (c).v = 'bad'
SELECT id FROM t WHERE c = '(bad,1)'::c
INSERT INTO t VALUES (4, ROW('bad', 1))
CREATE INDEX i ON t (c)
CREATE INDEX i2 ON t (((c).v))
SELECT id FROM t WHERE c > ROW('low', 1)::c
SELECT id FROM t WHERE (c).v < 'high'
SELECT id FROM t ORDER BY c LIMIT 1
ALTER TABLE t ADD CONSTRAINT k CHECK ((c).v < 'high' OR id < 10)
ALTER TYPE e ADD VALUE 'none' BEFORE 'low'
INSERT INTO t VALUES (11, ROW('none', 1))
INSERT INTO t VALUES (12, ROW('high', 1))
SELECT id FROM t ORDER BY c
UPDATE t SET id = id + 100 WHERE (c).v < 'low' RETURNING id, (c).v < 'high'
DELETE FROM t WHERE (c).v > 'low' RETURNING id

-- So do constants and other expressions of an enum.
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')
SELECT greatest('sad'::mood, 'ok'::mood), least('sad'::mood, 'ok', NULL)
SELECT 'sad'::mood < 'ok'::mood, 'sad' < 'ok'::mood, 'sad'::mood BETWEEN 'ok' AND 'happy'
SELECT greatest('bad'::mood, 'ok')
SELECT greatest('ok'::mood, 'bad')
SELECT max(x), min(x) FROM (VALUES ('sad'::mood), ('ok')) y(x)
SELECT x FROM (VALUES ('sad'::mood), ('ok'), ('happy')) y(x) ORDER BY x
SELECT * FROM unnest(ARRAY['happy','ok','sad']::mood[]) u ORDER BY u
SELECT ARRAY['sad']::mood[] < ARRAY['ok']::mood[], greatest(ARRAY['sad']::mood[], ARRAY['ok']::mood[])
CREATE TABLE m (a mood, b mood)
INSERT INTO m VALUES ('sad', 'ok'), ('happy', 'sad')
SELECT greatest(a, b), least(a, b), greatest(a::text, b::text) FROM m
SELECT ROW(a, 1) < ROW('ok', 1), (a, 1) < ('ok'::mood, 1), coalesce(a, 'sad') > 'sad' FROM m
SELECT m FROM m ORDER BY m
