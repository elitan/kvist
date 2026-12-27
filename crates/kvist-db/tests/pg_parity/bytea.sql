-- A part of a BYTEA is a BYTEA.
CREATE TABLE t (id int, a bytea)
INSERT INTO t VALUES (1, '\x616263')
UPDATE t SET a = substring(a from 2) RETURNING a
INSERT INTO t SELECT 2, substr(a, 1, 1) FROM t RETURNING a
SELECT id, coalesce(substring(a from 9), a) = '' FROM t ORDER BY id
SELECT pg_typeof(substring(a from 2)), pg_typeof(substring('abc' from 2)) FROM t WHERE id = 1
