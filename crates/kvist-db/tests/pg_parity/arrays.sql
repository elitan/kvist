-- An array without values gets its type from what it is compared with, also in joins.
CREATE TABLE t (id int, a int[], b text[])
INSERT INTO t VALUES (1, '{}', '{}'), (2, '{1}', NULL)
SELECT x.id, y.id FROM t x JOIN t y ON true WHERE x.a = '{}'::int[] ORDER BY y.id
SELECT x.id, y.id FROM t x JOIN t y ON x.id = y.id WHERE x.a <> '{}'::int[]
SELECT x.id, y.id FROM t x JOIN t y ON x.id = y.id WHERE (x.id, x.a) = (1, '{}'::int[])
SELECT ARRAY[]::int[] = a, '{}'::int[] = a FROM t ORDER BY id

-- A constant is an array here, also if the other one is NULL.
SELECT (array_cat(b, '{z}'))[1], (array_cat('{y}', b))[1] FROM t ORDER BY id
SELECT array_length(array_cat(a, '{5, 6}'), 1) FROM t ORDER BY id
SELECT array_cat(a, 'x') FROM t
