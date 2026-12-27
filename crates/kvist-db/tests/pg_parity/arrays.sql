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

-- Arrays of arrays: first the elements, then how many there are, then the shape.
select '{{1,2},{3,4}}'::int[] > '{2,1}'::int[]
select '{{1,2},{3,4}}'::int[] = '{1,2,3,4}'::int[], '{{1,2},{3,4}}'::int[] > '{1,2,3,4}'::int[], '{{1,2},{3,4}}'::int[] < '{{1,2,3,4}}'::int[], '{{1,2},{3,4}}'::int[] < '{1,2,3,4,5}'::int[]
select '{{1},{2}}'::int[] < '{{1,2}}'::int[], '{}'::int[] < '{{1}}'::int[], '{{1,null}}'::int[] > '{1,5}'::int[], '{{null,1}}'::int[] = '{{null,1}}'::int[]
select x from (values ('{{1,2},{3,4}}'::int[]), ('{1,2,3,4}'), ('{2}'), ('{}'), ('{{1,2}}'), ('{{1},{2}}'), ('{1,2}')) t(x) order by x
select distinct x from (values ('{{1,2}}'::int[]), ('{1,2}'), ('{{1},{2}}'), ('{1,2}')) t(x) order by x
select '{{a,b}}'::text[] < '{a,c}'::text[], max(x) from (values ('{{1,2}}'::int[]), ('{1,2}'), ('{{1},{2}}')) t(x)
