-- What is left of a row after its window functions, and the order of rows that are equal.
CREATE TABLE w (id int PRIMARY KEY, g text, o int, v numeric, big text)
INSERT INTO w SELECT i, CASE WHEN i % 5 > 0 THEN 'g' || i % 3 END, i % 4, i * 1.50, repeat(i || '-', 1000) FROM generate_series(1, 20) i
-- All columns, some of them twice, and none of them.
SELECT id, g, o, v, length(big), row_number() OVER (PARTITION BY g ORDER BY o, id) FROM w ORDER BY id
SELECT w.id, w.id, w.*, row_number() OVER (ORDER BY id DESC) r, w.g FROM (SELECT id, g, o FROM w) w ORDER BY id
SELECT row_number() OVER (ORDER BY id) FROM w WHERE id < 4
SELECT md5(big) = md5(repeat(id || '-', 1000)) AS same, rank() OVER (ORDER BY o) FROM w ORDER BY id
-- An order by what is not selected.
SELECT row_number() OVER (PARTITION BY g ORDER BY id) FROM w ORDER BY o DESC, v DESC
SELECT g, rank() OVER (ORDER BY o) FROM w ORDER BY length(big), v * -1 LIMIT 5 OFFSET 2
SELECT id FROM w ORDER BY row_number() OVER (PARTITION BY g ORDER BY id DESC), id
-- Equal rows.
SELECT id, row_number() OVER (ORDER BY o, id), rank() OVER (ORDER BY o), dense_rank() OVER (ORDER BY o) FROM w ORDER BY o, id
SELECT o, count(*) OVER (PARTITION BY o), sum(v) OVER (ORDER BY o) FROM w ORDER BY o, v
-- DISTINCT and DISTINCT ON.
SELECT DISTINCT g, count(*) OVER (PARTITION BY g) FROM w ORDER BY g
SELECT DISTINCT ON (g) g, id, row_number() OVER (PARTITION BY g ORDER BY o, id) FROM w ORDER BY g, o DESC, id
-- More than one window, the same one twice, and one in an expression.
SELECT id, row_number() OVER (PARTITION BY g ORDER BY id), sum(v) OVER (PARTITION BY o ORDER BY id), lag(id) OVER (ORDER BY id DESC), count(*) OVER () FROM w ORDER BY id
SELECT id, row_number() OVER (ORDER BY v) + row_number() OVER (ORDER BY v), row_number() OVER (ORDER BY v) FROM w ORDER BY id LIMIT 3
SELECT id, CASE WHEN row_number() OVER (PARTITION BY g ORDER BY id) = 1 THEN g || '!' ELSE left(big, 2) END FROM w ORDER BY id
-- In subqueries, in a CTE that is read twice, and with a subquery for each row.
WITH c AS MATERIALIZED (SELECT *, row_number() OVER (PARTITION BY g ORDER BY o, id) r FROM w) SELECT a.id, a.r, b.id, b.r FROM c a JOIN c b ON b.id = a.id + 1 AND b.r > a.r ORDER BY a.id
WITH c AS (SELECT id, g, o FROM w) SELECT id, (SELECT count(*) FROM c), row_number() OVER (ORDER BY o, id) FROM c ORDER BY id LIMIT 4
SELECT id, (SELECT max(x.r) FROM (SELECT row_number() OVER (ORDER BY i.id) r FROM w i WHERE i.o = w.o AND i.id <= w.id) x), first_value(id) OVER (PARTITION BY o ORDER BY id) FROM w ORDER BY id
SELECT id, row_number() OVER (ORDER BY id DESC), EXISTS (SELECT 1 FROM w i WHERE i.id = w.id + 15) FROM w ORDER BY id
SELECT * FROM (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY id DESC) r FROM w) x WHERE r = 1 ORDER BY id
SELECT a.id, x.r FROM w a, LATERAL (SELECT row_number() OVER (ORDER BY b.id DESC) r, b.id FROM w b WHERE b.o = a.o) x WHERE x.id = a.id ORDER BY a.id
-- Over groups, with functions that return sets, and in both parts of a UNION.
SELECT g, count(*), rank() OVER (ORDER BY count(*) DESC, g), sum(sum(v)) OVER (ORDER BY g) FROM w GROUP BY g ORDER BY g
SELECT o, g, count(*), row_number() OVER (ORDER BY o NULLS FIRST, g NULLS FIRST) FROM w GROUP BY ROLLUP (o, g) HAVING count(*) > 1 ORDER BY 4
SELECT id, generate_series(1, o) s, row_number() OVER (ORDER BY id DESC) FROM w WHERE id < 6 ORDER BY id, s
SELECT id, row_number() OVER (ORDER BY id) r FROM w WHERE id < 3 UNION ALL SELECT id, count(*) OVER () FROM w WHERE id > 18 ORDER BY 1
-- LIMIT, no rows, and one row.
SELECT id, count(*) OVER () FROM w ORDER BY id LIMIT 3 OFFSET 4
SELECT count(*) OVER () FROM w LIMIT 2
SELECT id, count(*) OVER () FROM w ORDER BY id LIMIT 0
SELECT id, row_number() OVER (ORDER BY id) FROM w WHERE false
SELECT 1, count(*) OVER ()
-- Constant OVER () aggregates, frames, NULLs, FILTER, pair aggregates, and errors.
SELECT id, count(*) OVER (), count(g) OVER (), sum(v) OVER (), min(g) OVER (), max(g) OVER () FROM w ORDER BY id LIMIT 3
SELECT id, count(*) FILTER (WHERE o > 1) OVER (), sum(o) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), sum(o) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), sum(o) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), sum(o) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM w WHERE id <= 4 ORDER BY id
SELECT id, string_agg(g, '|') OVER (), string_agg(g, o::text) OVER (), jsonb_object_agg(id::text, g) OVER () FROM w WHERE id <= 6 ORDER BY id LIMIT 2
SELECT id, count(g) OVER (), sum(o) OVER () FROM w WHERE g IS NULL ORDER BY id
SELECT id, count(*) OVER (), sum(v) OVER () FROM w WHERE false
SELECT max(d) FROM (SELECT sum(1 / (id - 10)) OVER () d FROM w) x
SELECT max(d) FROM (SELECT count(*) FILTER (WHERE 1 / (id - 10) > 0) OVER () d FROM w) x
SELECT g, count(*), count(*) OVER (), sum(count(*)) OVER () FROM w GROUP BY g ORDER BY g
SELECT DISTINCT o, count(*) OVER () FROM w ORDER BY o
-- Errors in the middle of the list and of the rows, and the same session after them.
SELECT max(d) FROM (SELECT 1 / (id - 10) d, row_number() OVER (ORDER BY id) FROM w) x
SELECT max(d) FROM (SELECT 1 / (row_number() OVER (ORDER BY id) - 10) d FROM w) x
SELECT max(d) FROM (SELECT sum(1 / (id - 10)) OVER (ORDER BY id) d FROM w) x
SELECT count(*), sum(r) FROM (SELECT row_number() OVER (ORDER BY id) r FROM w) x
-- What writes return.
INSERT INTO w SELECT 100 + r, 'new', r, r, 'x' FROM (SELECT row_number() OVER (ORDER BY id DESC) r FROM w WHERE id < 2) x RETURNING *, id + 1 AS next
UPDATE w SET v = x.r FROM (SELECT id, row_number() OVER (ORDER BY id DESC) r FROM w) x WHERE x.id = w.id AND w.id > 100 RETURNING w.id, w.v, w.big
DELETE FROM w WHERE id > 100 RETURNING id, g
