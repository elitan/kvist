-- EXISTS and = ANY (ARRAY(...)) as lookups. The tables have more rows than are read one by one at first.
CREATE TABLE o (id int, a int, b int, t text, n numeric, f float8)
CREATE TABLE c (tid int, a int, b int, t text, n numeric, f float8)
INSERT INTO o SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE g % 7 END, g % 3, 't' || g % 9, CASE WHEN g % 11 = 0 THEN 'NaN'::numeric ELSE g % 6 END, g % 4 FROM generate_series(1, 60) g
INSERT INTO c SELECT g * 2, CASE WHEN g % 4 = 0 THEN NULL ELSE g % 5 END, g % 2, 't' || g % 6, g % 3 + 0.0, CASE WHEN g % 13 = 0 THEN 'NaN'::float8 ELSE g % 3 END FROM generate_series(1, 25) g
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.tid = o.id)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.tid = o.id)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.tid = o.id)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE o.id = c.tid AND c.a = 1)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE o.id = c.tid AND c.a = 1)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE o.id = c.tid AND c.a = 1)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND c.b = o.b)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND c.b = o.b)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND c.b = o.b)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND o.t = 't1')) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND o.t = 't1')) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND o.t = 't1')
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.t = o.t)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.t = o.t)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.t = o.t)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.n = o.n)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.n = o.n)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.n = o.n)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.n = o.f)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.n = o.f)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.n = o.f)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.f = o.n)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.f = o.n)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.f = o.n)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.f = o.a)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.f = o.a)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.f = o.a)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.tid + 1 = o.id - 1)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.tid + 1 = o.id - 1)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.tid + 1 = o.id - 1)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.tid = o.id AND c.a IS NULL)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.tid = o.id AND c.a IS NULL)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.tid = o.id AND c.a IS NULL)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a IS NOT DISTINCT FROM o.a)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a IS NOT DISTINCT FROM o.a)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a IS NOT DISTINCT FROM o.a)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a OR c.b = o.b)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a OR c.b = o.b)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a OR c.b = o.b)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND c.tid > o.id)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND c.tid > o.id)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND c.tid > o.id)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = c.tid AND d.a = 2))) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = c.tid AND d.a = 2))) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = c.tid AND d.a = 2))
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = o.id))) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = o.id))) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND EXISTS (SELECT 1 FROM c d WHERE d.tid = o.id))
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND c.a = o.b)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND c.a = o.b)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND c.a = o.b)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE (c.a, c.b) = (o.a, o.b))) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE (c.a, c.b) = (o.a, o.b))) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE (c.a, c.b) = (o.a, o.b))
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND 10 / (c.tid - 1) > 0)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND 10 / (c.tid - 1) > 0)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND 10 / (c.tid - 1) > 0)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND 10 / (o.id - 61) < 0)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND 10 / (o.id - 61) < 0)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND 10 / (o.id - 61) < 0)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND c.b = 5)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND c.b = 5)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND c.b = 5)
SELECT count(*), sum(id), (SELECT sum(id) FROM o WHERE NOT EXISTS (SELECT * FROM c WHERE c.a = o.a AND NULL)) AS others, (SELECT count(*) FROM o WHERE (EXISTS (SELECT FROM c WHERE c.a = o.a AND NULL)) IS NULL) AS unknown FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND NULL)
SELECT count(*) FROM o WHERE b = 1 AND EXISTS (SELECT 1 FROM c WHERE c.a = o.a) OR NOT EXISTS (SELECT 1 FROM c WHERE c.tid = o.id)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a LIMIT 0)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a LIMIT 3)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a OFFSET 4)
SELECT count(*) FROM o WHERE EXISTS (SELECT count(*) FROM c WHERE c.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT a FROM c WHERE c.a = o.a GROUP BY a HAVING count(*) > 4)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a UNION SELECT 1 FROM c WHERE c.tid = o.id)
SELECT count(*) FROM o WHERE EXISTS (SELECT generate_series(1, 0) FROM c WHERE c.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c JOIN c d ON d.tid = c.tid + 2 WHERE c.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c LEFT JOIN c d ON d.tid = c.tid + 20 WHERE d.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM c JOIN c d ON d.tid = o.id WHERE c.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM (SELECT * FROM c WHERE c.b = o.b) d WHERE d.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM generate_series(1, o.b) d WHERE d = o.a)
WITH x AS (SELECT * FROM c WHERE b = 1) SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM x WHERE x.a = o.a)
SELECT count(*) FROM o WHERE EXISTS (WITH x AS (SELECT * FROM c WHERE b = o.b) SELECT 1 FROM x WHERE x.a = o.a)
SELECT o.b, count(*) FROM o GROUP BY o.b HAVING EXISTS (SELECT 1 FROM c WHERE c.a = o.b) ORDER BY 1
SELECT count(*) FROM o JOIN c x ON EXISTS (SELECT 1 FROM c WHERE c.a = o.a AND c.b = x.b)
WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM r WHERE x < 20 AND EXISTS (SELECT 1 FROM c WHERE c.tid = r.x * 2)) SELECT count(*) FROM r
-- Joins that find more without the outer row.
SELECT count(*), sum(id) FROM o WHERE EXISTS (SELECT 1 FROM c x, c y WHERE x.tid = o.id AND y.tid = o.id)
SELECT count(*), sum(id) FROM o WHERE NOT EXISTS (SELECT 1 FROM c x JOIN c y ON x.b = y.b WHERE x.tid = o.id AND y.a = o.a)
-- Arrays of subqueries.
SELECT string_agg(coalesce((id = ANY (ARRAY(SELECT tid FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a = ANY (ARRAY(SELECT a FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a = ANY (ARRAY(SELECT a FROM c WHERE a IS NOT NULL)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a = ANY (ARRAY(SELECT a FROM c WHERE false)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((n = ANY (ARRAY(SELECT f FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((f = ANY (ARRAY(SELECT n FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((t = ANY (ARRAY(SELECT t FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY (ARRAY(SELECT a FROM c WHERE c.b = o.b)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY (ARRAY(SELECT tid FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a = ANY (ARRAY(SELECT a FROM c)::numeric[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a = ANY (ARRAY(SELECT a FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY (ARRAY(SELECT a FROM c WHERE c.b = o.b)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY ((SELECT array_agg(tid) FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY ((SELECT array_agg(tid) FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY ((SELECT array_agg(tid) FROM c WHERE c.a = o.a)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id = ANY ((SELECT '{1,2,3}')::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL (ARRAY(SELECT tid FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ALL (ARRAY(SELECT a FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ALL (ARRAY(SELECT a FROM c WHERE a IS NOT NULL)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ALL (ARRAY(SELECT a FROM c WHERE false)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((n <> ALL (ARRAY(SELECT f FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((f <> ALL (ARRAY(SELECT n FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((t <> ALL (ARRAY(SELECT t FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL (ARRAY(SELECT a FROM c WHERE c.b = o.b)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL (ARRAY(SELECT tid FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ALL (ARRAY(SELECT a FROM c)::numeric[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ALL (ARRAY(SELECT a FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL (ARRAY(SELECT a FROM c WHERE c.b = o.b)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL ((SELECT array_agg(tid) FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL ((SELECT array_agg(tid) FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL ((SELECT array_agg(tid) FROM c WHERE c.a = o.a)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ALL ((SELECT '{1,2,3}')::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY (ARRAY(SELECT tid FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ANY (ARRAY(SELECT a FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ANY (ARRAY(SELECT a FROM c WHERE a IS NOT NULL)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ANY (ARRAY(SELECT a FROM c WHERE false)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((n <> ANY (ARRAY(SELECT f FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((f <> ANY (ARRAY(SELECT n FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((t <> ANY (ARRAY(SELECT t FROM c)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY (ARRAY(SELECT a FROM c WHERE c.b = o.b)))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY (ARRAY(SELECT tid FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ANY (ARRAY(SELECT a FROM c)::numeric[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((a <> ANY (ARRAY(SELECT a FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY (ARRAY(SELECT a FROM c WHERE c.b = o.b)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY ((SELECT array_agg(tid) FROM c)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY ((SELECT array_agg(tid) FROM c WHERE false)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY ((SELECT array_agg(tid) FROM c WHERE c.a = o.a)::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
SELECT string_agg(coalesce((id <> ANY ((SELECT '{1,2,3}')::int[]))::text, 'N'), ' ' ORDER BY id) AS found FROM o
-- Writes.
UPDATE o SET b = 9 WHERE EXISTS (SELECT 1 FROM c WHERE c.a = o.a)
SELECT b, count(*) FROM o GROUP BY b ORDER BY b
DELETE FROM o WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.a = o.a)
SELECT count(*) FROM o
