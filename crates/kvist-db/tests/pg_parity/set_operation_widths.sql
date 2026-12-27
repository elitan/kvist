-- Each part of a set operation has the same number of columns, which can be zero.
CREATE TABLE t (id int)
INSERT INTO t VALUES (1)
WITH RECURSIVE r (id) AS (SELECT id FROM t UNION SELECT FROM r) SELECT id FROM r
WITH RECURSIVE r (id) AS (SELECT id FROM t UNION ALL SELECT FROM r) SELECT id FROM r
WITH RECURSIVE r (id) AS (SELECT id FROM t WHERE false UNION SELECT FROM r) SELECT id FROM r
WITH RECURSIVE r (id) AS (SELECT id FROM t UNION SELECT id, id FROM r) SELECT id FROM r
WITH RECURSIVE r AS (SELECT FROM t UNION SELECT 1 FROM r) SELECT * FROM r
WITH RECURSIVE r (id) AS (SELECT id FROM t UNION SELECT * FROM r) SELECT id FROM r
WITH RECURSIVE r (id) AS (SELECT id FROM t UNION ALL SELECT id + 1 FROM r WHERE id < 5) SELECT count(*), sum(id) FROM r
SELECT 1 UNION SELECT
SELECT UNION ALL SELECT 1
SELECT 1 INTERSECT SELECT
SELECT EXCEPT ALL SELECT 1
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) UNION SELECT FROM generate_series(1, 3)) s
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) UNION ALL SELECT FROM generate_series(1, 3)) s
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) INTERSECT SELECT FROM generate_series(1, 2)) s
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) INTERSECT ALL SELECT FROM generate_series(1, 2)) s
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) EXCEPT SELECT FROM generate_series(1, 2)) s
SELECT count(*) FROM (SELECT FROM generate_series(1, 3) EXCEPT ALL SELECT FROM generate_series(1, 2)) s
