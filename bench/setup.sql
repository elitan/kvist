CREATE TABLE d (id int PRIMARY KEY, name text);
INSERT INTO d SELECT g, 'name' || g FROM generate_series(0, 9) g;
CREATE TABLE t (id int PRIMARY KEY, k10 int, k1k int, k100k int, s10 text, v bigint);
INSERT INTO t SELECT g, g % 10, g % 1000, (g % 100000) * 7919 % 100000, 'group' || (g % 10), (g * 31) % 100003 FROM generate_series(1, 1000000) g;
CHECKPOINT;
