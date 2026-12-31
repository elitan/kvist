
import json, os, statistics, sys
from common import PgConn, measure_one, measure_concurrent

SETUP_SQL = [
    """CREATE TABLE users (id INT PRIMARY KEY, role TEXT, acct INT);
       INSERT INTO users SELECT
           g,
           CASE WHEN g % 4 = 0 THEN 'admin' ELSE 'user' END,
           g % 1000
       FROM generate_series(1, 100000) g;""",
    """CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, status TEXT, amount INT);
       INSERT INTO orders SELECT
           g,
           ((g - 1) % 90000) + 1,
           CASE g % 10 WHEN 0 THEN 'refunded' WHEN 1 THEN 'pending' ELSE 'paid' END,
           (g * 37) % 1000
       FROM generate_series(1, 1000000) g;
       CREATE INDEX orders_user_id_idx ON orders (user_id);""",
    """CREATE TABLE users_null (id INT PRIMARY KEY, k INT);
       INSERT INTO users_null SELECT g, CASE WHEN g % 2 = 0 THEN NULL ELSE g END FROM generate_series(1, 50000) g;
       CREATE TABLE orders_null (id INT PRIMARY KEY, user_id INT, v INT);
       INSERT INTO orders_null SELECT g, CASE WHEN g % 2 = 0 THEN NULL ELSE ((g - 1) % 40000) + 1 END, g % 100 FROM generate_series(1, 200000) g;""",
    """CREATE TABLE tiny10_u (id INT PRIMARY KEY, role TEXT);
       INSERT INTO tiny10_u SELECT g, CASE WHEN g % 2 = 0 THEN 'admin' ELSE 'user' END FROM generate_series(1, 10) g;
       CREATE TABLE tiny10_o (id INT PRIMARY KEY, user_id INT);
       INSERT INTO tiny10_o SELECT g, ((g - 1) % 8) + 1 FROM generate_series(1, 10) g;
       CREATE INDEX tiny10_o_uid ON tiny10_o (user_id);
       CREATE TABLE tiny100_u (id INT PRIMARY KEY, role TEXT);
       INSERT INTO tiny100_u SELECT g, CASE WHEN g % 4 = 0 THEN 'admin' ELSE 'user' END FROM generate_series(1, 100) g;
       CREATE TABLE tiny100_o (id INT PRIMARY KEY, user_id INT);
       INSERT INTO tiny100_o SELECT g, ((g - 1) % 80) + 1 FROM generate_series(1, 100) g;
       CREATE INDEX tiny100_o_uid ON tiny100_o (user_id);""",
    "ANALYZE users; ANALYZE orders; ANALYZE users_null; ANALYZE orders_null; ANALYZE tiny10_u; ANALYZE tiny10_o; ANALYZE tiny100_u; ANALYZE tiny100_o;",
]

QUERIES = [
    ("antijoin_1m_pk_count", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL", 3),
    ("antijoin_1m_joincol_count", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.user_id IS NULL", 3),
    ("antijoin_1m_lim20", "SELECT u.id, o.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL LIMIT 20", 3),
    ("antijoin_1m_ord_lim20", "SELECT u.id, o.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL ORDER BY u.id LIMIT 20", 3),
    ("antijoin_1m_extra_on_where", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.status = 'paid' WHERE o.id IS NULL AND u.role = 'admin'", 3),
    ("antijoin_match_none", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.amount < 0 WHERE o.id IS NULL", 3),
    ("antijoin_match_all", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 90000 AND o.id IS NULL", 3),
    ("antijoin_many_nulls", "SELECT count(*) FROM users_null u LEFT JOIN orders_null o ON o.user_id = u.k WHERE o.id IS NULL", 3),
    ("antijoin_derived_right", "SELECT count(*) FROM users u LEFT JOIN (SELECT user_id FROM orders WHERE status = 'refunded') o ON o.user_id = u.id WHERE o.user_id IS NULL", 3),
    ("antijoin_small_left_idx", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 50 AND o.id IS NULL", 5),
    ("antijoin_tiny_10", "SELECT count(*) FROM tiny10_u u LEFT JOIN tiny10_o o ON o.user_id = u.id WHERE o.id IS NULL", 9),
    ("antijoin_tiny_100", "SELECT count(*) FROM tiny100_u u LEFT JOIN tiny100_o o ON o.user_id = u.id WHERE o.id IS NULL", 9),
    ("shared_plain_left_join", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 5000", 3),
    ("shared_left_nullable_col", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 5000 AND o.status IS NULL", 3),
    ("shared_left_join_or", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 5000 AND (o.id IS NULL OR u.role = 'admin')", 3),
]

CONCURRENT = [
    ("c8_antijoin_1m_pk_count", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL", 2),
    ("c8_antijoin_1m_lim20", "SELECT u.id, o.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL LIMIT 20", 2),
    ("c8_antijoin_tiny_100", "SELECT count(*) FROM tiny100_u u LEFT JOIN tiny100_o o ON o.user_id = u.id WHERE o.id IS NULL", 5),
    ("c8_shared_plain_left_join", "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id <= 5000", 2),
]

mode = sys.argv[1]
host, port = sys.argv[2], int(sys.argv[3])
if mode == "setup":
    c = PgConn(host, port)
    c.exec_sql("SET statement_timeout = '120s'")
    for sql in SETUP_SQL:
        c.exec_sql(sql)
    c.close()
elif mode == "run":
    pid = int(sys.argv[4])
    out_path = sys.argv[5]
    c = PgConn(host, port)
    data = {}
    for name, sql, runs in QUERIES:
        ts, rss, sig = measure_one(c, sql, pid, runs)
        data[name] = {"times": ts, "rss_mb": rss, "sig": [sig[0], [list(r) for r in sig[1]]]}
        print(f"  {name:28s} med={statistics.median(ts):8.2f}ms rss_delta={rss:6.1f}MB rows={sig[0]}", flush=True)
    c.close()
    for name, sql, per_c in CONCURRENT:
        ts, wall = measure_concurrent(host, port, sql, 8, per_c)
        data[name] = {"times": ts, "wall_ms": wall, "rss_mb": 0.0}
        print(f"  {name:28s} med={statistics.median(ts):8.2f}ms wall={wall:8.2f}ms", flush=True)
    with open(out_path, "w") as f:
        json.dump(data, f)
