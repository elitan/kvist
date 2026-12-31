
import json, os, statistics, sys
from common import PgConn, measure_one, measure_concurrent

SETUP_SQL = [
    """CREATE TABLE users (id INT PRIMARY KEY, role TEXT, acct INT);
       INSERT INTO users SELECT
           g,
           CASE WHEN g <= 20 THEN 'vip' WHEN g % 4 = 0 THEN 'admin' ELSE 'user' END,
           g % 1000
       FROM generate_series(1, 100000) g;""",
    """CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, status TEXT, amount INT);
       INSERT INTO orders SELECT
           g,
           ((g - 1) % 100000) + 1,
           CASE g % 10 WHEN 0 THEN 'refunded' WHEN 1 THEN 'pending' ELSE 'paid' END,
           (g * 37) % 1000
       FROM generate_series(1, 1000000) g;
       CREATE INDEX orders_user_id_idx ON orders (user_id);""",
    """CREATE TABLE users_null (id INT PRIMARY KEY, k INT);
       INSERT INTO users_null SELECT g, CASE WHEN g % 2 = 0 THEN NULL ELSE g END FROM generate_series(1, 50000) g;
       CREATE TABLE orders_null (id INT PRIMARY KEY, user_id INT, v INT);
       INSERT INTO orders_null SELECT g, CASE WHEN g % 2 = 0 THEN NULL ELSE (g % 50000) + 1 END, g % 100 FROM generate_series(1, 200000) g;""",
    """CREATE TABLE tiny10_u (id INT PRIMARY KEY, role TEXT);
       INSERT INTO tiny10_u SELECT g, CASE WHEN g % 2 = 0 THEN 'admin' ELSE 'user' END FROM generate_series(1, 10) g;
       CREATE TABLE tiny10_o (id INT PRIMARY KEY, user_id INT);
       INSERT INTO tiny10_o SELECT g, ((g - 1) % 10) + 1 FROM generate_series(1, 10) g;
       CREATE INDEX tiny10_o_uid ON tiny10_o (user_id);
       CREATE TABLE tiny100_u (id INT PRIMARY KEY, role TEXT);
       INSERT INTO tiny100_u SELECT g, CASE WHEN g % 4 = 0 THEN 'admin' ELSE 'user' END FROM generate_series(1, 100) g;
       CREATE TABLE tiny100_o (id INT PRIMARY KEY, user_id INT);
       INSERT INTO tiny100_o SELECT g, ((g - 1) % 100) + 1 FROM generate_series(1, 100) g;
       CREATE INDEX tiny100_o_uid ON tiny100_o (user_id);""",
    "ANALYZE users; ANALYZE orders; ANALYZE users_null; ANALYZE orders_null; ANALYZE tiny10_u; ANALYZE tiny10_o; ANALYZE tiny100_u; ANALYZE tiny100_o;",
]

QUERIES = [
    ("in_subq_25k_count", "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')", 3),
    ("in_subq_25k_sum_gb", "SELECT status, count(*), sum(amount) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') GROUP BY status ORDER BY status", 3),
    ("not_in_25k_count", "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT id FROM users WHERE role = 'admin')", 3),
    ("any_25k_count", "SELECT count(*) FROM orders WHERE user_id = ANY (SELECT id FROM users WHERE role = 'admin')", 3),
    ("in_subq_25k_lim20", "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') LIMIT 20", 3),
    ("in_subq_25k_ord_lim20", "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY id LIMIT 20", 3),
    ("in_subq_25k_select", "SELECT id, user_id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin' AND id <= 4000)", 3),
    ("in_subq_match_none", "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'nobody')", 3),
    ("in_subq_match_all", "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users)", 3),
    ("in_subq_many_nulls_in", "SELECT count(*) FROM orders_null WHERE user_id IN (SELECT k FROM users_null)", 3),
    ("in_subq_many_nulls_notin", "SELECT count(*) FROM orders_null WHERE user_id NOT IN (SELECT k FROM users_null)", 3),
    ("in_subq_small_20", "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'vip')", 5),
    ("in_subq_tiny_10", "SELECT count(*) FROM tiny10_o WHERE user_id IN (SELECT id FROM tiny10_u WHERE role = 'admin')", 9),
    ("in_subq_tiny_100", "SELECT count(*) FROM tiny100_o WHERE user_id IN (SELECT id FROM tiny100_u WHERE role = 'admin')", 9),
    ("in_subq_update_tx", "BEGIN; UPDATE orders SET amount = amount + 1 WHERE user_id IN (SELECT id FROM users WHERE role = 'admin' AND id <= 4000); ROLLBACK;", 3),
    ("in_subq_delete_tx", "BEGIN; DELETE FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin' AND id <= 4000); ROLLBACK;", 3),
    ("shared_plain_streaming_agg", "SELECT status, count(*), sum(amount) FROM orders WHERE amount > 50 GROUP BY status ORDER BY status", 3),
    ("shared_parallel_filter", "SELECT count(*) FROM orders WHERE status = 'paid' AND amount > 900", 3),
    ("shared_pk_point", "SELECT id, user_id, amount FROM orders WHERE id = 500000", 9),
]

CONCURRENT = [
    ("c8_in_subq_25k_count", "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')", 2),
    ("c8_in_subq_25k_lim20", "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') LIMIT 20", 3),
    ("c8_in_subq_tiny_100", "SELECT count(*) FROM tiny100_o WHERE user_id IN (SELECT id FROM tiny100_u WHERE role = 'admin')", 5),
    ("c8_shared_streaming_agg", "SELECT status, count(*), sum(amount) FROM orders WHERE amount > 50 GROUP BY status ORDER BY status", 2),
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
