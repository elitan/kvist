#!/usr/bin/env python3
"""Interleaved Linux benchmark for PL/pgSQL simple expressions: main69 vs plpg vs PG 18."""

import json
import os
import shutil
import socket
import statistics
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import psycopg2

ROOT = Path.cwd()
OUT_DIR = ROOT / "out"
OUT_DIR.mkdir(exist_ok=True)
WORK_DIR = Path(tempfile.mkdtemp(prefix="plpgsql_bench_"))

KV_BINS = {
    "main69": str(ROOT / "bin" / "main69" / "kvistdb"),
    "plpg2": str(ROOT / "bin" / "plpg2" / "kvistdb"),
}


def log(msg: str) -> None:
    print(msg, flush=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def read_proc_mem_kb(pid: int) -> dict[str, int]:
    out = {}
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith(("VmRSS:", "VmHWM:")):
                k, v = line.split(":", 1)
                out[k] = int(v.strip().split()[0])
    except Exception:
        pass
    return out


def wait_pg_ready(port: int, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            conn = psycopg2.connect(host="127.0.0.1", port=port, user="postgres", dbname="postgres")
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            conn.close()
            return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"server on port {port} not ready")


class KvistServer:
    def __init__(self, binary: str, data_dir: Path):
        self.binary = binary
        self.data_dir = data_dir
        self.port = free_port()
        self.proc = None

    def start(self) -> None:
        env = os.environ.copy()
        env["KVIST_CACHE_MB"] = "1024"
        self.proc = subprocess.Popen(
            [self.binary, "--data-dir", str(self.data_dir), "--listen", f"127.0.0.1:{self.port}", "--no-password"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        wait_pg_ready(self.port)

    def connect(self):
        conn = psycopg2.connect(host="127.0.0.1", port=self.port, user="postgres", dbname="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '60s'")
        return conn

    def mem_pid(self, conn) -> int:
        return self.proc.pid

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc = None


class PgServer:
    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.port = free_port()

    def init(self) -> None:
        subprocess.check_call(
            ["initdb", "-D", str(self.data_dir), "-U", "postgres", "--auth=trust", "--no-locale", "-E", "UTF8"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with (self.data_dir / "postgresql.conf").open("a") as f:
            f.write("\nlisten_addresses = '127.0.0.1'\n")
            f.write("shared_buffers = '512MB'\n")
            f.write("work_mem = '64MB'\n")
            f.write("maintenance_work_mem = '256MB'\n")
            f.write("synchronous_commit = on\n")
            f.write("autovacuum = off\n")

    def start(self) -> None:
        opts = f"-p {self.port} -k /var/run/postgresql"
        subprocess.check_call(
            ["pg_ctl", "-D", str(self.data_dir), "-l", str(self.data_dir / "pg.log"), "-o", opts, "start"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_pg_ready(self.port)

    def connect(self):
        conn = psycopg2.connect(host="127.0.0.1", port=self.port, user="postgres", dbname="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '60s'")
        return conn

    def mem_pid(self, conn) -> int:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_backend_pid()")
            return cur.fetchone()[0]

    def stop(self) -> None:
        subprocess.call(
            ["pg_ctl", "-D", str(self.data_dir), "-m", "fast", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


SETUP_SQL = """
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');

CREATE FUNCTION f_add_loop(n int) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE s bigint := 0; i int;
BEGIN FOR i IN 1..n LOOP s := s + i; END LOOP; RETURN s; END; $$;

CREATE FUNCTION f_var_loop(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE s int := 0; i int;
BEGIN FOR i IN 1..n LOOP s := i; END LOOP; RETURN s; END; $$;

CREATE FUNCTION f_null_loop(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE i int;
BEGIN FOR i IN 1..n LOOP NULL; END LOOP; RETURN n; END; $$;

CREATE FUNCTION f_if_while(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE i int := 0; s int := 0;
BEGIN
    WHILE i < n LOOP
        IF i % 2 = 0 THEN s := s + 1; END IF;
        i := i + 1;
    END LOOP;
    RETURN s;
END; $$;

CREATE FUNCTION f_str_build(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE s text := ''; i int;
BEGIN FOR i IN 1..n LOOP s := s || 'ab'; END LOOP; RETURN length(s); END; $$;

CREATE FUNCTION f_jsonb(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE j jsonb := '{"a":{"b":"hello"},"k":42}'::jsonb; i int; c int := 0; v text;
BEGIN
    FOR i IN 1..n LOOP
        v := j->'a'->>'b';
        IF v = 'hello' THEN c := c + 1; END IF;
    END LOOP;
    RETURN c;
END; $$;

CREATE FUNCTION f_array(n int) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE a int[] := ARRAY[1,2,3,4,5,6,7,8,9,10]; i int; s bigint := 0;
BEGIN FOR i IN 1..n LOOP s := s + a[(i % 10) + 1]; END LOOP; RETURN s; END; $$;

CREATE FUNCTION f_raise_debug(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE i int;
BEGIN FOR i IN 1..n LOOP RAISE DEBUG 'iter=% next=%', i, i + 1; END LOOP; RETURN n; END; $$;

CREATE FUNCTION f_small(x int) RETURNS int LANGUAGE plpgsql AS $$
BEGIN RETURN x * 2 + 1; END; $$;

CREATE FUNCTION f_volatile(n int) RETURNS double precision LANGUAGE plpgsql AS $$
DECLARE r double precision := 0; i int;
BEGIN FOR i IN 1..n LOOP r := random(); END LOOP; RETURN r; END; $$;

CREATE TABLE small_kv(id int primary key, val int);
INSERT INTO small_kv SELECT i, i * 3 FROM generate_series(1, 100) i;

CREATE FUNCTION f_subquery(n int) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE s bigint := 0; i int;
BEGIN
    FOR i IN 1..n LOOP
        s := s + (SELECT val FROM small_kv WHERE id = (i % 100) + 1);
    END LOOP;
    RETURN s;
END; $$;

CREATE FUNCTION f_sql_stmt(n int) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE s bigint := 0; v int; i int;
BEGIN
    FOR i IN 1..n LOOP
        SELECT val INTO v FROM small_kv WHERE id = (i % 100) + 1;
        s := s + v;
    END LOOP;
    RETURN s;
END; $$;

CREATE TABLE t_json(id int primary key, doc jsonb);
INSERT INTO t_json
SELECT i, jsonb_build_object('a', jsonb_build_object('b', CASE WHEN i % 2 = 0 THEN 'hello' ELSE 'world' END), 'k', i % 100)
FROM generate_series(1, 100000) i;

CREATE TABLE t_plain(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_bef_now(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_bef_calc(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_aft_audit(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_audit_log(row_id int, op text, total int);

CREATE TABLE t_lay_0(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_lay_1(id int primary key, note text, extra bigint, price int, qty int, total int, updated_at timestamptz);
CREATE TABLE t_lay_2(id int primary key, flag bool, price int, total int, qty int, updated_at timestamptz);
CREATE TABLE t_lay_3(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_lay_4(id int primary key, note text, extra bigint, price int, qty int, total int, updated_at timestamptz);
CREATE TABLE t_lay_5(id int primary key, flag bool, price int, total int, qty int, updated_at timestamptz);
CREATE TABLE t_lay_6(id int primary key, qty int, price int, total int, updated_at timestamptz);
CREATE TABLE t_lay_7(id int primary key, note text, extra bigint, price int, qty int, total int, updated_at timestamptz);

CREATE FUNCTION trg_set_now() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at := now(); RETURN NEW; END; $$;
CREATE TRIGGER tr_now BEFORE INSERT OR UPDATE ON t_bef_now FOR EACH ROW EXECUTE FUNCTION trg_set_now();

CREATE FUNCTION trg_calc() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.total := NEW.qty * NEW.price; NEW.updated_at := now(); RETURN NEW; END; $$;
CREATE TRIGGER tr_calc BEFORE INSERT OR UPDATE ON t_bef_calc FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_0 BEFORE INSERT OR UPDATE ON t_lay_0 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_1 BEFORE INSERT OR UPDATE ON t_lay_1 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_2 BEFORE INSERT OR UPDATE ON t_lay_2 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_3 BEFORE INSERT OR UPDATE ON t_lay_3 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_4 BEFORE INSERT OR UPDATE ON t_lay_4 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_5 BEFORE INSERT OR UPDATE ON t_lay_5 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_6 BEFORE INSERT OR UPDATE ON t_lay_6 FOR EACH ROW EXECUTE FUNCTION trg_calc();
CREATE TRIGGER tr_lay_7 BEFORE INSERT OR UPDATE ON t_lay_7 FOR EACH ROW EXECUTE FUNCTION trg_calc();

CREATE FUNCTION trg_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE delta int;
BEGIN
    IF TG_OP = 'INSERT' THEN delta := NEW.qty * NEW.price;
    ELSE delta := (NEW.qty - OLD.qty) * NEW.price;
    END IF;
    INSERT INTO t_audit_log(row_id, op, total) VALUES (NEW.id, TG_OP, delta);
    RETURN NULL;
END; $$;
CREATE TRIGGER tr_audit AFTER INSERT OR UPDATE ON t_aft_audit FOR EACH ROW EXECUTE FUNCTION trg_audit();

CREATE FUNCTION f_dyn_rec(kind int, n int) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE r record; s bigint := 0; i int;
BEGIN
    IF kind = 0 THEN
        SELECT 3 AS a, 7 AS b INTO r;
    ELSIF kind = 1 THEN
        SELECT 'x'::text AS pad, 3 AS a, 7 AS b INTO r;
    ELSE
        SELECT true AS flag, 'y'::text AS pad, 7 AS b, 3 AS a INTO r;
    END IF;
    FOR i IN 1..n LOOP
        s := s + r.a + r.b;
    END LOOP;
    RETURN s;
END; $$;
"""


def setup_db(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(SETUP_SQL)


def run_one_shot_round(conn, prefix: str) -> tuple[float, float]:
    """Create 100 small functions and 20 branchy functions, then time calling each ONCE."""
    with conn.cursor() as cur:
        ddls = [
            f"CREATE FUNCTION {prefix}_s_{k}(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN x * 2 + {k}; END; $$;"
            for k in range(100)
        ]
        cur.execute("\n".join(ddls))
        branches = "\n".join(
            f"ELSIF x = {b} THEN RETURN x + {b} * 3;" for b in range(1, 30)
        )
        branchy_ddls = [
            f"CREATE FUNCTION {prefix}_b_{k}(x int) RETURNS int LANGUAGE plpgsql AS $$ "
            f"BEGIN IF x = 0 THEN RETURN {k}; {branches} ELSE RETURN x + 1; END IF; END; $$;"
            for k in range(20)
        ]
        cur.execute("\n".join(branchy_ddls))

        t0 = time.perf_counter()
        for k in range(100):
            cur.execute(f"SELECT {prefix}_s_{k}({k})")
            cur.fetchone()
        small_ms = (time.perf_counter() - t0) * 1000.0

        t0 = time.perf_counter()
        for k in range(20):
            cur.execute(f"SELECT {prefix}_b_{k}(0)")
            cur.fetchone()
        branchy_ms = (time.perf_counter() - t0) * 1000.0
    return small_ms, branchy_ms


def run_concurrent_fn(srv, n_clients: int, sql_for_client) -> float:
    conns = [srv.connect() for _ in range(n_clients)]
    barrier = threading.Barrier(n_clients)
    errs = []

    def worker(idx, c):
        try:
            sqls = sql_for_client(idx)
            with c.cursor() as cur:
                barrier.wait()
                for sql in sqls:
                    cur.execute(sql)
                    if cur.description is not None:
                        cur.fetchall()
        except Exception as e:
            errs.append(e)

    threads = [threading.Thread(target=worker, args=(i, c)) for i, c in enumerate(conns)]
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = (time.perf_counter() - t0) * 1000.0
    for c in conns:
        c.close()
    if errs:
        raise errs[0]
    return elapsed


def measure_engine(srv, round_idx: int) -> tuple[dict[str, float], dict[str, str]]:
    conn = srv.connect()
    times: dict[str, float] = {}
    answers: dict[str, str] = {}
    try:
        with conn.cursor() as cur:
            def timed(label: str, sql: str, prep: str | None = None, fetch: bool = True):
                if prep:
                    cur.execute(prep)
                t0 = time.perf_counter()
                cur.execute(sql)
                val = cur.fetchall() if fetch else None
                times[label] = (time.perf_counter() - t0) * 1000.0
                if val is not None and label not in ("volatile_10k",):
                    answers[label] = str(val)

            # Loops
            timed("add_loop_100k", "SELECT f_add_loop(100000)")
            timed("var_loop_100k", "SELECT f_var_loop(100000)")
            timed("null_loop_100k", "SELECT f_null_loop(100000)")
            timed("if_while_50k", "SELECT f_if_while(50000)")
            timed("str_build_10k", "SELECT f_str_build(10000)")
            timed("jsonb_50k", "SELECT f_jsonb(50000)")
            timed("array_50k", "SELECT f_array(50000)")
            cur.execute("SET client_min_messages = warning")
            timed("raise_debug_20k", "SELECT f_raise_debug(20000)")
            cur.execute("SET client_min_messages = notice")

            # Function called per row in SELECT + small table guards
            timed("select_small_10k", "SELECT sum(f_small(i)) FROM generate_series(1, 10000) i")
            t0 = time.perf_counter()
            for _ in range(200):
                cur.execute("SELECT f_small(id) FROM small_kv WHERE id = 1")
                v1 = cur.fetchall()
            times["small_1row_key_x200"] = (time.perf_counter() - t0) * 1000.0
            answers["small_1row_key_x200"] = str(v1)
            t0 = time.perf_counter()
            for _ in range(200):
                cur.execute("SELECT f_small(id) FROM small_kv WHERE id = -1")
                v0 = cur.fetchall()
            times["small_no_match_x200"] = (time.perf_counter() - t0) * 1000.0
            answers["small_no_match_x200"] = str(v0)
            timed("small_all_match", "SELECT sum(f_small(id)) FROM small_kv")

            # Functions with volatile / SQL inside (guard)
            timed("volatile_10k", "SELECT f_volatile(10000)")
            timed("subquery_2k", "SELECT f_subquery(2000)")
            timed("sql_stmt_2k", "SELECT f_sql_stmt(2000)")

            # Short functions called once (guard, bar <= 2%)
            sm_ms, br_ms = run_one_shot_round(conn, f"os_r{round_idx}")
            times["oneshot_100_small"] = sm_ms
            times["oneshot_20_branchy"] = br_ms

            # Plain SQL without PL/pgSQL (guard: eval_json_get & enum casts)
            timed("plain_json_100k", "SELECT count(*), sum((doc->>'k')::int) FROM t_json WHERE doc->'a'->>'b' = 'hello'")
            timed(
                "plain_enum_cast_100k",
                "SELECT count(*) FROM generate_series(1, 100000) i "
                "WHERE (CASE i % 3 WHEN 0 THEN 'sad' WHEN 1 THEN 'ok' ELSE 'happy' END)::mood = 'happy'::mood",
            )

            # 1-row INSERT with triggers (x100 single-row statements for stable timing)
            for label, tbl, extra_trunc in [
                ("ins_1row_plain_x100", "t_plain", ""),
                ("ins_1row_bef_now_x100", "t_bef_now", ""),
                ("ins_1row_bef_calc_x100", "t_bef_calc", ""),
                ("ins_1row_aft_audit_x100", "t_aft_audit", "TRUNCATE t_audit_log;"),
            ]:
                cur.execute(f"TRUNCATE {tbl}; {extra_trunc}")
                t0 = time.perf_counter()
                for k in range(1, 101):
                    cur.execute(f"INSERT INTO {tbl} VALUES ({k}, 3, 7, 0, NULL)")
                times[label] = (time.perf_counter() - t0) * 1000.0

            # 10k-row INSERT & UPDATE with triggers
            timed("ins_10k_plain", "INSERT INTO t_plain SELECT i, i % 10, i % 100, 0, NULL FROM generate_series(1, 10000) i", "TRUNCATE t_plain", False)
            timed("upd_10k_plain", "UPDATE t_plain SET qty = qty + 1", None, False)
            timed("ins_10k_bef_now", "INSERT INTO t_bef_now SELECT i, i % 10, i % 100, 0, NULL FROM generate_series(1, 10000) i", "TRUNCATE t_bef_now", False)
            timed("upd_10k_bef_now", "UPDATE t_bef_now SET qty = qty + 1", None, False)
            timed("ins_10k_bef_calc", "INSERT INTO t_bef_calc SELECT i, i % 10, i % 100, 0, NULL FROM generate_series(1, 10000) i", "TRUNCATE t_bef_calc", False)
            timed("upd_10k_bef_calc", "UPDATE t_bef_calc SET qty = qty + 1", None, False)
            timed("ins_10k_aft_audit", "INSERT INTO t_aft_audit SELECT i, i % 10, i % 100, 0, NULL FROM generate_series(1, 10000) i", "TRUNCATE t_aft_audit; TRUNCATE t_audit_log", False)
            timed("upd_10k_aft_audit", "UPDATE t_aft_audit SET qty = qty + 1", "TRUNCATE t_audit_log", False)

            # Same trigger on two tables with different column layouts (5k + 5k)
            cur.execute("TRUNCATE t_lay_0; TRUNCATE t_lay_1")
            t0 = time.perf_counter()
            cur.execute("INSERT INTO t_lay_0 SELECT i, i % 10, i % 100, 0, NULL FROM generate_series(1, 5000) i")
            cur.execute("INSERT INTO t_lay_1 SELECT i, 'n', i::bigint, i % 100, i % 10, 0, NULL FROM generate_series(1, 5000) i")
            times["ins_10k_2layouts"] = (time.perf_counter() - t0) * 1000.0
            cur.execute("SELECT sum(total) FROM t_lay_0")
            sa = cur.fetchone()[0]
            cur.execute("SELECT sum(total) FROM t_lay_1")
            sb = cur.fetchone()[0]
            answers["ins_10k_2layouts"] = f"{sa},{sb}"

        # 1c and 8c: loop and latest_dynamic Mutex contention with changing record types
        times["conc_1c_loop_20k"] = run_concurrent_fn(srv, 1, lambda _: ["SELECT f_add_loop(20000)"])
        times["conc_8c_loop_20k"] = run_concurrent_fn(srv, 8, lambda _: ["SELECT f_add_loop(20000)"])
        times["conc_1c_dyn_rec"] = run_concurrent_fn(
            srv, 1, lambda i: [f"SELECT f_dyn_rec({(i + step) % 3}, 10000)" for step in range(3)]
        )
        times["conc_8c_dyn_rec"] = run_concurrent_fn(
            srv, 8, lambda i: [f"SELECT f_dyn_rec({(i + step) % 3}, 10000)" for step in range(3)]
        )

        # 1c vs 8c concurrent trigger on 8 tables (3 layouts) sharing trg_calc (hits latest_dynamic Mutex)
        trunc_lays = "; ".join(f"TRUNCATE t_lay_{k}" for k in range(8))
        def trig_sql(idx: int) -> list[str]:
            if idx % 3 == 0:
                return [f"INSERT INTO t_lay_{idx} SELECT i, i%10, i%100, 0, NULL FROM generate_series(1, 1000) i"]
            elif idx % 3 == 1:
                return [f"INSERT INTO t_lay_{idx} SELECT i, 'n', i::bigint, i%100, i%10, 0, NULL FROM generate_series(1, 1000) i"]
            else:
                return [f"INSERT INTO t_lay_{idx} SELECT i, true, i%100, 0, i%10, NULL FROM generate_series(1, 1000) i"]

        with conn.cursor() as cur:
            cur.execute(trunc_lays)
        times["conc_1c_dyn_trig"] = run_concurrent_fn(srv, 1, trig_sql)
        with conn.cursor() as cur:
            cur.execute(trunc_lays)
        times["conc_8c_dyn_trig"] = run_concurrent_fn(srv, 8, trig_sql)
    finally:
        conn.close()
    return times, answers


def measure_str_100k_rss(srv) -> dict[str, float]:
    """Run s := s || 'ab' 100,000 times on a fresh server start and report ms + RSS/HWM MB."""
    conn = srv.connect()
    try:
        pid = srv.mem_pid(conn)
        before = read_proc_mem_kb(pid)
        t0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("SELECT f_str_build(100000)")
            length = cur.fetchone()[0]
        ms = (time.perf_counter() - t0) * 1000.0
        after = read_proc_mem_kb(pid)
        assert length == 200000, f"unexpected length {length}"
        return {
            "str_build_100k_ms": round(ms, 3),
            "rss_before_mb": round(before.get("VmRSS", 0) / 1024.0, 2),
            "rss_after_mb": round(after.get("VmRSS", 0) / 1024.0, 2),
            "hwm_after_mb": round(after.get("VmHWM", 0) / 1024.0, 2),
        }
    finally:
        conn.close()


def main() -> None:
    rounds = 5
    kv_dirs = {name: WORK_DIR / f"kv_{name}" for name in ("main69", "plpg2")}
    pg_dir = WORK_DIR / "pg18"
    all_samples: dict[str, dict[str, list[float]]] = {"main69": {}, "plpg2": {}, "pg18": {}}
    ref_answers: dict[str, dict[str, str]] = {}
    rss_report: dict[str, dict[str, float]] = {}

    try:
        for name in ("main69", "plpg2"):
            srv = KvistServer(KV_BINS[name], kv_dirs[name])
            srv.start()
            try:
                conn = srv.connect()
                setup_db(conn)
                conn.close()
            finally:
                srv.stop()

        pg = PgServer(pg_dir)
        pg.init()
        pg.start()
        try:
            conn = pg.connect()
            setup_db(conn)
            conn.close()
        finally:
            pg.stop()

        # Interleaved rounds: main69, plpg, pg18 alternating order.
        for r in range(rounds):
            order = ["main69", "plpg2", "pg18"] if r % 2 == 0 else ["plpg2", "main69", "pg18"]
            for eng in order:
                srv = PgServer(pg_dir) if eng == "pg18" else KvistServer(KV_BINS[eng], kv_dirs[eng])
                srv.start()
                try:
                    if r == 0:
                        c = srv.connect()
                        with c.cursor() as cur:
                            cur.execute("SELECT f_add_loop(1000)")
                        c.close()
                    t, ans = measure_engine(srv, r)
                    for k, v in t.items():
                        all_samples[eng].setdefault(k, []).append(v)
                    if eng not in ref_answers:
                        ref_answers[eng] = ans
                finally:
                    srv.stop()
            log(f"completed round {r + 1}/{rounds}")

        # Fresh server start for each engine to measure RSS/HWM of s := s || 'ab' 100k times.
        for eng in ("main69", "plpg2", "pg18"):
            srv = PgServer(pg_dir) if eng == "pg18" else KvistServer(KV_BINS[eng], kv_dirs[eng])
            srv.start()
            try:
                rss_report[eng] = measure_str_100k_rss(srv)
            finally:
                srv.stop()

        # Verify exact result parity across main69, plpg, and pg18.
        for k, expected in ref_answers["pg18"].items():
            assert ref_answers["plpg2"][k] == expected, f"mismatch on {k}: plpg={ref_answers['plpg'][k]} pg18={expected}"
            assert ref_answers["main69"][k] == expected, f"mismatch on {k}: main69={ref_answers['main69'][k]} pg18={expected}"

        medians = {
            eng: {k: round(statistics.median(vs), 3) for k, vs in cases.items()}
            for eng, cases in all_samples.items()
        }
        (OUT_DIR / "results.json").write_text(
            json.dumps({"medians": medians, "samples": all_samples, "rss_100k": rss_report}, indent=2)
        )

        log(f"\n{'case':24s} {'main_ms':>10s} {'pr_ms':>10s} {'pg18_ms':>10s} {'speedup':>9s}")
        for k in medians["main69"]:
            m, p, g = medians["main69"][k], medians["plpg2"][k], medians["pg18"][k]
            sp = m / p if p > 0 else 0.0
            log(f"{k:24s} {m:10.3f} {p:10.3f} {g:10.3f} {sp:8.2f}x")
        log("\nstr_build 100k RSS:")
        for eng, info in rss_report.items():
            log(f"  {eng:8s} {info}")
    finally:
        shutil.rmtree(WORK_DIR, ignore_errors=True)


if __name__ == "__main__":
    main()
