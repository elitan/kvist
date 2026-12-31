#!/usr/bin/env python3
"""Interleaved Linux benchmark for PR #474 (UNION LIMIT) and PR #481 (RIGHT JOIN) vs main and PG 18."""

import concurrent.futures
import json
import os
import signal
import socket
import statistics
import struct
import subprocess
import sys
import time
from pathlib import Path

WORK = Path(sys.argv[1])
OUT = Path(sys.argv[2])

PG_PORT = 55432
KV_PORT = 55433


class PgError(RuntimeError):
    pass


class PgConn:
    """Minimal PostgreSQL v3 wire protocol client (stdlib only, zero subprocess overhead)."""

    def __init__(self, host: str, port: int, user: str = "postgres", database: str = "postgres"):
        self.sock = socket.create_connection((host, port), timeout=30.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self._startup(user, database)

    def close(self):
        try:
            self.sock.sendall(b"X\x00\x00\x00\x04")
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def _recv_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed by server")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_msg(self):
        hdr = self._recv_exact(5)
        tag = chr(hdr[0])
        length = struct.unpack("!I", hdr[1:5])[0]
        payload = self._recv_exact(length - 4) if length > 4 else b""
        return tag, payload

    def _parse_error(self, payload: bytes) -> str:
        parts = {}
        i = 0
        while i < len(payload) and payload[i] != 0:
            code = chr(payload[i])
            j = payload.index(0, i + 1)
            parts[code] = payload[i + 1 : j].decode("utf-8", errors="replace")
            i = j + 1
        return f"{parts.get('C', '?')}: {parts.get('M', '')}"

    def _startup(self, user: str, database: str):
        params = f"user\x00{user}\x00database\x00{database}\x00\x00".encode("utf-8")
        body = struct.pack("!I", 196608) + params
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        err = None
        while True:
            tag, payload = self._read_msg()
            if tag == "R":
                auth = struct.unpack("!I", payload[:4])[0]
                if auth != 0:
                    raise PgError(f"unsupported auth type {auth}")
            elif tag == "E":
                err = self._parse_error(payload)
            elif tag == "Z":
                if err:
                    raise PgError(err)
                return

    def query(self, sql: str):
        data = sql.encode("utf-8") + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
        rows = []
        err = None
        while True:
            tag, payload = self._read_msg()
            if tag == "D":
                ncols = struct.unpack("!H", payload[:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    flen = struct.unpack("!i", payload[pos : pos + 4])[0]
                    pos += 4
                    if flen < 0:
                        row.append(None)
                    else:
                        row.append(payload[pos : pos + flen].decode("utf-8", errors="replace"))
                        pos += flen
                rows.append(row)
            elif tag == "E":
                err = self._parse_error(payload)
            elif tag == "Z":
                if err:
                    raise PgError(err)
                return rows

    def prepare(self, name: str, sql: str, param_oids=()):
        b_name = name.encode("utf-8") + b"\x00"
        b_sql = sql.encode("utf-8") + b"\x00"
        body = b_name + b_sql + struct.pack("!H", len(param_oids))
        for oid in param_oids:
            body += struct.pack("!I", oid)
        self.sock.sendall(
            b"P" + struct.pack("!I", len(body) + 4) + body + b"S\x00\x00\x00\x04"
        )
        err = None
        while True:
            tag, payload = self._read_msg()
            if tag == "E":
                err = self._parse_error(payload)
            elif tag == "Z":
                if err:
                    raise PgError(err)
                return

    def exec_prepared(self, name: str, params=()):
        # Bind unnamed portal -> statement `name`
        b_stmt = name.encode("utf-8") + b"\x00"
        bind = b"\x00" + b_stmt + struct.pack("!H", 0) + struct.pack("!H", len(params))
        for p in params:
            if p is None:
                bind += struct.pack("!i", -1)
            else:
                pb = str(p).encode("utf-8")
                bind += struct.pack("!i", len(pb)) + pb
        bind += struct.pack("!H", 0)  # all text results
        execute = b"\x00" + struct.pack("!I", 0)  # max_rows = 0
        self.sock.sendall(
            b"B"
            + struct.pack("!I", len(bind) + 4)
            + bind
            + b"E"
            + struct.pack("!I", len(execute) + 4)
            + execute
            + b"S\x00\x00\x00\x04"
        )
        rows = []
        err = None
        while True:
            tag, payload = self._read_msg()
            if tag == "D":
                ncols = struct.unpack("!H", payload[:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    flen = struct.unpack("!i", payload[pos : pos + 4])[0]
                    pos += 4
                    if flen < 0:
                        row.append(None)
                    else:
                        row.append(payload[pos : pos + flen].decode("utf-8", errors="replace"))
                        pos += flen
                rows.append(row)
            elif tag == "E":
                err = self._parse_error(payload)
            elif tag == "Z":
                if err:
                    raise PgError(err)
                return rows


def wait_port(port: int, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = PgConn("127.0.0.1", port)
            c.query("SELECT 1")
            c.close()
            return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"server on port {port} did not become ready")


def proc_rss_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    kb = int(line.split()[1])
                    return kb / 1024.0
    except OSError:
        pass
    return 0.0


def proc_hwm_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    kb = int(line.split()[1])
                    return kb / 1024.0
    except OSError:
        pass
    return 0.0


def load_dataset(port: int, label: str):
    t0 = time.monotonic()
    c = PgConn("127.0.0.1", port)
    c.query("SET statement_timeout = '300s'")
    ddl = [
        """CREATE TABLE accounts (
            id INT PRIMARY KEY,
            name TEXT NOT NULL
        )""",
        """CREATE TABLE users (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            email TEXT NOT NULL,
            role TEXT NOT NULL
        )""",
        """CREATE TABLE orders (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            user_id INT NOT NULL,
            total_cents INT NOT NULL,
            status TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )""",
        """CREATE TABLE events (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            user_id INT NOT NULL,
            kind TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )""",
        """CREATE VIEW activity_feed AS
            SELECT id, account_id, created_at, 'order'::text AS kind FROM orders
            UNION ALL
            SELECT id, account_id, created_at, kind FROM events""",
    ]
    for s in ddl:
        c.query(s)

    # Small tables: 10, 100, 1000 rows each (pairs a & b)
    for n in (10, 100, 1000):
        for suffix in ("a", "b"):
            tbl = f"s{n}_{suffix}"
            c.query(
                f"CREATE TABLE {tbl} (id INT PRIMARY KEY, k INT NOT NULL, ts INT NOT NULL, v TEXT NOT NULL)"
            )
            offset = 0 if suffix == "a" else 1
            c.query(
                f"INSERT INTO {tbl} SELECT i, ((i * 7) % {n}) + 1, i * 2 + {offset}, 'row-' || i FROM generate_series(1, {n}) i"
            )
            c.query(f"CREATE INDEX idx_{tbl}_k ON {tbl} (k)")
            c.query(f"CREATE INDEX idx_{tbl}_ts ON {tbl} (ts DESC, id DESC)")

    # Large tables: 1k accounts, 100k users, 1M orders, 1M events
    c.query("INSERT INTO accounts SELECT i, 'acct-' || i FROM generate_series(1, 1000) i")
    c.query(
        """INSERT INTO users
           SELECT i,
                  CASE WHEN i % 10 < 3 THEN 1 ELSE ((i * 13) % 999) + 2 END,
                  'user-' || i,
                  CASE WHEN i % 20 = 0 THEN 'admin' ELSE 'member' END
           FROM generate_series(1, 100000) i"""
    )
    # Insert orders & events in 100k batches to keep memory low
    for start in range(1, 1000001, 100000):
        end = start + 99999
        c.query(
            f"""INSERT INTO orders
                SELECT i,
                       CASE WHEN i % 10 < 3 THEN 1 ELSE ((i * 17) % 999) + 2 END,
                       ((i * 31) % 95000) + 1,
                       ((i * 97) % 50000) + 100,
                       CASE WHEN i % 10 = 0 THEN 'refunded' ELSE 'paid' END,
                       TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i * INTERVAL '30 seconds')
                FROM generate_series({start}, {end}) i"""
        )
        c.query(
            f"""INSERT INTO events
                SELECT i,
                       CASE WHEN i % 10 < 3 THEN 1 ELSE ((i * 19) % 999) + 2 END,
                       ((i * 29) % 95000) + 1,
                       CASE WHEN i % 5 = 0 THEN 'alert' ELSE 'click' END,
                       TIMESTAMPTZ '2026-01-01 00:00:15+00' + (i * INTERVAL '30 seconds')
                FROM generate_series({start}, {end}) i"""
        )

    indexes = [
        "CREATE INDEX idx_users_acct ON users (account_id)",
        "CREATE INDEX idx_orders_user ON orders (user_id)",
        "CREATE INDEX idx_orders_ts ON orders (created_at DESC, id DESC)",
        "CREATE INDEX idx_orders_acct_ts ON orders (account_id, created_at DESC, id DESC)",
        "CREATE INDEX idx_events_ts ON events (created_at DESC, id DESC)",
        "CREATE INDEX idx_events_acct_ts ON events (account_id, created_at DESC, id DESC)",
    ]
    for idx in indexes:
        c.query(idx)

    for tbl in (
        "accounts",
        "users",
        "orders",
        "events",
        "s10_a",
        "s10_b",
        "s100_a",
        "s100_b",
        "s1000_a",
        "s1000_b",
    ):
        c.query(f"ANALYZE {tbl}")
    c.close()
    print(f"[{label}] loaded dataset in {time.monotonic() - t0:.1f}s", flush=True)


def start_pg(pg_data: Path):
    if not (pg_data / "PG_VERSION").exists():
        subprocess.run(
            ["initdb", "-D", str(pg_data), "-U", "postgres", "--auth=trust", "--no-locale", "-E", "UTF8"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with open(pg_data / "postgresql.conf", "a", encoding="utf-8") as f:
            f.write(
                f"\nlisten_addresses = '127.0.0.1'\n"
                f"port = {PG_PORT}\n"
                f"unix_socket_directories = '/tmp'\n"
                f"shared_buffers = '1GB'\n"
                f"work_mem = '64MB'\n"
                f"max_connections = 32\n"
                f"fsync = off\n"
                f"synchronous_commit = off\n"
            )
    subprocess.run(
        ["pg_ctl", "-D", str(pg_data), "-l", str(WORK / "pg.log"), "-w", "start"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    wait_port(PG_PORT)
    pid = int((pg_data / "postmaster.pid").read_text().splitlines()[0].strip())
    return pid


def stop_pg(pg_data: Path):
    subprocess.run(
        ["pg_ctl", "-D", str(pg_data), "-m", "fast", "-w", "stop"],
        check=True,
        stdout=subprocess.DEVNULL,
    )


def start_kv(name: str, kv_data: Path):
    env = os.environ.copy()
    env["KVIST_CACHE_MB"] = "1024"
    log_f = open(WORK / f"kv_{name}.log", "ab")
    proc = subprocess.Popen(
        [
            f"bin/{name}/kvistdb",
            "--data-dir",
            str(kv_data),
            "--listen",
            f"127.0.0.1:{KV_PORT}",
            "--no-password",
        ],
        env=env,
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )
    wait_port(KV_PORT)
    return proc, log_f


def stop_kv(proc: subprocess.Popen, log_f):
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    log_f.close()


# (name, group, sql, params, deterministic_order, concurrency_clients)
QUERIES = [
    # --- PR 1: UNION [ALL] targets ---
    (
        "union_all_1m_lim20",
        "pr1_target",
        "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) LIMIT 20",
        None,
        False,
        (1, 4, 8),
    ),
    (
        "union_all_1m_ord_lim20",
        "pr1_target",
        "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20",
        None,
        True,
        (1, 4, 8),
    ),
    (
        "union_all_1m_ord_off50",
        "pr1_target",
        "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20 OFFSET 50",
        None,
        True,
        (1,),
    ),
    (
        "union_all_view_where_ord_lim20",
        "pr1_target",
        "SELECT * FROM activity_feed WHERE account_id = 42 ORDER BY created_at DESC, id DESC LIMIT 20",
        None,
        True,
        (1, 4, 8),
    ),
    (
        "union_all_subq_ord_lim20",
        "pr1_target",
        "SELECT * FROM (SELECT id, account_id, created_at FROM orders UNION ALL SELECT id, account_id, created_at FROM events) f ORDER BY created_at DESC, id DESC LIMIT 20",
        None,
        True,
        (1,),
    ),
    (
        "union_distinct_1m_ord_lim20",
        "pr1_target",
        "(SELECT id, created_at FROM orders) UNION (SELECT id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20",
        None,
        True,
        (1,),
    ),
    (
        "union_all_nomatch_ord_lim20",
        "pr1_edge",
        "(SELECT id, created_at FROM orders WHERE account_id = -1) UNION ALL (SELECT id, created_at FROM events WHERE account_id = -1) ORDER BY created_at DESC, id DESC LIMIT 20",
        None,
        True,
        (1,),
    ),
    # --- PR 1: Small tables / short UNIONs with LIMIT (planning overhead bar <= 2%) ---
    (
        "union_s10_lim5",
        "pr1_small",
        "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b) LIMIT 5",
        None,
        False,
        (1,),
    ),
    (
        "union_s10_ord_lim5",
        "pr1_small",
        "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b) ORDER BY ts DESC, id DESC LIMIT 5",
        None,
        True,
        (1,),
    ),
    (
        "union_s10_by_key_lim5",
        "pr1_small",
        "(SELECT id, ts FROM s10_a WHERE id = 5) UNION ALL (SELECT id, ts FROM s10_b WHERE id = 5) LIMIT 5",
        None,
        False,
        (1,),
    ),
    (
        "union_s100_lim20",
        "pr1_small",
        "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b) LIMIT 20",
        None,
        False,
        (1,),
    ),
    (
        "union_s100_ord_lim20",
        "pr1_small",
        "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b) ORDER BY ts DESC, id DESC LIMIT 20",
        None,
        True,
        (1, 8),
    ),
    (
        "union_s1000_lim20",
        "pr1_small",
        "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) LIMIT 20",
        None,
        False,
        (1,),
    ),
    (
        "union_s1000_ord_lim20",
        "pr1_small",
        "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) ORDER BY ts DESC, id DESC LIMIT 20",
        None,
        True,
        (1,),
    ),
    # --- PR 1: UNION ALL without LIMIT (regression guard <= 2%) ---
    (
        "union_s10_nolim",
        "pr1_guard",
        "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b)",
        None,
        False,
        (1,),
    ),
    (
        "union_s100_nolim",
        "pr1_guard",
        "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b)",
        None,
        False,
        (1, 8),
    ),
    (
        "union_s1000_nolim",
        "pr1_guard",
        "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b)",
        None,
        False,
        (1,),
    ),
    (
        "union_s1000_ord_nolim",
        "pr1_guard",
        "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) ORDER BY ts DESC, id DESC",
        None,
        True,
        (1,),
    ),
    # --- PR 2: RIGHT JOIN & FULL JOIN targets ---
    (
        "right_join_1m_pk",
        "pr2_target",
        "SELECT o.id, o.total_cents, u.id, u.email FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id = $1 ORDER BY o.id",
        ("50022",),
        True,
        (1, 4, 8),
    ),
    (
        "right_join_1m_pk_star",
        "pr2_target",
        "SELECT * FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id = 50022 ORDER BY o.id",
        None,
        True,
        (1,),
    ),
    (
        "right_join_1m_pk_unmatched",
        "pr2_target",
        "SELECT o.id, u.id, u.email FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id = 99995",
        None,
        True,
        (1,),
    ),
    (
        "right_join_1m_pk_nomatch",
        "pr2_target",
        "SELECT o.id, u.id FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id = -1",
        None,
        True,
        (1,),
    ),
    (
        "right_join_1m_chain_pk",
        "pr2_target",
        "SELECT o.id, u.id, a.name FROM orders o RIGHT JOIN users u ON o.user_id = u.id RIGHT JOIN accounts a ON u.account_id = a.id WHERE a.id = 42 ORDER BY u.id, o.id LIMIT 50",
        None,
        True,
        (1,),
    ),
    (
        "full_join_1m_right_pk",
        "pr2_full",
        "SELECT o.id, o.total_cents, u.id, u.email FROM orders o FULL JOIN users u ON o.user_id = u.id WHERE u.id = 50022 ORDER BY o.id",
        None,
        True,
        (1, 4, 8),
    ),
    (
        "full_join_1m_left_pk",
        "pr2_full",
        "SELECT o.id, o.total_cents, u.id, u.email FROM orders o FULL JOIN users u ON o.user_id = u.id WHERE o.id = 50022",
        None,
        True,
        (1,),
    ),
    # --- PR 2: LEFT JOIN and INNER JOIN guards (bar <= 2%) ---
    (
        "left_join_1m_pk",
        "pr2_guard",
        "SELECT o.id, o.total_cents, u.id, u.email FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.id = $1 ORDER BY o.id",
        ("50022",),
        True,
        (1, 4, 8),
    ),
    (
        "inner_join_1m_pk",
        "pr2_guard",
        "SELECT o.id, o.total_cents, u.id, u.email FROM orders o INNER JOIN users u ON o.user_id = u.id WHERE u.id = $1 ORDER BY o.id",
        ("50022",),
        True,
        (1, 4, 8),
    ),
    (
        "left_join_s100_pk",
        "pr2_guard",
        "SELECT a.id, b.id FROM s100_a a LEFT JOIN s100_b b ON b.k = a.id WHERE a.id = 42 ORDER BY b.id",
        None,
        True,
        (1,),
    ),
    (
        "inner_join_s100_pk",
        "pr2_guard",
        "SELECT a.id, b.id FROM s100_a a INNER JOIN s100_b b ON b.k = a.id WHERE a.id = 42 ORDER BY b.id",
        None,
        True,
        (1,),
    ),
    # --- PR 2: RIGHT JOIN on small tables (10 / 100 / 1000 rows) ---
    (
        "right_join_s10_all",
        "pr2_small",
        "SELECT a.id, b.id FROM s10_a a RIGHT JOIN s10_b b ON a.k = b.id ORDER BY b.id, a.id",
        None,
        True,
        (1,),
    ),
    (
        "right_join_s100_all",
        "pr2_small",
        "SELECT a.id, b.id FROM s100_a a RIGHT JOIN s100_b b ON a.k = b.id ORDER BY b.id, a.id",
        None,
        True,
        (1,),
    ),
    (
        "right_join_s1000_all",
        "pr2_small",
        "SELECT a.id, b.id FROM s1000_a a RIGHT JOIN s1000_b b ON a.k = b.id ORDER BY b.id, a.id",
        None,
        True,
        (1,),
    ),
    (
        "right_join_s100_pk",
        "pr2_small",
        "SELECT a.id, b.id FROM s100_a a RIGHT JOIN s100_b b ON a.k = b.id WHERE b.id = 42 ORDER BY a.id",
        None,
        True,
        (1,),
    ),
    (
        "right_join_s1000_pk",
        "pr2_small",
        "SELECT a.id, b.id FROM s1000_a a RIGHT JOIN s1000_b b ON a.k = b.id WHERE b.id = 42 ORDER BY a.id",
        None,
        True,
        (1,),
    ),
]


def run_single(conn: PgConn, qname: str, sql: str, params):
    if params is not None:
        return conn.exec_prepared(qname, params)
    return conn.query(sql)


def measure_engine(engine: str, port: int, pid: int, results: dict, ref_rows: dict, round_idx: int):
    conn = PgConn("127.0.0.1", port)
    conn.query("SET statement_timeout = '20s'")
    for qname, _grp, sql, params, _det, _concs in QUERIES:
        if params is not None:
            conn.prepare(qname, sql, (23,) * len(params))

    for qname, grp, sql, params, det, concs in QUERIES:
        entry = results.setdefault(qname, {}).setdefault(
            engine,
            {"group": grp, "c1_ms": [], "c4_ms": [], "c8_ms": [], "rss_delta_mb": [], "rss_after_mb": [], "nrows": None},
        )
        # Skip irrelevant slow 1M queries on the OTHER PR binary to save runner time:
        # unionlimit only changes UNION; rightjoin only changes RIGHT/FULL JOIN.
        if engine == "unionl2" and grp in ("pr2_target", "pr2_full"):
            continue
        if engine == "rjoin2" and grp in ("pr1_target", "pr1_edge"):
            continue

        rss_before = proc_rss_mb(pid)
        t0 = time.perf_counter()
        rows = run_single(conn, qname, sql, params)
        first_ms = (time.perf_counter() - t0) * 1000.0
        rss_after = proc_rss_mb(pid)
        entry["rss_delta_mb"].append(round(max(0.0, rss_after - rss_before), 1))
        entry["rss_after_mb"].append(round(rss_after, 1))
        entry["nrows"] = len(rows)

        # Verify correctness against PG 18 reference
        if engine == "pg18" and round_idx == 0:
            ref_rows[qname] = (len(rows), rows[:5] if det else None)
        elif qname in ref_rows:
            ref_n, ref_sample = ref_rows[qname]
            if len(rows) != ref_n:
                raise RuntimeError(f"ROW COUNT MISMATCH on {engine} {qname}: got {len(rows)}, pg18={ref_n}")
            if det and ref_sample is not None:
                got_sample = rows[:5]
                if got_sample != ref_sample:
                    # Compare normalized timestamps if format differs slightly (+00 vs +00:00)
                    norm = lambda rs: [[v.replace("+00:00", "+00") if isinstance(v, str) else v for v in r] for r in rs]
                    if norm(got_sample) != norm(ref_sample):
                        raise RuntimeError(
                            f"VALUE MISMATCH on {engine} {qname}: got {got_sample[:2]}, pg18={ref_sample[:2]}"
                        )

        # 1 warmup done above; measure 3 iters/round if slow (>300ms), else 7 iters/round (2 rounds = 6 or 14 samples)
        iters = 3 if first_ms > 300.0 else 7
        if first_ms <= 300.0:
            # Extra warmup for fast queries
            run_single(conn, qname, sql, params)
        for _ in range(iters):
            t0 = time.perf_counter()
            run_single(conn, qname, sql, params)
            entry["c1_ms"].append((time.perf_counter() - t0) * 1000.0)

        # Concurrent 4c / 8c runs (skip on engines where 1c > 200ms so we never OOM 8x 1.4GB)
        med1 = statistics.median(entry["c1_ms"])
        for ccount in concs:
            if ccount == 1 or med1 > 200.0:
                continue
            key = f"c{ccount}_ms"
            per_client_iters = 5

            def worker(_i):
                wc = PgConn("127.0.0.1", port)
                wc.query("SET statement_timeout = '20s'")
                if params is not None:
                    wc.prepare(qname, sql, (23,) * len(params))
                # Warmup
                run_single(wc, qname, sql, params)
                times = []
                for _ in range(per_client_iters):
                    ts = time.perf_counter()
                    run_single(wc, qname, sql, params)
                    times.append((time.perf_counter() - ts) * 1000.0)
                wc.close()
                return times

            with concurrent.futures.ThreadPoolExecutor(max_workers=ccount) as ex:
                futs = [ex.submit(worker, i) for i in range(ccount)]
                for fut in futs:
                    entry[key].extend(fut.result())

    hwm = proc_hwm_mb(pid)
    conn.close()
    print(f"[round {round_idx+1}] {engine} done (VmHWM={hwm:.1f} MB)", flush=True)
    return hwm


def fmt_ms(samples):
    if not samples:
        return "-"
    v = statistics.median(samples)
    if v >= 100:
        return f"{v:.1f}"
    if v >= 10:
        return f"{v:.2f}"
    return f"{v:.3f}"


def fmt_ratio(base_samples, new_samples):
    if not base_samples or not new_samples:
        return "-"
    b = statistics.median(base_samples)
    n = statistics.median(new_samples)
    if n <= 0:
        return "-"
    if b / n >= 2.0:
        return f"**{b / n:.1f}x**"
    pct = ((n - b) / b) * 100.0
    return f"{pct:+.1f}%"


def main():
    pg_data = WORK / "pg_data"
    kv_data = WORK / "kv_data"

    # Load PG 18 once
    start_pg(pg_data)
    load_dataset(PG_PORT, "pg18")
    stop_pg(pg_data)

    # Load Kvist once using mainnoauto
    proc, lf = start_kv("mainnoauto", kv_data)
    load_dataset(KV_PORT, "kvist")
    stop_kv(proc, lf)

    results = {}
    ref_rows = {}
    hwm_by_engine = {}

    # Interleaved turns across 2 rounds (pg18 first in round 0 to capture exact reference rows)
    schedule = [
        ("pg18", 0),
        ("mainnoauto", 0),
        ("unionl2", 0),
        ("rjoin2", 0),
        ("rjoin2", 1),
        ("unionl2", 1),
        ("mainnoauto", 1),
        ("pg18", 1),
    ]

    for engine, r_idx in schedule:
        if engine == "pg18":
            pid = start_pg(pg_data)
            try:
                hwm = measure_engine("pg18", PG_PORT, pid, results, ref_rows, r_idx)
                hwm_by_engine.setdefault("pg18", []).append(round(hwm, 1))
            finally:
                stop_pg(pg_data)
        else:
            proc, lf = start_kv(engine, kv_data)
            try:
                hwm = measure_engine(engine, KV_PORT, proc.pid, results, ref_rows, r_idx)
                hwm_by_engine.setdefault(engine, []).append(round(hwm, 1))
            finally:
                stop_kv(proc, lf)

    # Save raw JSON
    (OUT / "results.json").write_text(
        json.dumps({"hwm_mb": hwm_by_engine, "queries": results}, indent=2),
        encoding="utf-8",
    )

    # Render markdown tables
    lines = ["# Linux ARM64 Benchmark Results (mainnoauto vs unionlimit vs rightjoin vs PG 18)", ""]
    lines.append(f"Peak VmHWM (MB): {hwm_by_engine}")
    lines.append("")
    lines.append("## PR #474 (`unionlimit`) vs `mainnoauto` vs PostgreSQL 18 (1 client median ms)")
    lines.append("")
    lines.append("| Query | Group | main ms | unionlimit ms | vs main | PG 18 ms | main RSS+ MB | PR RSS+ MB | rows |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for qname, grp, *_ in QUERIES:
        if not grp.startswith("pr1"):
            continue
        q = results[qname]
        m = q.get("mainnoauto", {})
        u = q.get("unionl2", {})
        p = q.get("pg18", {})
        mr = max(m.get("rss_delta_mb", [0.0]))
        ur = max(u.get("rss_delta_mb", [0.0]))
        lines.append(
            f"| `{qname}` | {grp} | {fmt_ms(m.get('c1_ms'))} | {fmt_ms(u.get('c1_ms'))} | "
            f"{fmt_ratio(m.get('c1_ms'), u.get('c1_ms'))} | {fmt_ms(p.get('c1_ms'))} | "
            f"{mr:.1f} | {ur:.1f} | {u.get('nrows', '-')} |"
        )

    lines.append("")
    lines.append("## PR #481 (`rightjoin`) vs `mainnoauto` vs PostgreSQL 18 (1 client median ms)")
    lines.append("")
    lines.append("| Query | Group | main ms | rightjoin ms | vs main | PG 18 ms | main RSS+ MB | PR RSS+ MB | rows |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for qname, grp, *_ in QUERIES:
        if not grp.startswith("pr2"):
            continue
        q = results[qname]
        m = q.get("mainnoauto", {})
        r = q.get("rjoin2", {})
        p = q.get("pg18", {})
        mr = max(m.get("rss_delta_mb", [0.0]))
        rr = max(r.get("rss_delta_mb", [0.0]))
        lines.append(
            f"| `{qname}` | {grp} | {fmt_ms(m.get('c1_ms'))} | {fmt_ms(r.get('c1_ms'))} | "
            f"{fmt_ratio(m.get('c1_ms'), r.get('c1_ms'))} | {fmt_ms(p.get('c1_ms'))} | "
            f"{mr:.1f} | {rr:.1f} | {r.get('nrows', '-')} |"
        )

    lines.append("")
    lines.append("## Concurrency (4c / 8c median ms)")
    lines.append("")
    lines.append("| Query | Engine | 1c ms | 4c ms | 8c ms |")
    lines.append("|---|---|---:|---:|---:|")
    for qname, grp, _sql, _params, _det, concs in QUERIES:
        if len(concs) <= 1:
            continue
        q = results[qname]
        for eng in ("mainnoauto", "unionl2", "rjoin2", "pg18"):
            e = q.get(eng)
            if not e:
                continue
            if not e.get("c4_ms") and not e.get("c8_ms"):
                continue
            lines.append(
                f"| `{qname}` | {eng} | {fmt_ms(e.get('c1_ms'))} | {fmt_ms(e.get('c4_ms'))} | {fmt_ms(e.get('c8_ms'))} |"
            )

    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary, encoding="utf-8")
    print("\n" + summary, flush=True)


if __name__ == "__main__":
    main()
