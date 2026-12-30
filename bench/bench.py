#!/usr/bin/env python3
"""Interleaved Linux ARM64 benchmark for PR #474 (UNION [ALL] + LIMIT) vs main vs PostgreSQL 18."""

import concurrent.futures
import json
import os
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import time
from pathlib import Path

WORK = Path("work")
OUT = Path("out")
PG_PORT = 55432
KV_PORT = 55433


class PgConn:
    def __init__(self, host: str, port: int, user: str = "postgres", db: str = "postgres"):
        self.sock = socket.create_connection((host, port), timeout=120.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self._startup(user, db)

    def _recv_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_msg(self):
        hdr = self._recv_exact(5)
        mtype = chr(hdr[0])
        mlen = struct.unpack("!I", hdr[1:5])[0]
        payload = self._recv_exact(mlen - 4)
        return mtype, payload

    def _startup(self, user: str, db: str):
        body = (
            struct.pack("!I", 196608)
            + b"user\x00" + user.encode() + b"\x00"
            + b"database\x00" + db.encode() + b"\x00\x00"
        )
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        while True:
            t, p = self._read_msg()
            if t == "Z":
                return
            if t == "E":
                raise RuntimeError(f"startup error: {p!r}")

    def query(self, sql: str):
        b = sql.encode("utf-8") + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", len(b) + 4) + b)
        rows = []
        err = None
        while True:
            t, p = self._read_msg()
            if t == "D":
                ncols = struct.unpack("!H", p[:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    flen = struct.unpack("!i", p[pos:pos + 4])[0]
                    pos += 4
                    if flen < 0:
                        row.append(None)
                    else:
                        row.append(p[pos:pos + flen].decode("utf-8", "replace"))
                        pos += flen
                rows.append(row)
            elif t == "E":
                err = p.decode("utf-8", "replace")
            elif t == "Z":
                if err is not None:
                    raise RuntimeError(f"query error ({sql[:80]}): {err}")
                return rows

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except Exception:
            pass
        self.sock.close()


def wait_port(port: int, timeout: float = 60.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = PgConn("127.0.0.1", port)
            c.query("SELECT 1")
            c.close()
            return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} did not become ready")


def proc_mem_mb(pid: int) -> tuple[float, float]:
    rss = hwm = 0.0
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) / 1024.0
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return rss, hwm


def load_dataset(port: int, label: str):
    t0 = time.monotonic()
    c = PgConn("127.0.0.1", port)
    c.query("SET statement_timeout = '300s'")
    for s in [
        """CREATE TABLE orders (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            note TEXT NOT NULL
        )""",
        """CREATE TABLE events (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            kind TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )""",
        """CREATE VIEW activity_feed AS
            SELECT id, account_id, created_at, 'order'::text AS kind FROM orders
            UNION ALL
            SELECT id, account_id, created_at, kind FROM events""",
    ]:
        c.query(s)

    for n in (10, 100, 1000):
        for suffix, offset in (("a", 0), ("b", 1)):
            tbl = f"s{n}_{suffix}"
            c.query(f"CREATE TABLE {tbl} (id INT PRIMARY KEY, k INT NOT NULL, ts INT NOT NULL, v TEXT NOT NULL)")
            c.query(
                f"INSERT INTO {tbl} SELECT i, ((i * 7) % {n}) + 1, i * 2 + {offset}, 'row-' || i FROM generate_series(1, {n}) i"
            )
            c.query(f"CREATE INDEX idx_{tbl}_k ON {tbl} (k)")
            c.query(f"CREATE INDEX idx_{tbl}_ts ON {tbl} (ts DESC, id DESC)")

    # 6k unindexed rows (3k + 3k, no index on sort column v)
    for suffix, offset in (("a", 0), ("b", 1)):
        tbl = f"u3k_{suffix}"
        c.query(f"CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT NOT NULL, note TEXT NOT NULL)")
        c.query(
            f"INSERT INTO {tbl} SELECT i, ((i * 37 + {offset}) % 10000), 'n-' || i FROM generate_series(1, 3000) i"
        )

    for start in range(1, 1000001, 100000):
        end = start + 99999
        c.query(
            f"""INSERT INTO orders
                SELECT i,
                       CASE WHEN i % 10 < 3 THEN 1 ELSE ((i * 17) % 999) + 2 END,
                       TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i * INTERVAL '30 seconds'),
                       'o-' || i
                FROM generate_series({start}, {end}) i"""
        )
        c.query(
            f"""INSERT INTO events
                SELECT i,
                       CASE WHEN i % 10 < 3 THEN 1 ELSE ((i * 19) % 999) + 2 END,
                       CASE WHEN i % 5 = 0 THEN 'alert' ELSE 'click' END,
                       TIMESTAMPTZ '2026-01-01 00:00:15+00' + (i * INTERVAL '30 seconds')
                FROM generate_series({start}, {end}) i"""
        )

    for idx in [
        "CREATE INDEX idx_orders_ts ON orders (created_at DESC, id DESC)",
        "CREATE INDEX idx_orders_acct_ts ON orders (account_id, created_at DESC, id DESC)",
        "CREATE INDEX idx_events_ts ON events (created_at DESC, id DESC)",
        "CREATE INDEX idx_events_acct_ts ON events (account_id, created_at DESC, id DESC)",
    ]:
        c.query(idx)

    for tbl in ("orders", "events", "s10_a", "s10_b", "s100_a", "s100_b", "s1000_a", "s1000_b", "u3k_a", "u3k_b"):
        c.query(f"ANALYZE {tbl}")
    c.close()
    print(f"[{label}] loaded dataset in {time.monotonic() - t0:.1f}s", flush=True)


def start_pg(pg_data: Path):
    if not (pg_data / "PG_VERSION").exists():
        subprocess.run(
            ["initdb", "-D", str(pg_data), "-U", "postgres", "--auth=trust", "--no-locale", "-E", "UTF8"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        with open(pg_data / "postgresql.conf", "a", encoding="utf-8") as f:
            f.write(
                f"\nlisten_addresses = '127.0.0.1'\nport = {PG_PORT}\nunix_socket_directories = '/tmp'\n"
                "shared_buffers = '1GB'\nwork_mem = '64MB'\nmax_connections = 32\nfsync = off\nsynchronous_commit = off\n"
            )
    subprocess.run(["pg_ctl", "-D", str(pg_data), "-l", str(WORK / "pg.log"), "-w", "start"], check=True, stdout=subprocess.DEVNULL)
    wait_port(PG_PORT)
    return int((pg_data / "postmaster.pid").read_text().splitlines()[0].strip())


def stop_pg(pg_data: Path):
    subprocess.run(["pg_ctl", "-D", str(pg_data), "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)


def start_kv(name: str, kv_data: Path):
    env = os.environ.copy()
    env["KVIST_CACHE_MB"] = "1024"
    log_f = open(WORK / f"kv_{name}.log", "ab")
    proc = subprocess.Popen(
        [f"bin/{name}/kvistdb", "--data-dir", str(kv_data), "--listen", f"127.0.0.1:{KV_PORT}", "--no-password"],
        env=env, stdout=log_f, stderr=subprocess.STDOUT,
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


SQL_120_CONST = (
    " UNION ALL ".join(f"SELECT {i} AS id, {i * 3} AS ts" for i in range(1, 121))
    + " ORDER BY ts DESC, id DESC LIMIT 20"
)
SQL_120_S10_ORD = (
    " UNION ALL ".join(f"SELECT id, ts + {i} AS ts FROM s10_a" for i in range(120))
    + " ORDER BY ts DESC, id DESC LIMIT 20"
)
SQL_120_S10_LIM = (
    " UNION ALL ".join(f"SELECT id, ts + {i} AS ts FROM s10_a" for i in range(120))
    + " LIMIT 20"
)

# (name, group, sql, det_order, conc_tuple, fast_rounds_only)
QUERIES = [
    # 1M Wins
    ("union_all_1m_lim20", "target", "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) LIMIT 20", False, (1, 8), False),
    ("union_all_1m_ord_lim20", "target", "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20", True, (1, 8), False),
    ("union_all_1m_ord_off50", "target", "(SELECT id, account_id, created_at FROM orders) UNION ALL (SELECT id, account_id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20 OFFSET 50", True, (1,), False),
    ("union_all_subq_ord_lim20", "target", "SELECT * FROM (SELECT id, account_id, created_at FROM orders UNION ALL SELECT id, account_id, created_at FROM events) f ORDER BY created_at DESC, id DESC LIMIT 20", True, (1,), False),
    ("union_all_view_where_ord_lim20", "target", "SELECT * FROM activity_feed WHERE account_id = 42 ORDER BY created_at DESC, id DESC LIMIT 20", True, (1, 8), False),
    ("union_distinct_1m_ord_lim20", "target", "(SELECT id, created_at FROM orders) UNION (SELECT id, created_at FROM events) ORDER BY created_at DESC, id DESC LIMIT 20", True, (1,), False),
    # Reviewer's 3 slow cases
    ("union_s10_lim5", "tiny", "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b) LIMIT 5", False, (1,), True),
    ("union_s10_ord_lim5", "tiny", "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b) ORDER BY ts DESC, id DESC LIMIT 5", True, (1,), True),
    ("union_s10_by_key_lim5", "tiny", "(SELECT id, ts FROM s10_a WHERE id = 5) UNION ALL (SELECT id, ts FROM s10_b WHERE id = 5) LIMIT 5", False, (1,), True),
    ("union_120_const_ord_lim20", "120_branches", SQL_120_CONST, True, (1,), True),
    ("union_120_s10_ord_lim20", "120_branches", SQL_120_S10_ORD, True, (1,), True),
    ("union_120_s10_lim20", "120_branches", SQL_120_S10_LIM, False, (1,), True),
    ("union_6k_unidx_ord_lim50k", "lim50k_6k", "(SELECT id, v FROM u3k_a) UNION ALL (SELECT id, v FROM u3k_b) ORDER BY v DESC, id DESC LIMIT 50000", True, (1,), True),
    ("union_6k_unidx_lim50k", "lim50k_6k", "(SELECT id, v FROM u3k_a) UNION ALL (SELECT id, v FROM u3k_b) LIMIT 50000", False, (1,), True),
    # Small tables 100/1000
    ("union_s100_lim20", "small", "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b) LIMIT 20", False, (1,), True),
    ("union_s100_ord_lim20", "small", "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b) ORDER BY ts DESC, id DESC LIMIT 20", True, (1, 8), True),
    ("union_s1000_lim20", "small", "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) LIMIT 20", False, (1,), True),
    ("union_s1000_ord_lim20", "small", "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) ORDER BY ts DESC, id DESC LIMIT 20", True, (1,), True),
    # UNION without LIMIT guards
    ("union_s10_nolim", "nolim_guard", "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b)", False, (1,), True),
    ("union_s100_nolim", "nolim_guard", "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b)", False, (1, 8), True),
    ("union_s1000_nolim", "nolim_guard", "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b)", False, (1,), True),
    ("union_s1000_ord_nolim", "nolim_guard", "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) ORDER BY ts DESC, id DESC", True, (1,), True),
    # LIMIT 0
    ("union_s10_ord_lim0", "limit0", "(SELECT id, ts FROM s10_a) UNION ALL (SELECT id, ts FROM s10_b) ORDER BY ts DESC, id DESC LIMIT 0", True, (1,), True),
    ("union_s100_lim0", "limit0", "(SELECT id, ts FROM s100_a) UNION ALL (SELECT id, ts FROM s100_b) LIMIT 0", True, (1,), True),
    ("union_s1000_ord_lim0", "limit0", "(SELECT id, ts FROM s1000_a) UNION ALL (SELECT id, ts FROM s1000_b) ORDER BY ts DESC, id DESC LIMIT 0", True, (1,), True),
    ("union_1m_lim0", "limit0", "(SELECT id, created_at FROM orders) UNION ALL (SELECT id, created_at FROM events) LIMIT 0", True, (1,), False),
    # Edge 0-match
    ("union_all_nomatch_ord_lim20", "edge", "(SELECT id, created_at FROM orders WHERE account_id = -1) UNION ALL (SELECT id, created_at FROM events WHERE account_id = -1) ORDER BY created_at DESC, id DESC LIMIT 20", True, (1,), True),
]


def measure_1c(conn: PgConn, sql: str, pid: int):
    rss0, _ = proc_mem_mb(pid)
    t0 = time.perf_counter()
    rows = conn.query(sql)
    first_ms = (time.perf_counter() - t0) * 1000.0
    rss1, _ = proc_mem_mb(pid)
    if first_ms > 200.0:
        reps = 5
    elif first_ms > 10.0:
        reps = 15
    else:
        for _ in range(5):
            conn.query(sql)
        reps = 41
    samples = []
    for _ in range(reps):
        t0 = time.perf_counter()
        conn.query(sql)
        samples.append((time.perf_counter() - t0) * 1000.0)
    rss2, hwm = proc_mem_mb(pid)
    return samples, rows, max(0.0, max(rss1, rss2) - rss0), hwm


def measure_mc(port: int, sql: str, clients: int, per_client: int = 25):
    def worker(_):
        c = PgConn("127.0.0.1", port)
        c.query("SET statement_timeout = '60s'")
        for _ in range(3):
            c.query(sql)
        out = []
        for _ in range(per_client):
            t0 = time.perf_counter()
            c.query(sql)
            out.append((time.perf_counter() - t0) * 1000.0)
        c.close()
        return out

    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as ex:
        all_s = []
        for res in ex.map(worker, range(clients)):
            all_s.extend(res)
    return all_s


def main():
    WORK.mkdir(exist_ok=True)
    OUT.mkdir(exist_ok=True)
    print("=== Versions ===", flush=True)
    print(subprocess.check_output(["postgres", "--version"], text=True).strip(), flush=True)
    for eng in ("mainnoauto", "unionl2"):
        sha = Path(f"bin/{eng}/sha").read_text().strip() if Path(f"bin/{eng}/sha").exists() else "?"
        print(f"{eng}: {sha}", flush=True)

    pg_data = WORK / "pg_data"
    kv_base = WORK / "kv_base"

    start_pg(pg_data)
    load_dataset(PG_PORT, "pg18")
    stop_pg(pg_data)

    p, lf = start_kv("unionl2", kv_base)
    load_dataset(KV_PORT, "kvist")
    stop_kv(p, lf)

    # 4 interleaved rounds for fast/short/guard queries; first 2 rounds also run 1M targets
    schedule = [
        ("pg18", "mainnoauto", "unionl2"),
        ("unionl2", "mainnoauto", "pg18"),
        ("mainnoauto", "unionl2"),
        ("unionl2", "mainnoauto"),
    ]

    results = {}
    hwms = {"pg18": [], "mainnoauto": [], "unionl2": []}
    pg_ref = {}

    for r_idx, engines in enumerate(schedule):
        include_slow = r_idx < 2
        for eng in engines:
            if eng == "pg18":
                pid = start_pg(pg_data)
                port = PG_PORT
                proc = lf = kv_run = None
            else:
                kv_run = WORK / f"kv_run_{eng}_{r_idx}"
                if kv_run.exists():
                    shutil.rmtree(kv_run)
                shutil.copytree(kv_base, kv_run)
                proc, lf = start_kv(eng, kv_run)
                pid = proc.pid
                port = KV_PORT

            conn = PgConn("127.0.0.1", port)
            conn.query("SET statement_timeout = '180s'")
            for name, group, sql, det_order, concs, fast_only in QUERIES:
                if not include_slow and not fast_only:
                    continue
                samples, rows, rss_d, _ = measure_1c(conn, sql, pid)
                if eng == "pg18" and r_idx == 0:
                    pg_ref[name] = (len(rows), rows if det_order else None)
                elif name in pg_ref:
                    exp_len, exp_rows = pg_ref[name]
                    assert len(rows) == exp_len, f"[{eng}] {name} row count {len(rows)} != PG {exp_len}"
                    if exp_rows is not None and len(rows) <= 50:
                        assert rows == exp_rows, f"[{eng}] {name} rows mismatch PG18"
                slot = results.setdefault(name, {}).setdefault(
                    eng, {"group": group, "c1_ms": [], "c8_ms": [], "rss_delta": [], "rows": len(rows)}
                )
                slot["c1_ms"].extend(samples)
                slot["rss_delta"].append(rss_d)

                if include_slow and 8 in concs:
                    if not (eng == "mainnoauto" and statistics.median(samples) > 100.0):
                        slot["c8_ms"].extend(measure_mc(port, sql, 8))

            conn.close()
            _, hwm = proc_mem_mb(pid)
            hwms[eng].append(round(hwm, 1))
            if eng == "pg18":
                stop_pg(pg_data)
            else:
                stop_kv(proc, lf)
                shutil.rmtree(kv_run, ignore_errors=True)
            print(f"[round {r_idx + 1}] {eng} done (VmHWM={hwm:.1f} MB)", flush=True)

    (OUT / "results.json").write_text(json.dumps({"hwm_mb": hwms, "queries": results}, indent=2))

    lines = [
        "# Linux ARM64 Benchmark Results (PR #474 `unionl2` vs `mainnoauto` vs PG 18)",
        "",
        f"Peak VmHWM (MB): {hwms}",
        "",
        "| Query | Group | main 1c ms | PR 1c ms | vs main | PG 18 1c ms | main 8c | PR 8c | PG 8c | main RSS+ | PR RSS+ |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, group, _, _, _, _ in QUERIES:
        q = results[name]
        m1 = statistics.median(q["mainnoauto"]["c1_ms"])
        p1 = statistics.median(q["unionl2"]["c1_ms"])
        g1 = statistics.median(q["pg18"]["c1_ms"])
        m8 = f"{statistics.median(q['mainnoauto']['c8_ms']):.3f}" if q["mainnoauto"]["c8_ms"] else "—"
        p8 = f"{statistics.median(q['unionl2']['c8_ms']):.3f}" if q["unionl2"]["c8_ms"] else "—"
        g8 = f"{statistics.median(q['pg18']['c8_ms']):.3f}" if q["pg18"]["c8_ms"] else "—"
        mr = max(q["mainnoauto"]["rss_delta"])
        pr = max(q["unionl2"]["rss_delta"])
        if m1 / max(p1, 1e-9) >= 1.5:
            vs = f"**{m1 / p1:.1f}x**"
        else:
            vs = f"{(p1 / m1 - 1.0) * 100.0:+.1f}%"
        fmt = lambda v: f"{v:.1f}" if v >= 10 else f"{v:.3f}"
        lines.append(
            f"| `{name}` | {group} | {fmt(m1)} | {fmt(p1)} | {vs} | {fmt(g1)} | {m8} | {p8} | {g8} | {mr:.1f} | {pr:.1f} |"
        )
    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary)
    print("\n" + summary, flush=True)


if __name__ == "__main__":
    main()
