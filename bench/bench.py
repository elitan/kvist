import json
import os
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import threading
import time

ENGINES = ["main69", "delall2", "pg18"]


class PgError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(f"PG[{code}]: {message}")
        self.code = code
        self.message = message


class PgConn:
    """Minimal PostgreSQL v3 wire client (Simple Query, TCP_NODELAY, zero deps)."""

    def __init__(self, port, user, database):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=120)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        body = struct.pack("!I", 196608)
        for k, v in [("user", user), ("database", database)]:
            body += k.encode() + b"\x00" + v.encode() + b"\x00"
        body += b"\x00"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        self._drain_until_ready()
        self.exec("SET statement_timeout = '60s'")

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_msg(self):
        hdr = self._read_exact(5)
        mtype = chr(hdr[0])
        mlen = struct.unpack("!I", hdr[1:5])[0]
        payload = self._read_exact(mlen - 4) if mlen > 4 else b""
        return mtype, payload

    def _parse_error(self, payload):
        code, msg = "", ""
        i = 0
        while i < len(payload) and payload[i] != 0:
            ft = chr(payload[i])
            i += 1
            j = payload.index(0, i)
            val = payload[i:j].decode("utf-8", "replace")
            i = j + 1
            if ft == "C":
                code = val
            elif ft == "M":
                msg = val
        return PgError(code, msg)

    def _drain_until_ready(self):
        err = None
        tag = ""
        rows = []
        while True:
            mtype, payload = self._read_msg()
            if mtype == "Z":
                if err is not None:
                    raise err
                return tag, rows
            elif mtype == "C":
                tag = payload[:-1].decode("utf-8", "replace")
            elif mtype == "D":
                ncols = struct.unpack("!H", payload[:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    flen = struct.unpack("!i", payload[pos : pos + 4])[0]
                    pos += 4
                    if flen == -1:
                        row.append(None)
                    else:
                        row.append(payload[pos : pos + flen].decode("utf-8", "replace"))
                        pos += flen
                rows.append(row)
            elif mtype == "E":
                err = self._parse_error(payload)
            elif mtype == "R":
                auth = struct.unpack("!I", payload[:4])[0]
                if auth != 0:
                    raise RuntimeError(f"unexpected auth method {auth}")

    def exec(self, sql):
        data = sql.encode("utf-8") + b"\x00"
        t0 = time.perf_counter()
        self.sock.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
        tag, rows = self._drain_until_ready()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return dt_ms, tag, rows

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_tcp(port, proc=None, log_path=None, timeout=30):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            txt = open(log_path).read() if log_path and os.path.exists(log_path) else ""
            raise RuntimeError(f"server exited rc={proc.returncode}:\n{txt}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    txt = open(log_path).read() if log_path and os.path.exists(log_path) else ""
    raise RuntimeError(f"port {port} did not open:\n{txt}")


def proc_io_bytes(pid):
    wb, wc = 0, 0
    try:
        with open(f"/proc/{pid}/io") as f:
            for line in f:
                if line.startswith("write_bytes:"):
                    wb = int(line.split()[1])
                elif line.startswith("wchar:"):
                    wc = int(line.split()[1])
    except OSError:
        pass
    return wb, wc


def proc_peak_rss_mb(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


class Server:
    def __init__(self, engine, workdir, data_dir=None):
        self.engine = engine
        self.workdir = workdir
        self.port = free_port()
        self.log = None
        if engine in ("main69", "delall2"):
            self.dir = data_dir or os.path.join(workdir, engine)
            os.makedirs(self.dir, exist_ok=True)
            bin_path = os.path.abspath(f"bin/{engine}/kvistdb")
            env = os.environ.copy()
            env["KVIST_CACHE_MB"] = "1024"
            self.log_path = os.path.join(workdir, f"{engine}.log")
            self.log = open(self.log_path, "a")
            self.proc = subprocess.Popen(
                [bin_path, "--data-dir", self.dir, "--listen", f"127.0.0.1:{self.port}", "--no-password"],
                env=env,
                stdout=self.log,
                stderr=subprocess.STDOUT,
            )
            wait_tcp(self.port, self.proc, self.log_path)
            self.user = "kvist"
            self.db = "main"
        else:
            self.dir = data_dir or os.path.join(workdir, "pg18")
            self.log_path = os.path.join(workdir, "pg18.log")
            if not os.path.exists(os.path.join(self.dir, "PG_VERSION")):
                subprocess.run(
                    ["initdb", "-D", self.dir, "-U", "postgres", "--no-locale", "-E", "UTF8"],
                    check=True,
                    capture_output=True,
                )
                with open(os.path.join(self.dir, "postgresql.conf"), "a") as f:
                    f.write(
                        f"""
listen_addresses = '127.0.0.1'
port = {self.port}
shared_buffers = '512MB'
work_mem = '64MB'
maintenance_work_mem = '256MB'
max_wal_size = '2GB'
autovacuum = off
fsync = on
synchronous_commit = on
"""
                    )
            else:
                conf = os.path.join(self.dir, "postgresql.conf")
                with open(conf, "a") as f:
                    f.write(f"\nport = {self.port}\n")
            subprocess.run(
                ["pg_ctl", "-D", self.dir, "-l", self.log_path, "start"],
                check=True,
                capture_output=True,
            )
            wait_tcp(self.port, log_path=self.log_path)
            self.proc = None
            self.user = "postgres"
            self.db = "postgres"

    def connect(self):
        return PgConn(self.port, self.user, self.db)

    def wr_kb(self, conn=None):
        if self.proc is not None:
            wb, wc = proc_io_bytes(self.proc.pid)
            return wb / 1024.0, wc / 1024.0
        if conn is not None:
            _, _, rows = conn.exec("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint")
            wal_kb = int(rows[0][0]) / 1024.0
            return wal_kb, wal_kb
        return 0.0, 0.0

    def peak_rss_mb(self):
        if self.proc is not None:
            return proc_peak_rss_mb(self.proc.pid)
        return 0.0

    def stop(self):
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
            if self.log:
                self.log.close()
        else:
            subprocess.run(["pg_ctl", "-D", self.dir, "-m", "fast", "stop"], capture_output=True)


def create_and_load(conn, table, n, n_idx, wide=False):
    conn.exec(f"DROP TABLE IF EXISTS {table}")
    conn.exec(
        f"""
        CREATE TABLE {table} (
            id INT PRIMARY KEY,
            a INT NOT NULL,
            b INT NOT NULL,
            c INT NOT NULL,
            payload TEXT NOT NULL
        )
        """
    )
    payload_expr = "repeat('x', 6144)" if wide else "'row-data-' || g"
    conn.exec(
        f"""
        INSERT INTO {table}
        SELECT g,
               ((g * 2654435761::bigint) % 100000)::int,
               (g % 1000)::int,
               (g % 17)::int,
               {payload_expr}
        FROM generate_series(1, {n}) g
        """
    )
    if n_idx >= 1:
        conn.exec(f"CREATE INDEX {table}_a ON {table} (a)")
    if n_idx >= 2:
        conn.exec(f"CREATE INDEX {table}_b ON {table} (b)")
    if n_idx >= 3:
        conn.exec(f"CREATE INDEX {table}_c ON {table} (c)")


def order_for_round(r):
    return ["main69", "delall2", "pg18"] if r % 2 == 0 else ["delall2", "main69", "pg18"]


def med(vals):
    return statistics.median(vals) if vals else 0.0


def fmt_ratio(base, cur):
    if cur <= 0:
        return "inf"
    return f"{base / cur:.2f}x"


RESULTS = {}


def record(group, key, eng, ms, wr_kb=0.0, wc_kb=0.0, rss_mb=0.0, extra=None):
    RESULTS.setdefault(group, {}).setdefault(key, {}).setdefault(eng, []).append(
        {"ms": ms, "wr_kb": wr_kb, "wc_kb": wc_kb, "rss_mb": rss_mb, "extra": extra}
    )


def bench_whole_table_narrow():
    cases = [
        (100, 0, 5), (100, 1, 5), (100, 3, 5),
        (1000, 0, 5), (1000, 1, 5), (1000, 3, 5),
        (1001, 0, 5), (1001, 1, 5), (1001, 3, 5),
        (10000, 0, 5), (10000, 1, 5), (10000, 3, 5),
        (100000, 0, 5), (100000, 1, 5), (100000, 3, 5),
        (1000000, 0, 5), (1000000, 1, 5), (1000000, 3, 3),
    ]
    print("\n=== 1. Whole-table DELETE (narrow rows, autocommit) ===", flush=True)
    for n, n_idx, rounds in cases:
        label = f"narrow_n={n}_idx={n_idx}"
        for r in range(rounds):
            for eng in order_for_round(r):
                tmp = tempfile.mkdtemp(prefix=f"wt_{eng}_")
                srv = Server(eng, tmp)
                try:
                    c = srv.connect()
                    create_and_load(c, "t", n, n_idx, wide=False)
                    w0, wc0 = srv.wr_kb(c)
                    dt, tag, _ = c.exec("DELETE FROM t")
                    w1, wc1 = srv.wr_kb(c)
                    assert tag == f"DELETE {n}", f"{eng} {label}: got {tag}"
                    rss = srv.peak_rss_mb()
                    record("whole_narrow", label, eng, dt, w1 - w0, wc1 - wc0, rss)
                    c.close()
                finally:
                    srv.stop()
                    shutil.rmtree(tmp, ignore_errors=True)
        d = RESULTS["whole_narrow"][label]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        m_wc = med([x["wc_kb"] for x in d["main69"]])
        n_wc = med([x["wc_kb"] for x in d["delall2"]])
        p_wc = med([x["wc_kb"] for x in d["pg18"]])
        m_rss = med([x["rss_mb"] for x in d["main69"]])
        n_rss = med([x["rss_mb"] for x in d["delall2"]])
        print(
            f"  {label:24s}: main={m_ms:8.2f}ms  pr={n_ms:7.2f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.2f}ms | wrKB {m_wc:8.0f}->{n_wc:6.0f} (pg {p_wc:7.0f}) | rssMB {m_rss:5.0f}->{n_rss:5.0f}",
            flush=True,
        )


def bench_whole_table_wide():
    cases = [
        (100, 1, 5),
        (1000, 1, 5),
        (1001, 1, 5),
        (10000, 0, 5),
        (10000, 1, 5),
        (10000, 3, 5),
        (100000, 1, 3),
    ]
    print("\n=== 2. Whole-table DELETE (6 KB wide rows, 1 idx, autocommit) ===", flush=True)
    for n, n_idx, rounds in cases:
        label = f"wide6k_n={n}_idx={n_idx}"
        for r in range(rounds):
            for eng in order_for_round(r):
                tmp = tempfile.mkdtemp(prefix=f"w6_{eng}_")
                srv = Server(eng, tmp)
                try:
                    c = srv.connect()
                    create_and_load(c, "t", n, n_idx, wide=True)
                    w0, wc0 = srv.wr_kb(c)
                    dt, tag, _ = c.exec("DELETE FROM t")
                    w1, wc1 = srv.wr_kb(c)
                    assert tag == f"DELETE {n}", f"{eng} {label}: got {tag}"
                    rss = srv.peak_rss_mb()
                    record("whole_wide", label, eng, dt, w1 - w0, wc1 - wc0, rss)
                    c.close()
                finally:
                    srv.stop()
                    shutil.rmtree(tmp, ignore_errors=True)
        d = RESULTS["whole_wide"][label]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        m_wc = med([x["wc_kb"] for x in d["main69"]])
        n_wc = med([x["wc_kb"] for x in d["delall2"]])
        p_wc = med([x["wc_kb"] for x in d["pg18"]])
        m_rss = med([x["rss_mb"] for x in d["main69"]])
        n_rss = med([x["rss_mb"] for x in d["delall2"]])
        print(
            f"  {label:24s}: main={m_ms:8.2f}ms  pr={n_ms:7.2f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.2f}ms | wrKB {m_wc:8.0f}->{n_wc:6.0f} (pg {p_wc:7.0f}) | rssMB {m_rss:5.0f}->{n_rss:5.0f}",
            flush=True,
        )


def bench_tx_10_stmts():
    n = 100000
    rounds = 5
    print("\n=== 3. Explicit TX: DELETE + 10 statements (counts, re-inserts of same keys) + COMMIT (100k, 1 idx) ===", flush=True)
    for r in range(rounds):
        for eng in order_for_round(r):
            tmp = tempfile.mkdtemp(prefix=f"tx10_{eng}_")
            srv = Server(eng, tmp)
            try:
                c = srv.connect()
                create_and_load(c, "t", n, 1, wide=False)
                w0, wc0 = srv.wr_kb(c)
                t_all0 = time.perf_counter()
                c.exec("BEGIN")
                dt_del, tag, _ = c.exec("DELETE FROM t")
                assert tag == f"DELETE {n}"
                t_10_0 = time.perf_counter()
                _, _, r1 = c.exec("SELECT count(*) FROM t")
                assert r1[0][0] == "0"
                c.exec("INSERT INTO t SELECT g, g, g, g, 're-' || g FROM generate_series(1, 50) g")
                _, _, r2 = c.exec("SELECT count(*) FROM t")
                assert r2[0][0] == "50"
                _, _, r3 = c.exec("SELECT count(*) FROM t WHERE a = 25")
                assert r3[0][0] == "1"
                c.exec("UPDATE t SET a = a + 1000 WHERE id <= 10")
                _, _, r4 = c.exec("SELECT count(*) FROM t WHERE a > 1000")
                assert r4[0][0] == "10"
                c.exec("INSERT INTO t SELECT g, g, g, g, 're-' || g FROM generate_series(51, 100) g")
                _, _, r5 = c.exec("SELECT id FROM t ORDER BY id LIMIT 5")
                assert len(r5) == 5
                c.exec("DELETE FROM t WHERE id = 1")
                _, _, r6 = c.exec("SELECT count(*) FROM t")
                assert r6[0][0] == "99"
                dt_10 = (time.perf_counter() - t_10_0) * 1000.0
                dt_commit, _, _ = c.exec("COMMIT")
                dt_total = (time.perf_counter() - t_all0) * 1000.0
                w1, wc1 = srv.wr_kb(c)
                _, _, r_after = c.exec("SELECT count(*) FROM t")
                assert r_after[0][0] == "99"
                record("tx10", "del", eng, dt_del)
                record("tx10", "10_stmts", eng, dt_10)
                record("tx10", "commit", eng, dt_commit)
                record("tx10", "total", eng, dt_total, w1 - w0, wc1 - wc0, srv.peak_rss_mb())
                c.close()
            finally:
                srv.stop()
                shutil.rmtree(tmp, ignore_errors=True)
    for k in ("del", "10_stmts", "commit", "total"):
        d = RESULTS["tx10"][k]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        extra = ""
        if k == "total":
            m_wc = med([x["wc_kb"] for x in d["main69"]])
            n_wc = med([x["wc_kb"] for x in d["delall2"]])
            m_rss = med([x["rss_mb"] for x in d["main69"]])
            n_rss = med([x["rss_mb"] for x in d["delall2"]])
            extra = f" | wrKB {m_wc:.0f}->{n_wc:.0f} | rssMB {m_rss:.0f}->{n_rss:.0f}"
        print(f"  tx10.{k:10s}: main={m_ms:8.2f}ms  pr={n_ms:7.2f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.2f}ms{extra}", flush=True)


def bench_sync_job():
    n = 100000
    rounds = 5
    print("\n=== 4. Sync job: BEGIN; DELETE + INSERT all 100k rows; COMMIT (1 idx) ===", flush=True)
    for r in range(rounds):
        for eng in order_for_round(r):
            tmp = tempfile.mkdtemp(prefix=f"sync_{eng}_")
            srv = Server(eng, tmp)
            try:
                c = srv.connect()
                create_and_load(c, "t", n, 1, wide=False)
                w0, wc0 = srv.wr_kb(c)
                t0 = time.perf_counter()
                c.exec("BEGIN")
                dt_del, tag, _ = c.exec("DELETE FROM t")
                assert tag == f"DELETE {n}"
                dt_ins, _, _ = c.exec(
                    f"""
                    INSERT INTO t
                    SELECT g,
                           ((g * 2654435761::bigint) % 100000)::int,
                           (g % 1000)::int,
                           (g % 17)::int,
                           'sync-' || g
                    FROM generate_series(1, {n}) g
                    """
                )
                dt_com, _, _ = c.exec("COMMIT")
                dt_tot = (time.perf_counter() - t0) * 1000.0
                w1, wc1 = srv.wr_kb(c)
                _, _, cnt = c.exec("SELECT count(*) FROM t")
                assert cnt[0][0] == str(n)
                record("sync", "del", eng, dt_del)
                record("sync", "ins", eng, dt_ins)
                record("sync", "commit", eng, dt_com)
                record("sync", "total", eng, dt_tot, w1 - w0, wc1 - wc0, srv.peak_rss_mb())
                c.close()
            finally:
                srv.stop()
                shutil.rmtree(tmp, ignore_errors=True)
    for k in ("del", "ins", "commit", "total"):
        d = RESULTS["sync"][k]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        extra = ""
        if k == "total":
            m_wc = med([x["wc_kb"] for x in d["main69"]])
            n_wc = med([x["wc_kb"] for x in d["delall2"]])
            m_rss = med([x["rss_mb"] for x in d["main69"]])
            n_rss = med([x["rss_mb"] for x in d["delall2"]])
            extra = f" | wrKB {m_wc:.0f}->{n_wc:.0f} | rssMB {m_rss:.0f}->{n_rss:.0f}"
        print(f"  sync.{k:10s}: main={m_ms:8.2f}ms  pr={n_ms:7.2f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.2f}ms{extra}", flush=True)


def bench_regressions():
    n = 100000
    rounds = 7
    print("\n=== 5. Regression checks (1-row PK, 100-row PK range, empty table) ===", flush=True)
    for r in range(rounds):
        for eng in order_for_round(r):
            tmp = tempfile.mkdtemp(prefix=f"reg_{eng}_")
            srv = Server(eng, tmp)
            try:
                c = srv.connect()
                create_and_load(c, "t", n, 1, wide=False)
                c.exec("CREATE TABLE empty_t (id INT PRIMARY KEY, a INT); CREATE INDEX empty_a ON empty_t (a)")
                c.exec("DELETE FROM t WHERE id = 1")
                one_ops = []
                for i in range(100, 200):
                    dt, tag, _ = c.exec(f"DELETE FROM t WHERE id = {i}")
                    assert tag == "DELETE 1"
                    one_ops.append(dt)
                record("reg", "1row_pk", eng, med(one_ops))
                # Disk-free 1-row PK DELETE inside a single transaction (200 ops, removes SSD fsync jitter)
                c.exec("BEGIN")
                t_tx0 = time.perf_counter()
                for i in range(300, 500):
                    _, tag, _ = c.exec(f"DELETE FROM t WHERE id = {i}")
                    assert tag == "DELETE 1"
                dt_tx_per_op = (time.perf_counter() - t_tx0) * 1000.0 / 200.0
                c.exec("COMMIT")
                record("reg", "1row_pk_in_tx", eng, dt_tx_per_op)
                rng_ops = []
                for k in range(5):
                    lo = 10000 + k * 500
                    dt, tag, _ = c.exec(f"DELETE FROM t WHERE id BETWEEN {lo} AND {lo + 99}")
                    assert tag == "DELETE 100"
                    rng_ops.append(dt)
                record("reg", "100row_pk_range", eng, med(rng_ops))
                emp_ops = []
                for _ in range(50):
                    dt, tag, _ = c.exec("DELETE FROM empty_t")
                    assert tag == "DELETE 0"
                    emp_ops.append(dt)
                record("reg", "empty_table", eng, med(emp_ops))
                c.close()
            finally:
                srv.stop()
                shutil.rmtree(tmp, ignore_errors=True)
    for k in ("1row_pk", "1row_pk_in_tx", "100row_pk_range", "empty_table"):
        d = RESULTS["reg"][k]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        pct = ((n_ms - m_ms) / m_ms * 100.0) if m_ms > 0 else 0.0
        print(f"  reg.{k:16s}: main={m_ms:7.3f}ms  pr={n_ms:7.3f}ms ({pct:+6.2f}%)  pg18={p_ms:7.3f}ms", flush=True)


def bench_concurrent_4_inserters():
    n = 100000
    rounds = 5
    print("\n=== 6. DELETE while 4 clients continuously INSERT into same table (100k, 1 idx) ===", flush=True)
    for mode in ("autocommit", "explicit_tx"):
        for r in range(rounds):
            for eng in order_for_round(r):
                tmp = tempfile.mkdtemp(prefix=f"c4_{eng}_")
                srv = Server(eng, tmp)
                try:
                    c = srv.connect()
                    create_and_load(c, "t", n, 1, wide=False)
                    stop_ev = threading.Event()
                    ready_ev = threading.Barrier(5)
                    ins_lats = [[] for _ in range(4)]
                    ins_ok = [0] * 4
                    ins_err = [0] * 4

                    def worker(wid):
                        wc = srv.connect()
                        base_id = 10_000_000 + wid * 1_000_000
                        seq = 0
                        ready_ev.wait(timeout=30)
                        try:
                            while not stop_ev.is_set():
                                seq += 1
                                pk = base_id + seq
                                try:
                                    dt, _, _ = wc.exec(
                                        f"INSERT INTO t VALUES ({pk}, {pk % 100000}, {seq % 1000}, {seq % 17}, 'c-{wid}-{seq}')"
                                    )
                                    ins_lats[wid].append(dt)
                                    ins_ok[wid] += 1
                                except PgError:
                                    ins_err[wid] += 1
                        finally:
                            wc.close()

                    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
                    for th in threads:
                        th.start()
                    ready_ev.wait(timeout=30)
                    time.sleep(0.05)
                    del_err = ""
                    try:
                        if mode == "autocommit":
                            dt_del, tag, _ = c.exec("DELETE FROM t")
                        else:
                            t0 = time.perf_counter()
                            c.exec("BEGIN")
                            c.exec("DELETE FROM t")
                            time.sleep(0.05)
                            c.exec("COMMIT")
                            dt_del = (time.perf_counter() - t0) * 1000.0 - 50.0
                    except PgError as e:
                        dt_del = -1.0
                        del_err = str(e)
                        try:
                            c.exec("ROLLBACK")
                        except PgError:
                            pass
                    time.sleep(0.05)
                    stop_ev.set()
                    for th in threads:
                        th.join()

                    _, _, r_cnt = c.exec("SELECT count(*) FROM t")
                    _, _, i_cnt = c.exec("SELECT count(*) FROM t WHERE a >= 0")
                    assert r_cnt[0][0] == i_cnt[0][0], f"{eng} {mode}: table={r_cnt} idx={i_cnt}"

                    all_lats = sorted(x for sub in ins_lats for x in sub)
                    p50 = med(all_lats)
                    p95 = all_lats[int(len(all_lats) * 0.95)] if all_lats else 0.0
                    mx = all_lats[-1] if all_lats else 0.0
                    record(
                        f"conc4_{mode}",
                        "del",
                        eng,
                        dt_del,
                        extra={
                            "ins_p50": p50,
                            "ins_p95": p95,
                            "ins_max": mx,
                            "ins_ok": sum(ins_ok),
                            "ins_err": sum(ins_err),
                            "surv": int(r_cnt[0][0]),
                            "del_err": del_err,
                        },
                    )
                    c.close()
                finally:
                    srv.stop()
                    shutil.rmtree(tmp, ignore_errors=True)

        d = RESULTS[f"conc4_{mode}"]["del"]
        for eng in ENGINES:
            xs = d[eng]
            del_m = med([x["ms"] for x in xs])
            p50_m = med([x["extra"]["ins_p50"] for x in xs])
            p95_m = med([x["extra"]["ins_p95"] for x in xs])
            mx_m = med([x["extra"]["ins_max"] for x in xs])
            ok_m = med([x["extra"]["ins_ok"] for x in xs])
            err_m = med([x["extra"]["ins_err"] for x in xs])
            surv_m = med([x["extra"]["surv"] for x in xs])
            derrs = [x["extra"]["del_err"] for x in xs if x["extra"]["del_err"]]
            print(
                f"  conc4_{mode:11s} {eng:8s}: del={del_m:8.2f}ms  ins_p50={p50_m:6.2f}ms  ins_p95={p95_m:7.2f}ms  ins_max={mx_m:7.2f}ms  ok={ok_m:5.0f}  err={err_m:.0f}  surv={surv_m:.0f}  derrs={derrs}",
                flush=True,
            )


def bench_100k_concurrent_inserts_before_commit():
    n = 100000
    rounds = 3
    print("\n=== 7. 100,000 rows inserted by another session BEFORE COMMIT (100k base, 1 idx) ===", flush=True)
    for r in range(rounds):
        for eng in order_for_round(r):
            tmp = tempfile.mkdtemp(prefix=f"ins100k_{eng}_")
            srv = Server(eng, tmp)
            try:
                c1 = srv.connect()
                c2 = srv.connect()
                create_and_load(c1, "t", n, 1, wide=False)
                c1.exec("BEGIN")
                dt_del, tag, _ = c1.exec("DELETE FROM t")
                assert tag == f"DELETE {n}"
                c2.exec(
                    f"""
                    INSERT INTO t
                    SELECT g,
                           ((g * 2654435761::bigint) % 100000)::int,
                           (g % 1000)::int,
                           (g % 17)::int,
                           'other-' || g
                    FROM generate_series({n + 1}, {2 * n}) g
                    """
                )
                w0, wc0 = srv.wr_kb(c1)
                err_msg = ""
                t0 = time.perf_counter()
                try:
                    dt_com, _, _ = c1.exec("COMMIT")
                except PgError as e:
                    dt_com = (time.perf_counter() - t0) * 1000.0
                    err_msg = str(e)
                    try:
                        c1.exec("ROLLBACK")
                    except PgError:
                        pass
                w1, wc1 = srv.wr_kb(c2)
                rss = srv.peak_rss_mb()
                if not err_msg:
                    _, _, r_cnt = c2.exec("SELECT count(*) FROM t")
                    _, _, i_cnt = c2.exec("SELECT count(*) FROM t WHERE a >= 0")
                    assert r_cnt[0][0] == str(n), f"{eng}: expected {n} surviving rows, got {r_cnt}"
                    assert i_cnt[0][0] == str(n), f"{eng}: expected {n} index entries, got {i_cnt}"
                record("ins100k", "del", eng, dt_del)
                record("ins100k", "commit", eng, dt_com, w1 - w0, wc1 - wc0, rss, extra={"err": err_msg})
                c1.close()
                c2.close()
            finally:
                srv.stop()
                shutil.rmtree(tmp, ignore_errors=True)
    for k in ("del", "commit"):
        d = RESULTS["ins100k"][k]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        extra = ""
        if k == "commit":
            m_wc = med([x["wc_kb"] for x in d["main69"]])
            n_wc = med([x["wc_kb"] for x in d["delall2"]])
            m_rss = med([x["rss_mb"] for x in d["main69"]])
            n_rss = med([x["rss_mb"] for x in d["delall2"]])
            errs = {e: [x["extra"]["err"] for x in d[e] if x["extra"]["err"]] for e in ENGINES}
            extra = f" | wrKB {m_wc:.0f}->{n_wc:.0f} | rssMB {m_rss:.0f}->{n_rss:.0f} | errs={errs}"
        print(f"  ins100k.{k:8s}: main={m_ms:8.2f}ms  pr={n_ms:8.2f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.2f}ms{extra}", flush=True)


def bench_reads_after_delete():
    n = 100000
    rounds = 5
    print("\n=== 8. Reads right after DELETE FROM t (warm & cold, 100k, 1 idx) ===", flush=True)
    for r in range(rounds):
        for eng in order_for_round(r):
            tmp = tempfile.mkdtemp(prefix=f"rd_{eng}_")
            data_dir = os.path.join(tmp, eng)
            srv = Server(eng, tmp, data_dir=data_dir)
            try:
                c = srv.connect()
                create_and_load(c, "t", n, 1, wide=False)
                c.exec("DELETE FROM t")
                dt_wc, _, r1 = c.exec("SELECT count(*) FROM t")
                dt_wpk, _, r2 = c.exec("SELECT * FROM t WHERE id = 50000")
                dt_widx, _, r3 = c.exec("SELECT * FROM t WHERE a = 50000")
                assert r1[0][0] == "0" and len(r2) == 0 and len(r3) == 0
                record("reads", "warm_count", eng, dt_wc)
                record("reads", "warm_pk", eng, dt_wpk)
                record("reads", "warm_idx", eng, dt_widx)
                c.close()
                srv.stop()

                srv = Server(eng, tmp, data_dir=data_dir)
                c = srv.connect()
                dt_cc, _, r1 = c.exec("SELECT count(*) FROM t")
                dt_cpk, _, r2 = c.exec("SELECT * FROM t WHERE id = 50000")
                dt_cidx, _, r3 = c.exec("SELECT * FROM t WHERE a = 50000")
                assert r1[0][0] == "0" and len(r2) == 0 and len(r3) == 0
                record("reads", "cold_count", eng, dt_cc)
                record("reads", "cold_pk", eng, dt_cpk)
                record("reads", "cold_idx", eng, dt_cidx)
                c.close()
            finally:
                srv.stop()
                shutil.rmtree(tmp, ignore_errors=True)
    for k in ("warm_count", "warm_pk", "warm_idx", "cold_count", "cold_pk", "cold_idx"):
        d = RESULTS["reads"][k]
        m_ms = med([x["ms"] for x in d["main69"]])
        n_ms = med([x["ms"] for x in d["delall2"]])
        p_ms = med([x["ms"] for x in d["pg18"]])
        print(f"  reads.{k:11s}: main={m_ms:7.3f}ms  pr={n_ms:7.3f}ms ({fmt_ratio(m_ms,n_ms):>7s})  pg18={p_ms:7.3f}ms", flush=True)


if __name__ == "__main__":
    bench_whole_table_narrow()
    bench_whole_table_wide()
    bench_tx_10_stmts()
    bench_sync_job()
    bench_regressions()
    bench_concurrent_4_inserters()
    bench_100k_concurrent_inserts_before_commit()
    bench_reads_after_delete()
    with open("out/results.json", "w") as f:
        json.dump(RESULTS, f, indent=2)
    print("\nALL BENCHMARKS DONE", flush=True)
