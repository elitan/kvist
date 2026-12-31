#!/usr/bin/env python3
import os, socket, struct, subprocess, sys, tempfile, time, statistics, shutil

MAIN_BIN, DELALL_BIN = sys.argv[1], sys.argv[2]
CLK_TCK = os.sysconf(os.sysconf_names["SC_CLK_TCK"])

class PgConn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=60)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        body = struct.pack("!I", 196608) + b"user\x00postgres\x00database\x00postgres\x00\x00"
        self.s.sendall(struct.pack("!I", len(body) + 4) + body)
        self.buf = bytearray()
        self._wait_ready()

    def _recv_exact(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise RuntimeError("EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _wait_ready(self):
        err = None
        while True:
            t = self._recv_exact(1)
            ln = struct.unpack("!I", self._recv_exact(4))[0]
            payload = self._recv_exact(ln - 4)
            if t == b"E":
                err = payload.decode("utf-8", "replace")
            elif t == b"Z":
                if err is not None:
                    raise RuntimeError(err)
                return

    def query(self, sql):
        b = sql.encode("utf-8") + b"\x00"
        self.s.sendall(b"Q" + struct.pack("!I", len(b) + 4) + b)
        self._wait_ready()

    def close(self):
        try:
            self.s.sendall(b"X" + struct.pack("!I", 4))
        except Exception:
            pass
        self.s.close()

def proc_cpu_ms(pid):
    with open(f"/proc/{pid}/stat", "r") as f:
        parts = f.read().rsplit(")", 1)[1].split()
    return (int(parts[11]) + int(parts[12])) * 1000.0 / CLK_TCK

def start_server(bin_path, data_dir, port):
    env = os.environ.copy()
    env["KVIST_CACHE_MB"] = "512"
    p = subprocess.Popen(
        [bin_path, "--data-dir", data_dir, "--listen", f"127.0.0.1:{port}", "--no-password"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    for _ in range(100):
        try:
            c = PgConn(port)
            c.query("SET statement_timeout = '30s'")
            return p, c
        except Exception:
            if p.poll() is not None:
                raise RuntimeError(p.stderr.read().decode("utf-8", "replace"))
            time.sleep(0.05)
    raise RuntimeError("server did not start")

def stop_server(p, c):
    c.close()
    p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()

def measure_turn(bin_path, port):
    d = tempfile.mkdtemp(prefix="kv1row-")
    res = {}
    try:
        p, c = start_server(bin_path, d, port)
        # Setup 100k table with 1 secondary index for 1-row and 100-row tests
        c.query("CREATE TABLE big (id INT PRIMARY KEY, a INT, v TEXT)")
        c.query("CREATE INDEX big_a ON big (a)")
        c.query("INSERT INTO big SELECT g, g, 'payload-' || g FROM generate_series(1, 100000) g")
        # Also 10 extra empty tables to reflect a realistic catalog
        for i in range(10):
            c.query(f"CREATE TABLE extra_{i} (id INT PRIMARY KEY, v INT)")
        # Small tables (10, 100, 1000 rows; 0, 1, 3 idx)
        for n in (10, 100, 1000):
            for ni in (0, 1, 3):
                tn = f"sm_{n}_{ni}"
                c.query(f"CREATE TABLE {tn} (id INT PRIMARY KEY, a INT, b INT, c INT, v TEXT)")
                if ni >= 1:
                    c.query(f"CREATE INDEX {tn}_a ON {tn} (a)")
                if ni >= 3:
                    c.query(f"CREATE INDEX {tn}_b ON {tn} (b)")
                    c.query(f"CREATE INDEX {tn}_c ON {tn} (c)")

        # Warmup
        c.query("BEGIN")
        for i in range(1, 51):
            c.query(f"DELETE FROM big WHERE id = {i}")
        c.query("ROLLBACK")

        # 1. 1-row DELETE WHERE id = $1 in-tx (300 ops, disk-free via ROLLBACK)
        c.query("BEGIN")
        c0 = proc_cpu_ms(p.pid)
        t0 = time.perf_counter()
        for i in range(1, 301):
            c.query(f"DELETE FROM big WHERE id = {i * 300}")
        dt = (time.perf_counter() - t0) * 1000.0 / 300.0
        dc = (proc_cpu_ms(p.pid) - c0) / 300.0
        c.query("ROLLBACK")
        res["1row_intx_wall"] = dt
        res["1row_intx_cpu"] = dc

        # 2. 1-row DELETE WHERE id = $1 autocommit (50 ops)
        c0 = proc_cpu_ms(p.pid)
        t0 = time.perf_counter()
        for i in range(1, 51):
            c.query(f"DELETE FROM big WHERE id = {99000 + i}")
        res["1row_auto_wall"] = (time.perf_counter() - t0) * 1000.0 / 50.0
        res["1row_auto_cpu"] = (proc_cpu_ms(p.pid) - c0) / 50.0

        # 3. 100-row DELETE WHERE id BETWEEN ... in-tx (10 ops, ROLLBACK)
        c.query("BEGIN")
        c0 = proc_cpu_ms(p.pid)
        t0 = time.perf_counter()
        for i in range(10):
            lo = 1000 + i * 200
            c.query(f"DELETE FROM big WHERE id BETWEEN {lo} AND {lo + 99}")
        res["100row_intx_wall"] = (time.perf_counter() - t0) * 1000.0 / 10.0
        res["100row_intx_cpu"] = (proc_cpu_ms(p.pid) - c0) / 10.0
        c.query("ROLLBACK")

        # 4. Small-table unqualified DELETE FROM sm_n_ni (in-tx with ROLLBACK so no reload/fsync noise, 5 reps each)
        for n in (10, 100, 1000):
            for ni in (0, 1, 3):
                tn = f"sm_{n}_{ni}"
                c.query(f"INSERT INTO {tn} SELECT g, g, g*2, g*3, 'x' FROM generate_series(1, {n}) g")
                reps = 20 if n <= 100 else 5
                c0 = proc_cpu_ms(p.pid)
                t0 = time.perf_counter()
                for _ in range(reps):
                    c.query("BEGIN")
                    c.query(f"DELETE FROM {tn}")
                    c.query("ROLLBACK")
                res[f"delall_{n}_{ni}idx_intx_wall"] = (time.perf_counter() - t0) * 1000.0 / reps
                res[f"delall_{n}_{ni}idx_intx_cpu"] = (proc_cpu_ms(p.pid) - c0) / reps

        stop_server(p, c)
    finally:
        shutil.rmtree(d, ignore_errors=True)
    return res

TURNS = 15
results = {"main_a": [], "main_b": [], "delall": []}
order = [("main_a", MAIN_BIN), ("main_b", MAIN_BIN), ("delall", DELALL_BIN)]
for t in range(TURNS):
    rot = order[t % 3:] + order[:t % 3]
    for name, b in rot:
        results[name].append(measure_turn(b, 15432))

keys = list(results["main_a"][0].keys())
print(f"{'metric':28s} {'main_a':>9s} {'main_b':>9s} {'b/a %':>7s} {'delall':>9s} {'del/a %':>8s} {'del/b %':>8s}")
print("-" * 85)
for k in keys:
    ma = statistics.median(r[k] for r in results["main_a"])
    mb = statistics.median(r[k] for r in results["main_b"])
    da = statistics.median(r[k] for r in results["delall"])
    ba = (mb / ma - 1.0) * 100.0 if ma > 0 else 0.0
    da_a = (da / ma - 1.0) * 100.0 if ma > 0 else 0.0
    da_b = (da / mb - 1.0) * 100.0 if mb > 0 else 0.0
    print(f"{k:28s} {ma:9.4f} {mb:9.4f} {ba:+6.2f}% {da:9.4f} {da_a:+7.2f}% {da_b:+7.2f}%")
