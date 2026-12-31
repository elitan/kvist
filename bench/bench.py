#!/usr/bin/env python3
"""Focused 9-round Linux re-verification for PR #478 head f98279920 (gin3 vs main68 vs PG 18)."""

import io
import json
import os
import shutil
import socket
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import psycopg2

ROOT = Path.cwd()
OUT_DIR = ROOT / "out"
OUT_DIR.mkdir(exist_ok=True)
WORK_DIR = Path(tempfile.mkdtemp(prefix="gin_c2a_r3_"))

N_ROWS = 1_000_000
TURNS = 9


def log(msg: str) -> None:
    print(msg, flush=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def proc_mem_mb(pid: int) -> tuple[float, float]:
    rss = hwm = 0.0
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = round(int(line.split()[1]) / 1024.0, 1)
            elif line.startswith("VmHWM:"):
                hwm = round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        pass
    return rss, hwm


def wait_ready(port: int, timeout: float = 60.0) -> None:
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
        env["RUST_LOG"] = "error"
        self.proc = subprocess.Popen(
            [self.binary, "--data-dir", str(self.data_dir), "--listen", f"127.0.0.1:{self.port}", "--no-password"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        wait_ready(self.port)

    def connect(self):
        conn = psycopg2.connect(host="127.0.0.1", port=self.port, user="postgres", dbname="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '20s'")
        return conn

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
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
            f.write("shared_buffers = '1GB'\n")
            f.write("maintenance_work_mem = '1GB'\n")
            f.write("work_mem = '64MB'\n")
            f.write("max_wal_size = '4GB'\n")

    def start(self) -> None:
        opts = f"-p {self.port} -k /var/run/postgresql"
        subprocess.check_call(
            ["pg_ctl", "-D", str(self.data_dir), "-l", str(self.data_dir / "pg.log"), "-o", opts, "start"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_ready(self.port)

    def connect(self):
        conn = psycopg2.connect(host="127.0.0.1", port=self.port, user="postgres", dbname="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '20s'")
        return conn

    def stop(self) -> None:
        subprocess.call(
            ["pg_ctl", "-D", str(self.data_dir), "-m", "fast", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def load_dataset(conn) -> None:
    tables = [("events", N_ROWS), ("sm10", 10), ("sm100", 100), ("sm1000", 1000)]
    with conn.cursor() as cur:
        for tname, _ in tables:
            cur.execute(f"""
                CREATE TABLE {tname} (
                    id INT PRIMARY KEY,
                    created_at INT NOT NULL,
                    user_id INT NOT NULL,
                    payload JSONB NOT NULL,
                    body TEXT NOT NULL
                )
            """)

    sources = ("api", "web", "worker")
    envs = ("prod", "staging")
    tiers = ("web", "edge", "batch")
    regions = ("eu", "us")
    rare_ids = {100_007, 300_007, 500_007, 700_007, 900_007}
    unicorn_ids = {10_001 + i * 100_000 for i in range(10)}

    def copy_rows(table: str, count: int) -> None:
        chunk = 50_000
        with conn.cursor() as cur:
            for start in range(1, count + 1, chunk):
                end = min(count + 1, start + chunk)
                buf = io.StringIO()
                for i in range(start, end):
                    uid = (i % 50_000) + 1
                    is_rare = (i in rare_ids) or (count <= 1000 and i == 7)
                    if is_rare:
                        src, code, env_v, tier_v, reg_v = "api", 500, "prod", "web", "eu"
                    else:
                        src = sources[i % 3]
                        code = 500 if (i % 8 == 0) else 200
                        env_v = envs[i % 2]
                        tier_v = tiers[(i // 3) % 3]
                        reg_v = regions[(i // 5) % 2]
                    parts = [
                        f'"source":"{src}"',
                        f'"code":{code}',
                        f'"env":"{env_v}"',
                        f'"tier":"{tier_v}"',
                        f'"region":"{reg_v}"',
                        '"all_match":true',
                    ]
                    if is_rare:
                        parts.append('"rare":"needle_7"')
                    payload = "{" + ",".join(parts) + "}"
                    words = []
                    if i % 4 == 0:
                        words.append("payment")
                    if i % 4 == 0 or i % 7 == 0:
                        words.append("timeout")
                    if i % 10 == 0:
                        words.append("invoice")
                    if i in unicorn_ids or (count <= 1000 and i == 5):
                        words.append("unicorn")
                    if not words:
                        words.append("billing receipt")
                    body = " ".join(words)
                    buf.write(f"{i}\t{i}\t{uid}\t{payload}\t{body}\n")
                buf.seek(0)
                cur.copy_from(buf, table, columns=("id", "created_at", "user_id", "payload", "body"))

    t0 = time.monotonic()
    for tname, cnt in tables:
        copy_rows(tname, cnt)
    log(f"  loaded tables in {time.monotonic() - t0:.1f}s")

    t1 = time.monotonic()
    with conn.cursor() as cur:
        for tname, _ in tables:
            cur.execute(f"CREATE INDEX idx_{tname}_created ON {tname} (created_at, id)")
            cur.execute(f"CREATE INDEX idx_{tname}_uid ON {tname} (user_id)")
            cur.execute(f"CREATE INDEX idx_{tname}_payload ON {tname} USING gin (payload)")
            cur.execute(f"CREATE INDEX idx_{tname}_body_fts ON {tname} USING gin (to_tsvector('english', body))")
            cur.execute(f"ANALYZE {tname}")
    log(f"  built indexes + ANALYZE in {time.monotonic() - t1:.1f}s")


# (name, sql, inner_reps, check_exact_rows)
QUERIES = [
    # 5 main LIMIT wins
    ("jsonb_common_lim20", "SELECT id FROM events WHERE payload @> '{\"source\":\"api\",\"code\":500}' LIMIT 20", 3, False),
    ("jsonb_common_ord20", "SELECT id FROM events WHERE payload @> '{\"source\":\"api\",\"code\":500}' ORDER BY created_at DESC, id DESC LIMIT 20", 3, True),
    ("jsonb_very_common_lim20", "SELECT id FROM events WHERE payload @> '{\"source\":\"api\"}' LIMIT 20", 3, False),
    ("fts_and_lim20", "SELECT id FROM events WHERE to_tsvector('english', body) @@ to_tsquery('english', 'payment & timeout') LIMIT 20", 3, False),
    ("fts_prefix_lim20", "SELECT id FROM events WHERE to_tsvector('english', body) @@ to_tsquery('english', 'pay:*') LIMIT 20", 3, False),
    # Multi-token case
    ("jsonb_5keys_common_lim20", "SELECT id FROM events WHERE payload @> '{\"source\":\"api\",\"code\":500,\"env\":\"prod\",\"tier\":\"web\",\"region\":\"eu\"}' LIMIT 20", 3, False),
    # Low-selectivity case where many postings (~99%) fail an additional WHERE predicate
    ("jsonb_low_sel_where_lim20", "SELECT id FROM events WHERE payload @> '{\"source\":\"api\"}' AND id % 100 = 0 LIMIT 20", 3, False),
    # Small tables & short-query guards
    ("small10_lim", "SELECT id FROM sm10 WHERE payload @> '{\"source\":\"api\",\"code\":500}' LIMIT 5", 50, False),
    ("small100_lim", "SELECT id FROM sm100 WHERE payload @> '{\"source\":\"api\",\"code\":500}' LIMIT 10", 50, False),
    ("small1000_lim", "SELECT id FROM sm1000 WHERE payload @> '{\"source\":\"api\",\"code\":500}' LIMIT 20", 30, False),
    ("small1000_rare", "SELECT id FROM sm1000 WHERE payload @> '{\"rare\":\"needle_7\"}' LIMIT 20", 50, False),
    ("jsonb_rare_lim20", "SELECT id FROM events WHERE payload @> '{\"rare\":\"needle_7\"}' LIMIT 20", 20, False),
    ("jsonb_rare_count", "SELECT count(*) FROM events WHERE payload @> '{\"rare\":\"needle_7\"}'", 20, True),
    ("fts_rare_count", "SELECT count(*) FROM events WHERE to_tsvector('english', body) @@ to_tsquery('english', 'unicorn')", 20, True),
]


def run_query(conn, sql: str, reps: int) -> tuple[float, list]:
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
        t0 = time.perf_counter()
        for _ in range(reps):
            cur.execute(sql)
            rows = cur.fetchall()
        dt = (time.perf_counter() - t0) * 1000.0 / reps
    return dt, rows


def measure_turn(srv, is_main_slow: bool = False) -> tuple[dict[str, float], dict[str, list]]:
    conn = srv.connect()
    times: dict[str, float] = {}
    outputs: dict[str, list] = {}
    for name, sql, reps, _ in QUERIES:
        r = 1 if (is_main_slow and reps == 3) else reps
        dt, rows = run_query(conn, sql, r)
        times[name] = dt
        outputs[name] = rows
    conn.close()
    return times, outputs


def main() -> None:
    builds_lines = [
        line.strip().split()
        for line in (ROOT / "bench" / "builds").read_text().splitlines()
        if line.strip()
    ]
    base_name = builds_lines[0][1]
    pr_name = builds_lines[1][1]
    base_bin = str(ROOT / "bin" / base_name / "kvistdb")
    pr_bin = str(ROOT / "bin" / pr_name / "kvistdb")

    samples: dict[str, dict[str, list[float]]] = {
        "main": {n: [] for n, _, _, _ in QUERIES},
        "pr": {n: [] for n, _, _, _ in QUERIES},
        "pg18": {n: [] for n, _, _, _ in QUERIES},
    }
    hwm_samples: dict[str, list[float]] = {"main": [], "pr": []}
    ref_outputs: dict[str, list] = {}

    pg_dir = WORK_DIR / "pg_data"
    pg_dir.mkdir()
    log("Building PostgreSQL 18 dataset...")
    pg = PgServer(pg_dir)
    pg.init()
    pg.start()
    conn = pg.connect()
    load_dataset(conn)
    conn.close()
    log(f"Measuring PostgreSQL 18 ({TURNS} turns)...")
    for _ in range(TURNS):
        t, out = measure_turn(pg)
        for k, v in t.items():
            samples["pg18"][k].append(v)
        if not ref_outputs:
            ref_outputs = out
    pg.stop()
    shutil.rmtree(pg_dir, ignore_errors=True)

    kv_dir = WORK_DIR / "kv_data"
    kv_dir.mkdir()
    log("Building Kvist dataset (using base binary)...")
    srv = KvistServer(base_bin, kv_dir)
    srv.start()
    conn = srv.connect()
    load_dataset(conn)
    conn.close()
    srv.stop()

    exact_map = {n: ex for n, _, _, ex in QUERIES}
    for turn in range(TURNS):
        order = [("main", base_bin), ("pr", pr_bin)] if turn % 2 == 0 else [("pr", pr_bin), ("main", base_bin)]
        for label, binary in order:
            log(f"Turn {turn + 1}/{TURNS}: {label}")
            s = KvistServer(binary, kv_dir)
            s.start()
            t, out = measure_turn(s, is_main_slow=(label == "main"))
            _, hwm = proc_mem_mb(s.proc.pid)
            hwm_samples[label].append(hwm)
            s.stop()
            for k, v in t.items():
                samples[label][k].append(v)
            for k, rows in out.items():
                if exact_map[k]:
                    assert rows == ref_outputs[k], f"mismatch on {k} ({label}): {rows[:5]} vs PG18 {ref_outputs[k][:5]}"
                else:
                    assert len(rows) == len(ref_outputs[k]), f"len mismatch on {k} ({label}): {len(rows)} vs PG18 {len(ref_outputs[k])}"

    summary = {
        "turns": TURNS,
        "queries": {},
        "vm_hwm_mb": {
            "main": round(statistics.median(hwm_samples["main"]), 1),
            "pr": round(statistics.median(hwm_samples["pr"]), 1),
        },
    }

    log(f"\n| Query (median of {TURNS} turns) | main ms | PR ms | speedup | PG18 ms |")
    log("|---|---:|---:|---:|---:|")
    for name, _, _, _ in QUERIES:
        m = round(statistics.median(samples["main"][name]), 3)
        p = round(statistics.median(samples["pr"][name]), 3)
        g = round(statistics.median(samples["pg18"][name]), 3)
        sp = round(m / p, 2) if p > 0 else None
        summary["queries"][name] = {"main_ms": m, "pr_ms": p, "pg18_ms": g, "speedup": sp}
        log(f"| `{name}` | {m:.3f} | {p:.3f} | {sp:.2f}x | {g:.3f} |")

    log(f"\nPeak VmHWM: main={summary['vm_hwm_mb']['main']} MB, pr={summary['vm_hwm_mb']['pr']} MB")
    (OUT_DIR / "summary.json").write_text(json.dumps(summary, indent=2))
    shutil.rmtree(WORK_DIR, ignore_errors=True)


if __name__ == "__main__":
    main()
