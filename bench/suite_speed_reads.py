import concurrent.futures
import json
import os
import random
import shutil
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (
    PgConn,
    copy_data_dir,
    count_auto_analyze_commits,
    percentile,
    read_proc_metrics,
    start_kvist,
    stop_kvist,
    summarize,
)

PORT = 55432
ROUNDS = 7
DURATION_S = 15.0

VARIANTS = [
    ("mainnoauto", "bin/mainnoauto/kvistdb", {}),
    ("main102_0", "bin/main102/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}),
    ("main102_def", "bin/main102/kvistdb", {}),
]


def init_reads_base(base_dir: str):
    proc, lf = start_kvist("bin/main102/kvistdb", base_dir, PORT, {"KVIST_AUTO_ANALYZE": "0"})
    try:
        t0 = time.monotonic()
        c = PgConn("127.0.0.1", PORT, timeout=180.0)
        c.query("SET statement_timeout = '180s'")
        c.query("""
            CREATE TABLE rd_t (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                val INT NOT NULL,
                pad TEXT NOT NULL
            );
            CREATE INDEX idx_rd_grp ON rd_t (grp);
        """)
        c.query("""
            INSERT INTO rd_t
            SELECT i, (i % 500)::INT, (i % 10000)::INT, 'p_' || lpad((i % 99999)::TEXT, 32, '0')
            FROM generate_series(1, 500000) i;
        """)
        cnt = int(c.query("SELECT count(*) FROM rd_t")[0][0])
        cid = int(c.query("SELECT kvist_current_commit()")[0][0])
        c.close()
        print(f"[init reads] rows={cnt} head={cid} in {time.monotonic()-t0:.1f}s", flush=True)
        return cid
    finally:
        stop_kvist(proc, lf)


def run_one_point_reads(bin_path, env_extra, base_dir, base_cid, clients: int, with_writer: bool, tmp_root: str):
    run_dir = os.path.join(tmp_root, "run_rd")
    copy_data_dir(base_dir, run_dir)
    proc, lf = start_kvist(bin_path, run_dir, PORT, env_extra)
    try:
        p_before = read_proc_metrics(proc.pid)
        stop_evt = threading.Event()
        start_mono = time.monotonic()
        lats = []
        win_lats = [[] for _ in range(8)]
        lock = threading.Lock()
        writes_done = [0]
        errors = [0]

        def slow_writer():
            wc = PgConn("127.0.0.1", PORT, timeout=30.0)
            wc.query("SET statement_timeout = '15s'")
            nid = 500_001
            try:
                while not stop_evt.is_set():
                    try:
                        if nid % 2 == 0:
                            wc.query(f"INSERT INTO rd_t VALUES ({nid}, {nid % 500}, {nid % 10000}, 'sw_{nid:032d}')")
                        else:
                            tid = (nid * 7919) % 500_000 + 1
                            wc.query(f"UPDATE rd_t SET val = {(nid * 13) % 10000} WHERE id = {tid}")
                        nid += 1
                        writes_done[0] += 1
                    except Exception:
                        pass
                    stop_evt.wait(0.2)
            finally:
                wc.close()

        def reader(rid: int):
            rng = random.Random(2000 + rid)
            rc = PgConn("127.0.0.1", PORT, timeout=60.0)
            rc.query("SET statement_timeout = '30s'")
            local_all = []
            local_win = {}
            try:
                while not stop_evt.is_set():
                    t1 = time.monotonic()
                    el = t1 - start_mono
                    if el >= DURATION_S:
                        break
                    w = min(int(el // 2.0), 7)
                    try:
                        k = rng.randint(1, 500_000)
                        rc.query(f"SELECT id, grp, val, pad FROM rd_t WHERE id = {k}")
                        dt = (time.monotonic() - t1) * 1000.0
                        local_all.append(dt)
                        local_win.setdefault(w, []).append(dt)
                    except Exception:
                        with lock:
                            errors[0] += 1
            finally:
                rc.close()
            with lock:
                lats.extend(local_all)
                for w, vals in local_win.items():
                    win_lats[w].extend(vals)

        wt = None
        if with_writer:
            wt = threading.Thread(target=slow_writer, daemon=True)
            wt.start()
        with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as ex:
            futs = [ex.submit(reader, i) for i in range(clients)]
            time.sleep(DURATION_S)
            stop_evt.set()
            for f in futs:
                f.result()
        if wt is not None:
            wt.join(timeout=5.0)

        p_after = read_proc_metrics(proc.pid)
        c = PgConn("127.0.0.1", PORT, timeout=30.0)
        stats_cnt = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'rd_t'")[0][0])
        c.close()
        aa_info = count_auto_analyze_commits(run_dir, "main", since_commit_id=base_cid, max_pages=20)

        sl = sorted(lats)
        n = len(sl)
        wins = []
        for widx, wl in enumerate(win_lats):
            sw = sorted(wl)
            wins.append({
                "sec": widx * 2,
                "qps": round(len(sw) / 2.0, 2),
                "p50_ms": round(percentile(sw, 0.50), 3) if sw else 0.0,
                "p99_ms": round(percentile(sw, 0.99), 3) if sw else 0.0,
                "max_ms": round(sw[-1], 3) if sw else 0.0,
            })
        return {
            "qps": round(n / DURATION_S, 2),
            "queries": n,
            "p50_ms": round(percentile(sl, 0.50), 3) if sl else 0.0,
            "p99_ms": round(percentile(sl, 0.99), 3) if sl else 0.0,
            "max_ms": round(sl[-1], 3) if sl else 0.0,
            "writes_done": writes_done[0],
            "errors": errors[0],
            "cpu_s": round(p_after.get("cpu_s", 0.0) - p_before.get("cpu_s", 0.0), 3),
            "io_rchar_mb": round((p_after.get("io_rchar", 0) - p_before.get("io_rchar", 0)) / 1e6, 2),
            "stats_cnt": stats_cnt,
            "aa_commits": aa_info["auto_analyze_count"],
            "windows_2s": wins,
        }
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)


def main():
    tmp_root = tempfile.mkdtemp(prefix="kv502_rd_")
    os.makedirs("out", exist_ok=True)
    try:
        base_dir = os.path.join(tmp_root, "base_rd")
        base_cid = init_reads_base(base_dir)
        cases = [
            ("point_1c_ro", 1, False),
            ("point_8c_ro", 8, False),
            ("point_32c_ro", 32, False),
            ("point_1c_sloww", 1, True),
            ("point_8c_sloww", 8, True),
            ("point_32c_sloww", 32, True),
        ]
        raw = {c[0]: {v[0]: [] for v in VARIANTS} for c in cases}

        for r in range(1, ROUNDS + 1):
            print(f"\n=== POINT READS ROUND {r}/{ROUNDS} ===", flush=True)
            for cname, clients, with_w in cases:
                for vn, bp, ee in VARIANTS:
                    rec = run_one_point_reads(bp, ee, base_dir, base_cid, clients, with_w, tmp_root)
                    raw[cname][vn].append(rec)
                    print(
                        f"  r={r} {cname:16s} {vn:12s} qps={rec['qps']:8.1f} p50={rec['p50_ms']:5.2f}ms "
                        f"p99={rec['p99_ms']:6.2f}ms max={rec['max_ms']:7.2f}ms aa={rec['aa_commits']} stats={rec['stats_cnt']}",
                        flush=True,
                    )

        summary = {}
        for cname in raw:
            summary[cname] = {}
            for vn, _, _ in VARIANTS:
                recs = raw[cname][vn]
                summary[cname][vn] = {
                    k: summarize([x[k] for x in recs])
                    for k in ["qps", "p50_ms", "p99_ms", "max_ms", "cpu_s", "io_rchar_mb"]
                }
                summary[cname][vn]["aa_commits"] = [x["aa_commits"] for x in recs]
                summary[cname][vn]["stats_cnt"] = [x["stats_cnt"] for x in recs]

        with open("out/speed_reads_raw.json", "w") as f:
            json.dump(raw, f, indent=2)
        with open("out/speed_reads_summary.json", "w") as f:
            json.dump(summary, f, indent=2)
        print("\n=== SUITE speed_reads DONE ===", flush=True)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
