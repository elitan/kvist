import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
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
DURATION = 16
SCALE = 10  # 1,000,000 rows in pgbench_accounts

VARIANTS = [
    ("mainnoauto", "bin/mainnoauto/kvistdb", {}),
    ("main102_0", "bin/main102/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}),
    ("main102_def", "bin/main102/kvistdb", {}),
]


def init_pgbench_base(base_dir: str):
    proc, lf = start_kvist("bin/main102/kvistdb", base_dir, PORT, {"KVIST_AUTO_ANALYZE": "0"})
    try:
        t0 = time.monotonic()
        cmd = [
            "pgbench",
            "-h", "127.0.0.1",
            "-p", str(PORT),
            "-U", "main",
            "-d", "postgres",
            "-i",
            "-s", str(SCALE),
            "-I", "dtgp",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        if res.returncode != 0:
            raise RuntimeError(f"pgbench -i failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}")
        c = PgConn("127.0.0.1", PORT, timeout=120.0)
        cnt = int(c.query("SELECT count(*) FROM pgbench_accounts")[0][0])
        cid = int(c.query("SELECT kvist_current_commit()")[0][0])
        c.close()
        print(f"[init pgbench] rows={cnt} head={cid} in {time.monotonic()-t0:.1f}s", flush=True)
        return cid
    finally:
        stop_kvist(proc, lf)


def parse_pgbench_logs(log_prefix: str):
    lats_ms = []
    buckets = {}
    t_min = None
    for path in glob.glob(f"{log_prefix}*"):
        with open(path, "r") as f:
            for line in f:
                parts = line.split()
                if len(parts) < 6:
                    continue
                lat_ms = int(parts[2]) / 1000.0
                ts = float(parts[4]) + float(parts[5]) / 1e6
                if t_min is None or ts < t_min:
                    t_min = ts
                lats_ms.append((ts, lat_ms))
    if not lats_ms:
        return {"p50_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0, "samples": 0, "windows_2s": []}
    just_lats = sorted(x[1] for x in lats_ms)
    for ts, lat in lats_ms:
        b = int((ts - t_min) // 2.0)
        buckets.setdefault(b, []).append(lat)
    windows = []
    for b in sorted(buckets):
        bl = sorted(buckets[b])
        windows.append({
            "sec": b * 2,
            "n": len(bl),
            "p50_ms": round(percentile(bl, 0.50), 3),
            "p99_ms": round(percentile(bl, 0.99), 3),
            "max_ms": round(bl[-1], 3),
        })
    return {
        "p50_ms": round(percentile(just_lats, 0.50), 3),
        "p99_ms": round(percentile(just_lats, 0.99), 3),
        "max_ms": round(just_lats[-1], 3),
        "samples": len(just_lats),
        "windows_2s": windows,
    }


def run_one_pgbench(bin_path, env_extra, base_dir, base_cid, workload, clients, tmp_root):
    run_dir = os.path.join(tmp_root, "run_data")
    log_dir = os.path.join(tmp_root, "pgl")
    shutil.rmtree(log_dir, ignore_errors=True)
    os.makedirs(log_dir, exist_ok=True)
    copy_data_dir(base_dir, run_dir)

    proc, lf = start_kvist(bin_path, run_dir, PORT, env_extra)
    try:
        p_before = read_proc_metrics(proc.pid)
        threads = min(clients, 4)
        sample_rate = "1.0" if clients == 1 else "0.25"
        log_prefix = os.path.join(log_dir, "log")
        cmd = [
            "pgbench",
            "-h", "127.0.0.1",
            "-p", str(PORT),
            "-U", "main",
            "-d", "postgres",
            "-c", str(clients),
            "-j", str(threads),
            "-T", str(DURATION),
            "-n",
            "-P", "2",
            "-l",
            "--log-prefix", log_prefix,
            "--sampling-rate", sample_rate,
        ]
        if workload == "simple_update":
            cmd.append("-N")
        env = os.environ.copy()
        env["PGOPTIONS"] = "-c statement_timeout=30000"
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=DURATION + 60, env=env)
        p_after = read_proc_metrics(proc.pid)

        out = res.stdout + "\n" + res.stderr
        m_tps = re.search(r"tps\s*=\s*([0-9.]+)", out)
        m_lat = re.search(r"latency average\s*=\s*([0-9.]+)\s*ms", out)
        tps = float(m_tps.group(1)) if m_tps else 0.0
        avg_ms = float(m_lat.group(1)) if m_lat else 0.0

        c = PgConn("127.0.0.1", PORT, timeout=30.0)
        stats_cnt = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'pgbench_accounts'")[0][0])
        end_cid = int(c.query("SELECT kvist_current_commit()")[0][0])
        c.close()

        aa_info = count_auto_analyze_commits(run_dir, "main", since_commit_id=base_cid, max_pages=100)
        lat_stats = parse_pgbench_logs(log_prefix)

        return {
            "tps": round(tps, 2),
            "avg_ms": round(avg_ms, 3),
            "p50_ms": lat_stats["p50_ms"],
            "p99_ms": lat_stats["p99_ms"],
            "max_ms": lat_stats["max_ms"],
            "cpu_s": round(p_after.get("cpu_s", 0.0) - p_before.get("cpu_s", 0.0), 3),
            "io_rchar_mb": round((p_after.get("io_rchar", 0) - p_before.get("io_rchar", 0)) / 1e6, 2),
            "stats_cnt": stats_cnt,
            "aa_commits": aa_info["auto_analyze_count"],
            "commits_delta": end_cid - base_cid,
            "windows_2s": lat_stats["windows_2s"],
            "rc": res.returncode,
        }
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)
        shutil.rmtree(log_dir, ignore_errors=True)


def main():
    tmp_root = tempfile.mkdtemp(prefix="kv502_pgb_")
    os.makedirs("out", exist_ok=True)
    try:
        base_dir = os.path.join(tmp_root, "base_raw")
        base_cid = init_pgbench_base(base_dir)
        cases = [
            ("tpcb_1c", "tpcb", 1),
            ("tpcb_8c", "tpcb", 8),
            ("tpcb_32c", "tpcb", 32),
            ("simple_1c", "simple_update", 1),
            ("simple_8c", "simple_update", 8),
            ("simple_32c", "simple_update", 32),
        ]
        raw = {c[0]: {v[0]: [] for v in VARIANTS} for c in cases}

        for r in range(1, ROUNDS + 1):
            print(f"\n=== PGBENCH ROUND {r}/{ROUNDS} ===", flush=True)
            for cname, workload, clients in cases:
                for vn, bp, ee in VARIANTS:
                    rec = run_one_pgbench(bp, ee, base_dir, base_cid, workload, clients, tmp_root)
                    raw[cname][vn].append(rec)
                    print(
                        f"  r={r} {cname:12s} {vn:12s} tps={rec['tps']:8.1f} p50={rec['p50_ms']:5.2f}ms "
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
                    for k in ["tps", "avg_ms", "p50_ms", "p99_ms", "max_ms", "cpu_s", "io_rchar_mb"]
                }
                summary[cname][vn]["aa_commits"] = [x["aa_commits"] for x in recs]
                summary[cname][vn]["stats_cnt"] = [x["stats_cnt"] for x in recs]

        with open("out/speed_pgbench_raw.json", "w") as f:
            json.dump(raw, f, indent=2)
        with open("out/speed_pgbench_summary.json", "w") as f:
            json.dump(summary, f, indent=2)
        print("\n=== SUITE speed_pgbench DONE ===", flush=True)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
