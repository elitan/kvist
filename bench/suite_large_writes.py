import json
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (
    PgConn,
    count_auto_analyze_commits,
    dir_sizes,
    percentile,
    read_proc_metrics,
    start_kvist,
    stop_kvist,
    summarize,
)

PORT = 55432
ROUNDS = 5
TOTAL_ROWS = 1_000_000
BATCH_ROWS = 10_000  # 100 batches = 1,000,000 rows
SLOW_TAIL_S = 90     # 1 row/s for 90s afterwards

VARIANTS = [
    ("mainnoauto", "bin/mainnoauto/kvistdb", {}),
    ("mainauto_def", "bin/mainauto/kvistdb", {}),
    ("main102_0", "bin/main102/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}),
    ("main102_def", "bin/main102/kvistdb", {}),
]


def run_one_large_writes(bin_path, env_extra, tmp_root):
    run_dir = os.path.join(tmp_root, "run_lw")
    shutil.rmtree(run_dir, ignore_errors=True)
    proc, lf = start_kvist(bin_path, run_dir, PORT, env_extra)
    try:
        c = PgConn("127.0.0.1", PORT, timeout=180.0)
        c.query("SET statement_timeout = '180s'")
        c.query("""
            CREATE TABLE lw_t (
                id BIGINT PRIMARY KEY,
                grp INT NOT NULL,
                val INT NOT NULL,
                pad TEXT NOT NULL
            );
        """)
        cid0 = int(c.query("SELECT kvist_current_commit()")[0][0])

        # Phase 1: Insert 1,000,000 rows in 100 batches of 10,000 with brief pacing (0.2s per batch)
        # so the load spans ~25-35s and auto-ANALYZE can actually trigger mid-load AND post-load!
        m0 = read_proc_metrics(proc.pid)
        t_bulk0 = time.monotonic()
        batch_lats_ms = []
        nid = 1
        for _ in range(TOTAL_ROWS // BATCH_ROWS):
            tb0 = time.monotonic()
            end_id = nid + BATCH_ROWS - 1
            c.query(
                f"INSERT INTO lw_t SELECT i, (i % 500)::INT, (i % 10000)::INT, "
                f"'lw_' || lpad((i % 99999)::TEXT, 24, '0') FROM generate_series({nid}, {end_id}) i;"
            )
            dt_ms = (time.monotonic() - tb0) * 1000.0
            batch_lats_ms.append(dt_ms)
            nid = end_id + 1
            rem = 0.25 - (time.monotonic() - tb0)
            if rem > 0:
                time.sleep(rem)
        bulk_wall_s = round(time.monotonic() - t_bulk0, 3)
        m_bulk = read_proc_metrics(proc.pid)
        cid_bulk = int(c.query("SELECT kvist_current_commit()")[0][0])
        aa_bulk = count_auto_analyze_commits(run_dir, "main", since_commit_id=cid0, max_pages=20)

        # Phase 2: 1 row/s for SLOW_TAIL_S (90s) afterwards
        t_tail0 = time.monotonic()
        tail_lats_ms = []
        tail_writes = 0
        tail_snaps = []
        next_snap = 30.0
        while time.monotonic() - t_tail0 < SLOW_TAIL_S:
            ts0 = time.monotonic()
            c.query(f"INSERT INTO lw_t VALUES ({nid}, {nid % 500}, {nid % 10000}, 't_{nid:024d}')")
            tail_lats_ms.append((time.monotonic() - ts0) * 1000.0)
            nid += 1
            tail_writes += 1
            el = time.monotonic() - t_tail0
            if el >= next_snap:
                ms = read_proc_metrics(proc.pid)
                tail_snaps.append({
                    "sec": round(el, 1),
                    "cpu_s": round(ms.get("cpu_s", 0.0) - m_bulk.get("cpu_s", 0.0), 3),
                    "io_rchar_mb": round((ms.get("io_rchar", 0) - m_bulk.get("io_rchar", 0)) / 1e6, 2),
                })
                next_snap += 30.0
            rem = 1.0 - (time.monotonic() - ts0)
            if rem > 0:
                time.sleep(rem)

        m_end = read_proc_metrics(proc.pid)
        cid_end = int(c.query("SELECT kvist_current_commit()")[0][0])
        stats_cnt = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'lw_t'")[0][0])
        reltuples = float(c.query("SELECT reltuples FROM pg_catalog.pg_class WHERE relname = 'lw_t'")[0][0])
        c.close()

        aa_total = count_auto_analyze_commits(run_dir, "main", since_commit_id=cid0, max_pages=50)
        aa_tail = count_auto_analyze_commits(run_dir, "main", since_commit_id=cid_bulk, max_pages=50)
        sz_live = dir_sizes(run_dir)

        s_bl = sorted(batch_lats_ms)
        s_tl = sorted(tail_lats_ms)
        return {
            "bulk_wall_s": bulk_wall_s,
            "bulk_sql_sum_s": round(sum(batch_lats_ms) / 1000.0, 3),
            "bulk_batch_p50_ms": round(percentile(s_bl, 0.50), 2),
            "bulk_batch_p99_ms": round(percentile(s_bl, 0.99), 2),
            "bulk_batch_max_ms": round(s_bl[-1], 2),
            "bulk_cpu_s": round(m_bulk.get("cpu_s", 0.0) - m0.get("cpu_s", 0.0), 3),
            "bulk_io_rchar_mb": round((m_bulk.get("io_rchar", 0) - m0.get("io_rchar", 0)) / 1e6, 2),
            "bulk_io_read_bytes_mb": round((m_bulk.get("io_read_bytes", 0) - m0.get("io_read_bytes", 0)) / 1e6, 2),
            "bulk_io_wchar_mb": round((m_bulk.get("io_wchar", 0) - m0.get("io_wchar", 0)) / 1e6, 2),
            "bulk_aa_commits": aa_bulk["auto_analyze_count"],
            "tail_writes": tail_writes,
            "tail_p50_ms": round(percentile(s_tl, 0.50), 3) if s_tl else 0.0,
            "tail_p99_ms": round(percentile(s_tl, 0.99), 3) if s_tl else 0.0,
            "tail_max_ms": round(s_tl[-1], 3) if s_tl else 0.0,
            "tail_cpu_s": round(m_end.get("cpu_s", 0.0) - m_bulk.get("cpu_s", 0.0), 3),
            "tail_io_rchar_mb": round((m_end.get("io_rchar", 0) - m_bulk.get("io_rchar", 0)) / 1e6, 2),
            "tail_io_read_bytes_mb": round((m_end.get("io_read_bytes", 0) - m_bulk.get("io_read_bytes", 0)) / 1e6, 2),
            "tail_io_wchar_mb": round((m_end.get("io_wchar", 0) - m_bulk.get("io_wchar", 0)) / 1e6, 2),
            "tail_aa_commits": aa_tail["auto_analyze_count"],
            "total_cpu_s": round(m_end.get("cpu_s", 0.0) - m0.get("cpu_s", 0.0), 3),
            "total_io_rchar_mb": round((m_end.get("io_rchar", 0) - m0.get("io_rchar", 0)) / 1e6, 2),
            "total_io_wchar_mb": round((m_end.get("io_wchar", 0) - m0.get("io_wchar", 0)) / 1e6, 2),
            "total_commits": cid_end - cid0,
            "total_aa_commits": aa_total["auto_analyze_count"],
            "peak_hwm_mb": round(m_end.get("vm_hwm_kb", 0) / 1024.0, 2),
            "disk_live_mb": round(sz_live["total_bytes"] / 1e6, 2),
            "stats_cnt": stats_cnt,
            "reltuples": round(reltuples, 1),
            "tail_snaps": tail_snaps,
        }
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)


def main():
    tmp_root = tempfile.mkdtemp(prefix="kv502_lw_")
    os.makedirs("out", exist_ok=True)
    try:
        raw = {v[0]: [] for v in VARIANTS}
        for r in range(1, ROUNDS + 1):
            print(f"\n=== LARGE WRITES ROUND {r}/{ROUNDS} ===", flush=True)
            for vn, bp, ee in VARIANTS:
                rec = run_one_large_writes(bp, ee, tmp_root)
                raw[vn].append(rec)
                print(
                    f"  r={r} {vn:13s} bulk_sql={rec['bulk_sql_sum_s']:5.2f}s bulk_cpu={rec['bulk_cpu_s']:5.2f}s "
                    f"bulk_rchar={rec['bulk_io_rchar_mb']:6.2f}MB tail_cpu={rec['tail_cpu_s']:5.3f}s "
                    f"tail_rchar={rec['tail_io_rchar_mb']:6.2f}MB aa={rec['total_aa_commits']}(b={rec['bulk_aa_commits']},t={rec['tail_aa_commits']}) "
                    f"hwm={rec['peak_hwm_mb']:5.1f}MB",
                    flush=True,
                )

        summary = {}
        keys = [
            "bulk_wall_s", "bulk_sql_sum_s", "bulk_batch_p50_ms", "bulk_batch_p99_ms", "bulk_batch_max_ms",
            "bulk_cpu_s", "bulk_io_rchar_mb", "bulk_io_read_bytes_mb", "bulk_io_wchar_mb",
            "tail_p50_ms", "tail_p99_ms", "tail_max_ms",
            "tail_cpu_s", "tail_io_rchar_mb", "tail_io_read_bytes_mb", "tail_io_wchar_mb",
            "total_cpu_s", "total_io_rchar_mb", "total_io_wchar_mb", "peak_hwm_mb", "disk_live_mb", "reltuples",
        ]
        for vn, _, _ in VARIANTS:
            recs = raw[vn]
            summary[vn] = {k: summarize([x[k] for x in recs]) for k in keys}
            summary[vn]["total_aa_commits"] = [x["total_aa_commits"] for x in recs]
            summary[vn]["bulk_aa_commits"] = [x["bulk_aa_commits"] for x in recs]
            summary[vn]["tail_aa_commits"] = [x["tail_aa_commits"] for x in recs]
            summary[vn]["stats_cnt"] = [x["stats_cnt"] for x in recs]

        with open("out/large_writes_raw.json", "w") as f:
            json.dump(raw, f, indent=2)
        with open("out/large_writes_summary.json", "w") as f:
            json.dump(summary, f, indent=2)
        print("\n=== SUITE large_writes DONE ===", flush=True)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
