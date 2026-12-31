import json
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (
    PgConn,
    admin_cmd,
    copy_data_dir,
    count_auto_analyze_commits,
    dir_sizes,
    read_proc_metrics,
    start_kvist,
    stop_kvist,
    summarize,
)

PORT = 55432
ROUNDS = 7

# ==================== 1. MEMORY & DISK READS (WIDE 1M TABLE, KVIST_CACHE_MB=128) ====================

def init_wide_1m_base(base_dir: str):
    proc, lf = start_kvist("bin/main102/kvistdb", base_dir, PORT, {"KVIST_AUTO_ANALYZE": "0", "KVIST_CACHE_MB": "128"})
    try:
        t0 = time.monotonic()
        c = PgConn("127.0.0.1", PORT, timeout=300.0)
        c.query("SET statement_timeout = '300s'")
        c.query("""
            CREATE TABLE wide_t (
                id INT PRIMARY KEY,
                c1 TEXT NOT NULL, c2 TEXT NOT NULL, c3 TEXT NOT NULL, c4 TEXT NOT NULL,
                c5 TEXT NOT NULL, c6 TEXT NOT NULL, c7 TEXT NOT NULL, c8 TEXT NOT NULL,
                c9 TEXT NOT NULL, c10 TEXT NOT NULL, c11 TEXT NOT NULL, c12 TEXT NOT NULL,
                n1 BIGINT NOT NULL, n2 BIGINT NOT NULL, n3 BIGINT NOT NULL, n4 BIGINT NOT NULL,
                f1 DOUBLE PRECISION NOT NULL, f2 DOUBLE PRECISION NOT NULL, f3 INT NOT NULL
            );
        """)
        batch = 100_000
        for start in range(1, 1_000_001, batch):
            end = start + batch - 1
            c.query(f"""
                INSERT INTO wide_t
                SELECT i,
                    'a_' || lpad((i % 100000)::TEXT, 50, 'x'),
                    'b_' || lpad(((i * 3) % 100000)::TEXT, 50, 'y'),
                    'c_' || lpad(((i * 7) % 100000)::TEXT, 50, 'z'),
                    'd_' || lpad(((i * 11) % 100000)::TEXT, 50, 'w'),
                    'e_' || lpad(((i * 13) % 100000)::TEXT, 50, 'v'),
                    'f_' || lpad(((i * 17) % 100000)::TEXT, 50, 'u'),
                    'g_' || lpad(((i * 19) % 100000)::TEXT, 50, 't'),
                    'h_' || lpad(((i * 23) % 100000)::TEXT, 50, 's'),
                    'i_' || lpad(((i * 29) % 100000)::TEXT, 50, 'r'),
                    'j_' || lpad(((i * 31) % 100000)::TEXT, 50, 'q'),
                    'k_' || lpad(((i * 37) % 100000)::TEXT, 50, 'p'),
                    'l_' || lpad(((i * 41) % 100000)::TEXT, 50, 'o'),
                    i::BIGINT, (i * 2)::BIGINT, (i % 1000)::BIGINT, (i % 50000)::BIGINT,
                    (i % 1000) * 1.25, (i % 500) * 0.75, (i % 100)::INT
                FROM generate_series({start}, {end}) i;
            """)
        cnt = int(c.query("SELECT count(*) FROM wide_t")[0][0])
        cid = int(c.query("SELECT kvist_current_commit()")[0][0])
        c.close()
        sz = dir_sizes(base_dir)
        print(f"[init wide_1m] rows={cnt} head={cid} disk_mb={sz['total_bytes']/1e6:.1f} in {time.monotonic()-t0:.1f}s", flush=True)
        return cid, sz["total_bytes"]
    finally:
        stop_kvist(proc, lf)


def run_mem_auto(bin_path, env_extra, base_dir, tmp_root, expect_auto: bool):
    run_dir = os.path.join(tmp_root, "run_mem_a")
    copy_data_dir(base_dir, run_dir)
    env = dict(env_extra)
    env["KVIST_CACHE_MB"] = "128"
    proc, lf = start_kvist(bin_path, run_dir, PORT, env)
    try:
        m0 = read_proc_metrics(proc.pid)
        c = PgConn("127.0.0.1", PORT, timeout=120.0)
        c.query("SET statement_timeout = '120s'")
        c.query(
            "INSERT INTO wide_t VALUES (1000001, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 1, 2, 3, 4, 1.0, 2.0, 3)"
        )
        peak_rss_kb = m0.get("vm_rss_kb", 0)
        peak_hwm_kb = m0.get("vm_hwm_kb", 0)
        t0 = time.monotonic()
        analyzed_at_s = None
        max_wait = 45.0 if expect_auto else 15.0
        while time.monotonic() - t0 < max_wait:
            m = read_proc_metrics(proc.pid)
            peak_rss_kb = max(peak_rss_kb, m.get("vm_rss_kb", 0))
            peak_hwm_kb = max(peak_hwm_kb, m.get("vm_hwm_kb", 0))
            if expect_auto and analyzed_at_s is None and (time.monotonic() - t0) >= 10.2:
                st = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'wide_t'")[0][0])
                if st > 0:
                    analyzed_at_s = round(time.monotonic() - t0, 2)
                    time.sleep(1.0)
                    m = read_proc_metrics(proc.pid)
                    peak_rss_kb = max(peak_rss_kb, m.get("vm_rss_kb", 0))
                    peak_hwm_kb = max(peak_hwm_kb, m.get("vm_hwm_kb", 0))
                    break
            time.sleep(0.1)
        m1 = read_proc_metrics(proc.pid)
        peak_rss_kb = max(peak_rss_kb, m1.get("vm_rss_kb", 0))
        peak_hwm_kb = max(peak_hwm_kb, m1.get("vm_hwm_kb", 0))
        stats_cnt = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'wide_t'")[0][0])
        reltuples = float(c.query("SELECT reltuples FROM pg_catalog.pg_class WHERE relname = 'wide_t'")[0][0])
        c.close()
        return {
            "baseline_rss_mb": round(m0.get("vm_rss_kb", 0) / 1024.0, 2),
            "peak_rss_mb": round(peak_rss_kb / 1024.0, 2),
            "peak_hwm_mb": round(peak_hwm_kb / 1024.0, 2),
            "end_rss_mb": round(m1.get("vm_rss_kb", 0) / 1024.0, 2),
            "cpu_s": round(m1.get("cpu_s", 0.0) - m0.get("cpu_s", 0.0), 3),
            "io_rchar_mb": round((m1.get("io_rchar", 0) - m0.get("io_rchar", 0)) / 1e6, 2),
            "io_read_bytes_mb": round((m1.get("io_read_bytes", 0) - m0.get("io_read_bytes", 0)) / 1e6, 2),
            "analyzed_at_s": analyzed_at_s,
            "stats_cnt": stats_cnt,
            "reltuples": round(reltuples, 1),
        }
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)


def run_mem_manual(bin_path, base_dir, tmp_root):
    run_dir = os.path.join(tmp_root, "run_mem_m")
    copy_data_dir(base_dir, run_dir)
    proc, lf = start_kvist(bin_path, run_dir, PORT, {"KVIST_AUTO_ANALYZE": "0", "KVIST_CACHE_MB": "128"})
    try:
        m0 = read_proc_metrics(proc.pid)
        c = PgConn("127.0.0.1", PORT, timeout=180.0)
        c.query("SET statement_timeout = '180s'")
        t0 = time.monotonic()
        c.query("ANALYZE wide_t;")
        dur_s = round(time.monotonic() - t0, 3)
        m1 = read_proc_metrics(proc.pid)
        stats_cnt = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'wide_t'")[0][0])
        reltuples = float(c.query("SELECT reltuples FROM pg_catalog.pg_class WHERE relname = 'wide_t'")[0][0])
        c.close()
        return {
            "baseline_rss_mb": round(m0.get("vm_rss_kb", 0) / 1024.0, 2),
            "peak_hwm_mb": round(m1.get("vm_hwm_kb", 0) / 1024.0, 2),
            "end_rss_mb": round(m1.get("vm_rss_kb", 0) / 1024.0, 2),
            "dur_s": dur_s,
            "cpu_s": round(m1.get("cpu_s", 0.0) - m0.get("cpu_s", 0.0), 3),
            "io_rchar_mb": round((m1.get("io_rchar", 0) - m0.get("io_rchar", 0)) / 1e6, 2),
            "io_read_bytes_mb": round((m1.get("io_read_bytes", 0) - m0.get("io_read_bytes", 0)) / 1e6, 2),
            "stats_cnt": stats_cnt,
            "reltuples": round(reltuples, 1),
        }
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)


def run_point1_memory(tmp_root):
    print("\n=== POINT 1: MEMORY & DISK READS (WIDE 1M TABLE, KVIST_CACHE_MB=128) ===", flush=True)
    base_dir = os.path.join(tmp_root, "base_wide")
    _, dbytes = init_wide_1m_base(base_dir)

    auto_variants = [
        ("mainnoauto", "bin/mainnoauto/kvistdb", {}, False),
        ("mainauto_def", "bin/mainauto/kvistdb", {}, True),
        ("main102_0", "bin/main102/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}, False),
        ("main102_def", "bin/main102/kvistdb", {}, True),
    ]
    manual_variants = [
        ("mainnoauto", "bin/mainnoauto/kvistdb"),
        ("mainauto", "bin/mainauto/kvistdb"),
        ("main102", "bin/main102/kvistdb"),
    ]
    auto_raw = {v[0]: [] for v in auto_variants}
    man_raw = {v[0]: [] for v in manual_variants}

    for r in range(1, ROUNDS + 1):
        print(f"-- Memory round {r}/{ROUNDS} --", flush=True)
        for vn, bp, ee, expect_a in auto_variants:
            rec = run_mem_auto(bp, ee, base_dir, tmp_root, expect_a)
            auto_raw[vn].append(rec)
            print(
                f"  [auto] r={r} {vn:13s} base={rec['baseline_rss_mb']:5.1f}MB hwm={rec['peak_hwm_mb']:6.1f}MB "
                f"rchar={rec['io_rchar_mb']:6.2f}MB cpu={rec['cpu_s']:5.3f}s at={rec['analyzed_at_s']}s "
                f"stats={rec['stats_cnt']} reltuples={rec['reltuples']}",
                flush=True,
            )
        for vn, bp in manual_variants:
            rec = run_mem_manual(bp, base_dir, tmp_root)
            man_raw[vn].append(rec)
            print(
                f"  [man ] r={r} {vn:13s} base={rec['baseline_rss_mb']:5.1f}MB hwm={rec['peak_hwm_mb']:6.1f}MB "
                f"rchar={rec['io_rchar_mb']:6.2f}MB dur={rec['dur_s']:5.3f}s cpu={rec['cpu_s']:5.3f}s reltuples={rec['reltuples']}",
                flush=True,
            )

    shutil.rmtree(base_dir, ignore_errors=True)
    summary = {"wide_disk_mb": round(dbytes / 1e6, 1), "auto": {}, "manual": {}}
    for vn, _, _, _ in auto_variants:
        recs = auto_raw[vn]
        summary["auto"][vn] = {
            k: summarize([x[k] for x in recs])
            for k in ["baseline_rss_mb", "peak_rss_mb", "peak_hwm_mb", "end_rss_mb", "cpu_s", "io_rchar_mb", "io_read_bytes_mb", "reltuples"]
        }
        summary["auto"][vn]["stats_cnt"] = [x["stats_cnt"] for x in recs]
        summary["auto"][vn]["analyzed_at_s"] = [x["analyzed_at_s"] for x in recs]
    for vn, _ in manual_variants:
        recs = man_raw[vn]
        summary["manual"][vn] = {
            k: summarize([x[k] for x in recs])
            for k in ["baseline_rss_mb", "peak_hwm_mb", "end_rss_mb", "dur_s", "cpu_s", "io_rchar_mb", "io_read_bytes_mb", "reltuples"]
        }
    return {"raw": {"auto": auto_raw, "manual": man_raw}, "summary": summary}


# ==================== 2. OLD BUG: BRANCH FROM OLD COMMIT, RESTART, WAIT ====================

def test_old_commit_branch_bug(bin_path: str, tmp_root: str, tag: str):
    d = os.path.join(tmp_root, f"bug_{tag}")
    shutil.rmtree(d, ignore_errors=True)
    res = {}
    # Step A: create table + 200 rows, wait for main auto-analyze so head advances past cid_before.
    proc, lf = start_kvist(bin_path, d, PORT, {})
    try:
        c = PgConn("127.0.0.1", PORT, timeout=30.0)
        c.query("CREATE TABLE t_bug (id INT PRIMARY KEY, v INT);")
        c.query("INSERT INTO t_bug SELECT i, i FROM generate_series(1, 200) i;")
        cid_before = int(c.query("SELECT kvist_current_commit()")[0][0])
        time.sleep(13.0)
        cid_after = int(c.query("SELECT kvist_current_commit()")[0][0])
        c.close()
        res["cid_before"] = cid_before
        res["cid_after"] = cid_after
    finally:
        stop_kvist(proc, lf)

    # Case 2A: Create branch from old commit, THEN restart, THEN wait 25s.
    proc, lf = start_kvist(bin_path, d, PORT, {})
    try:
        admin_cmd(d, {"op": "create", "name": "pitr_before_restart", "from": "main", "at_commit": cid_before})
        b0 = [b for b in admin_cmd(d, {"op": "list"}) if b["name"] == "pitr_before_restart"][0]["headCommit"]
    finally:
        stop_kvist(proc, lf)

    proc, lf = start_kvist(bin_path, d, PORT, {})
    try:
        # Case 2B: Also create a branch from old commit AFTER restart and wait 25s.
        time.sleep(1.0)
        admin_cmd(d, {"op": "create", "name": "pitr_after_restart", "from": "main", "at_commit": cid_before})
        b2_0 = [b for b in admin_cmd(d, {"op": "list"}) if b["name"] == "pitr_after_restart"][0]["headCommit"]
        time.sleep(25.0)
        bl = {b["name"]: b["headCommit"] for b in admin_cmd(d, {"op": "list"})}
        c_pre = admin_cmd(d, {"op": "commits", "name": "pitr_before_restart", "limit": 5})
        c_post = admin_cmd(d, {"op": "commits", "name": "pitr_after_restart", "limit": 5})
        res["before_restart_branch"] = {
            "head_before": b0,
            "head_after": bl["pitr_before_restart"],
            "mutated": b0 != bl["pitr_before_restart"],
            "top_commit": c_pre[0]["message"] if c_pre else None,
        }
        res["after_restart_branch"] = {
            "head_before": b2_0,
            "head_after": bl["pitr_after_restart"],
            "mutated": b2_0 != bl["pitr_after_restart"],
            "top_commit": c_post[0]["message"] if c_post else None,
        }
        # Case 2C: Now write 1 row to pitr_after_restart and confirm auto-analyze DOES trigger once written!
        cp = PgConn("127.0.0.1", PORT, user="pitr_after_restart", timeout=30.0)
        cp.query("INSERT INTO t_bug VALUES (999, 999);")
        cp.close()
        time.sleep(13.0)
        c_post_w = admin_cmd(d, {"op": "commits", "name": "pitr_after_restart", "limit": 5})
        res["after_write_triggers_aa"] = (c_post_w[0]["message"] == "AUTO ANALYZE") if c_post_w else False
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(d, ignore_errors=True)
    return res


def run_point2_bug(tmp_root):
    print("\n=== POINT 2: OLD COMMIT BRANCH BUG REGRESSION ===", flush=True)
    out = {
        "mainauto_old": test_old_commit_branch_bug("bin/mainauto/kvistdb", tmp_root, "old"),
        "main102_fixed": test_old_commit_branch_bug("bin/main102/kvistdb", tmp_root, "new"),
    }
    print(json.dumps(out, indent=2), flush=True)
    return out


# ==================== 3. STATS QUALITY + JOIN GAIN ====================

def parse_pg_array(val):
    if val is None or val == "{}":
        return []
    s = val.strip()
    if s.startswith("{") and s.endswith("}"):
        s = s[1:-1]
    if not s:
        return []
    out = []
    cur = []
    in_q = False
    esc = False
    for ch in s:
        if esc:
            cur.append(ch)
            esc = False
        elif ch == "\\" and in_q:
            esc = True
        elif ch == '"':
            in_q = not in_q
        elif ch == "," and not in_q:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    out.append("".join(cur))
    return out


def measure_stats_quality(bin_path: str, tmp_root: str, tag: str):
    d = os.path.join(tmp_root, f"stats_{tag}")
    shutil.rmtree(d, ignore_errors=True)
    proc, lf = start_kvist(bin_path, d, PORT, {"KVIST_AUTO_ANALYZE": "0"})
    try:
        c = PgConn("127.0.0.1", PORT, timeout=180.0)
        c.query("SET statement_timeout = '180s'")
        # 200,000 rows:
        # - id: unique sorted PK (1..200000)
        # - u_low: uniform 50 distinct values, 10% NULL
        # - u_med: uniform 5000 distinct values, 0% NULL
        # - skew_cat: heavy skew (70% 'hot_a', 15% 'hot_b', 5% 'hot_c', 5% NULL, 5% tail 1..500)
        # - sorted_grp: sorted monotonic buckets (floor((i-1)/2000) -> 100 groups, corr ~ +1.0)
        # - rev_sorted: reverse sorted (200000 - i, corr ~ -1.0)
        # - wide_pad: wide text (~2KB) to verify width capping doesn't blow memory or distort avg_width/null_frac
        c.query("""
            CREATE TABLE q_stats (
                id INT PRIMARY KEY,
                u_low INT,
                u_med INT,
                skew_cat TEXT,
                sorted_grp INT,
                rev_sorted INT,
                wide_pad TEXT
            );
        """)
        c.query("""
            INSERT INTO q_stats
            SELECT
                i,
                CASE WHEN i % 10 = 0 THEN NULL ELSE ((i * 2654435761) % 50)::INT END,
                ((i * 2654435761) % 5000)::INT,
                CASE
                    WHEN i % 20 = 0 THEN NULL
                    WHEN i % 20 <= 14 THEN 'hot_a'
                    WHEN i % 20 <= 17 THEN 'hot_b'
                    WHEN i % 20 = 18 THEN 'hot_c'
                    ELSE 'tail_' || (i % 500)
                END,
                ((i - 1) / 2000)::INT,
                (200000 - i)::INT,
                CASE WHEN i % 4 = 0 THEN NULL ELSE repeat('w', 2000) || (i % 10)::TEXT END
            FROM generate_series(1, 200000) i;
        """)

        # Exact ground truth
        exact_rows = int(c.query("SELECT count(*) FROM q_stats")[0][0])
        exact = {"row_count": exact_rows, "columns": {}}
        for col in ["id", "u_low", "u_med", "skew_cat", "sorted_grp", "rev_sorted", "wide_pad"]:
            r = c.query(
                f"SELECT COUNT(*), COUNT({col}), COUNT(DISTINCT {col}) FROM q_stats"
            )[0]
            tot, nn, nd = int(r[0]), int(r[1]), int(r[2])
            null_frac = round((tot - nn) / float(tot), 4)
            top3 = c.query(
                f"SELECT {col}, COUNT(*) AS cnt FROM q_stats WHERE {col} IS NOT NULL "
                f"GROUP BY {col} ORDER BY cnt DESC, {col} ASC LIMIT 3"
            )
            exact["columns"][col] = {
                "null_frac": null_frac,
                "n_distinct": nd,
                "top3": [(x[0], round(int(x[1]) / float(tot), 4)) for x in top3],
            }

        t0 = time.monotonic()
        c.query("ANALYZE q_stats;")
        analyze_ms = round((time.monotonic() - t0) * 1000.0, 2)

        reltuples = float(c.query("SELECT reltuples FROM pg_catalog.pg_class WHERE relname = 'q_stats'")[0][0])
        pg_rows = c.query("""
            SELECT attname, null_frac, avg_width, n_distinct, most_common_vals, most_common_freqs, correlation
            FROM pg_catalog.pg_stats
            WHERE tablename = 'q_stats'
            ORDER BY attname
        """)
        est = {"row_count_est": round(reltuples, 1), "analyze_ms": analyze_ms, "columns": {}}
        for r in pg_rows:
            att = r[0]
            mcvs = parse_pg_array(r[4])
            mcf = [round(float(x), 4) for x in parse_pg_array(r[5])]
            nd_raw = float(r[3])
            nd_abs = round(-nd_raw * reltuples, 1) if nd_raw < 0 else round(nd_raw, 1)
            est["columns"][att] = {
                "null_frac": round(float(r[1]), 4),
                "avg_width": int(r[2]),
                "n_distinct_raw": round(nd_raw, 4),
                "n_distinct_abs": nd_abs,
                "top3_mcv": list(zip(mcvs[:3], mcf[:3])),
                "mcv_count": len(mcvs),
                "correlation": round(float(r[6]), 4),
            }
        c.close()
        return {"exact": exact, "estimated": est}
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(d, ignore_errors=True)


GAIN_QUERIES = {
    "q1_skewed_multi_idx": (
        "SELECT COUNT(*), SUM(amount) FROM orders WHERE status = 'completed' AND customer_id = 42"
    ),
    "q2_low_sel_vs_seqscan": (
        "SELECT COUNT(*), SUM(amount) FROM orders WHERE status = 'completed'"
    ),
    "q3_selective_join": (
        "SELECT COUNT(*), SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.region = 'eu' AND c.tier = 'vip'"
    ),
}


def run_one_join_gain(bin_path, env_extra, tmp_root):
    run_dir = os.path.join(tmp_root, "run_gain")
    shutil.rmtree(run_dir, ignore_errors=True)
    proc, lf = start_kvist(bin_path, run_dir, PORT, env_extra)
    try:
        c = PgConn("127.0.0.1", PORT, timeout=120.0)
        c.query("SET statement_timeout = '60s'")
        c.query("""
            CREATE TABLE customers (
                id INT PRIMARY KEY,
                tier TEXT NOT NULL,
                country TEXT NOT NULL
            );
            CREATE INDEX idx_cust_tier ON customers (tier);

            CREATE TABLE orders (
                id INT PRIMARY KEY,
                customer_id INT NOT NULL,
                status TEXT NOT NULL,
                region TEXT NOT NULL,
                amount INT NOT NULL
            );
            CREATE INDEX idx_orders_status ON orders (status);
            CREATE INDEX idx_orders_cust ON orders (customer_id);
            CREATE INDEX idx_orders_region ON orders (region);
        """)
        c.query("""
            INSERT INTO customers
            SELECT i, CASE WHEN i <= 200 THEN 'vip' ELSE 'standard' END,
                   CASE WHEN i % 5 = 0 THEN 'us' ELSE 'eu' END
            FROM generate_series(1, 50000) i;
        """)
        c.query("""
            INSERT INTO orders
            SELECT i,
                   ((i - 1) % 50000) + 1,
                   CASE WHEN i <= 190000 THEN 'completed' ELSE 'pending_' || (i % 500) END,
                   CASE WHEN i <= 160000 THEN 'eu' ELSE 'us' END,
                   (i % 1000) + 1
            FROM generate_series(1, 200000) i;
        """)
        time.sleep(14.0)
        st_o = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'orders'")[0][0])
        st_c = int(c.query("SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'customers'")[0][0])
        qres = {}
        for qname, sql in GAIN_QUERIES.items():
            plan_rows = c.query("EXPLAIN " + sql)
            plan = " | ".join(r[0] for r in plan_rows if r and r[0])
            ts = []
            last_row = None
            for _ in range(3):
                t0 = time.monotonic()
                rows = c.query(sql)
                ts.append((time.monotonic() - t0) * 1000.0)
                last_row = rows[0] if rows else None
            qres[qname] = {
                "median_ms": round(sorted(ts)[1], 3),
                "result": last_row,
                "plan": plan,
            }
        c.close()
        return {"stats_orders": st_o, "stats_cust": st_c, "queries": qres}
    finally:
        stop_kvist(proc, lf)
        shutil.rmtree(run_dir, ignore_errors=True)


def run_point3_stats_and_gain(tmp_root):
    print("\n=== POINT 3A: STATS QUALITY (UNIFORM / SKEWED / SORTED / WIDE) ===", flush=True)
    quality = {
        "mainauto_old": measure_stats_quality("bin/mainauto/kvistdb", tmp_root, "old"),
        "main102_new": measure_stats_quality("bin/main102/kvistdb", tmp_root, "new"),
    }
    print(json.dumps(quality, indent=2), flush=True)

    print("\n=== POINT 3B: JOIN / FILTER PLAN GAIN (7 ROUNDS) ===", flush=True)
    variants = [
        ("mainnoauto", "bin/mainnoauto/kvistdb", {}),
        ("main102_0", "bin/main102/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}),
        ("mainauto_def", "bin/mainauto/kvistdb", {}),
        ("main102_def", "bin/main102/kvistdb", {}),
    ]
    raw = {v[0]: [] for v in variants}
    for r in range(1, ROUNDS + 1):
        for vn, bp, ee in variants:
            rec = run_one_join_gain(bp, ee, tmp_root)
            raw[vn].append(rec)
            print(
                f"  r={r} {vn:13s} stats=({rec['stats_orders']},{rec['stats_cust']}) "
                f"q1={rec['queries']['q1_skewed_multi_idx']['median_ms']:6.2f}ms "
                f"q2={rec['queries']['q2_low_sel_vs_seqscan']['median_ms']:6.2f}ms "
                f"q3={rec['queries']['q3_selective_join']['median_ms']:6.2f}ms",
                flush=True,
            )
    gain_sum = {}
    for qname in GAIN_QUERIES:
        gain_sum[qname] = {}
        for vn, _, _ in variants:
            gain_sum[qname][vn] = {
                "ms": summarize([x["queries"][qname]["median_ms"] for x in raw[vn]]),
                "plan": raw[vn][-1]["queries"][qname]["plan"],
                "result": raw[vn][-1]["queries"][qname]["result"],
            }
    return {"quality": quality, "join_gain_summary": gain_sum, "join_gain_raw": raw}


def main():
    tmp_root = tempfile.mkdtemp(prefix="kv502_mbs_")
    os.makedirs("out", exist_ok=True)
    try:
        p2 = run_point2_bug(tmp_root)
        with open("out/point2_bug.json", "w") as f:
            json.dump(p2, f, indent=2)

        p3 = run_point3_stats_and_gain(tmp_root)
        with open("out/point3_stats_gain.json", "w") as f:
            json.dump(p3, f, indent=2)

        p1 = run_point1_memory(tmp_root)
        with open("out/point1_memory.json", "w") as f:
            json.dump(p1, f, indent=2)

        print("\n=== SUITE mem_bug_stats DONE ===", flush=True)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
