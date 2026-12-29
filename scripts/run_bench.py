#!/usr/bin/env python3
import csv, os, re, shutil, subprocess, time
from collections import defaultdict
from pathlib import Path

ROOT = Path.cwd()
OUT = ROOT / "out"
WORK = ROOT / "work"
SQL_DIR = WORK / "sql"
LOG_DIR = Path("/dev/shm/kvist_feedtie_logs")
OUT.mkdir(parents=True, exist_ok=True)
SQL_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

SEED_SQL = """
CREATE TABLE feed (
    id INT8 PRIMARY KEY,
    user_id INT4 NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL
);

-- Regular users 1..200: 100 distinct-timestamp rows each (20,000 rows)
INSERT INTO feed
    SELECT i,
           (i % 200) + 1,
           TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval,
           'post_' || i,
           repeat('x', 40)
    FROM generate_series(1, 20000) i;

-- user 905: tie group of 5 + 25 older rows
INSERT INTO feed
    SELECT 100000 + i, 905,
           CASE WHEN i <= 5 THEN TIMESTAMPTZ '2026-01-01 00:00:00+00'
                ELSE TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval END,
           't5_' || i, repeat('x', 40)
    FROM generate_series(1, 30) i;

-- user 933: tie group of 33 (just over MAX_TIE_GROUP=32) + 25 older rows
INSERT INTO feed
    SELECT 110000 + i, 933,
           CASE WHEN i <= 33 THEN TIMESTAMPTZ '2026-01-01 00:00:00+00'
                ELSE TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval END,
           't33_' || i, repeat('x', 40)
    FROM generate_series(1, 58) i;

-- user 910: tie group of 100 + 25 older rows
INSERT INTO feed
    SELECT 120000 + i, 910,
           CASE WHEN i <= 100 THEN TIMESTAMPTZ '2026-01-01 00:00:00+00'
                ELSE TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval END,
           't100_' || i, repeat('x', 40)
    FROM generate_series(1, 125) i;

-- user 920: tie group of 200 + 25 older rows
INSERT INTO feed
    SELECT 130000 + i, 920,
           CASE WHEN i <= 200 THEN TIMESTAMPTZ '2026-01-01 00:00:00+00'
                ELSE TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval END,
           't200_' || i, repeat('x', 40)
    FROM generate_series(1, 225) i;

-- user 950: tie group of 5,000 + 25 older rows
INSERT INTO feed
    SELECT 200000 + i, 950,
           CASE WHEN i <= 5000 THEN TIMESTAMPTZ '2026-01-01 00:00:00+00'
                ELSE TIMESTAMPTZ '2025-01-01 00:00:00+00' + (i || ' seconds')::interval END,
           't5000_' || i, repeat('x', 40)
    FROM generate_series(1, 5025) i;

-- user 940: 5 consecutive tie groups of 40 rows each (200 rows -> LIMIT 100 switches 3 times)
INSERT INTO feed
    SELECT 300000 + i, 940,
           TIMESTAMPTZ '2026-01-01 00:00:00+00' + (((i - 1) / 40) || ' days')::interval,
           'g40_' || i, repeat('x', 40)
    FROM generate_series(1, 200) i;

CREATE INDEX idx_feed_user_created ON feed (user_id, created_at);

CREATE TABLE kv (id INT8 PRIMARY KEY, v TEXT NOT NULL);
INSERT INTO kv SELECT i, 'val_' || i FROM generate_series(1, 20000) i;

ANALYZE feed;
ANALYZE kv;
"""

SCRIPTS = {
    "tie_5":           "\\set uid 905\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "tie_33":          "\\set uid 933\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "tie_100":         "\\set uid 910\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "tie_200":         "\\set uid 920\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "tie_5000":        "\\set uid 950\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "tie_5000_off100": "\\set uid 950\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20 OFFSET 100;\n",
    "groups40_lim100": "\\set uid 940\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 100;\n",
    "feed_desc_lim20": "\\set uid random(1, 200)\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at DESC LIMIT 20;\n",
    "feed_asc_lim20":  "\\set uid random(1, 200)\nSELECT id, created_at, title FROM feed WHERE user_id = :uid ORDER BY created_at ASC LIMIT 20;\n",
    "fast_pk":         "\\set id random(1, 20000)\nSELECT v FROM kv WHERE id = :id;\n",
}

for name, content in SCRIPTS.items():
    (SQL_DIR / f"{name}.sql").write_text(content)

QUERIES = [
    "tie_5", "tie_33", "tie_100", "tie_200", "tie_5000", "tie_5000_off100",
    "groups40_lim100", "feed_desc_lim20", "feed_asc_lim20", "fast_pk",
]
CASES = [(q, c) for q in QUERIES for c in (1, 8)]

def start_kvist(name, binary, port):
    ddir = WORK / f"data_{name}"
    if ddir.exists():
        shutil.rmtree(ddir)
    ddir.mkdir(parents=True, exist_ok=True)
    lf = open(WORK / f"{name}.log", "w")
    proc = subprocess.Popen(
        [str(binary), "--listen", f"127.0.0.1:{port}", "--no-password", "--data-dir", str(ddir)],
        stdout=lf, stderr=lf,
    )
    for _ in range(100):
        r = subprocess.run(
            ["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-d", "postgres", "-c", "SELECT 1"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        if r.returncode == 0:
            return proc, lf
        time.sleep(0.1)
    raise RuntimeError(f"Failed to start {name}")

def run_pgbench(port, query, clients, dur_s, sample=True):
    threads = 1 if clients == 1 else 4
    sql_path = SQL_DIR / f"{query}.sql"
    for f in LOG_DIR.glob("pgbench_log*"):
        f.unlink()
    cmd = ["pgbench", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-n",
           "-M", "prepared", "-c", str(clients), "-j", str(threads), "-T", str(dur_s)]
    if sample:
        sr = "0.05" if clients == 1 else "0.01"
        cmd += ["-l", f"--log-prefix={LOG_DIR}/pgbench_log", f"--sampling-rate={sr}"]
    cmd += ["-f", str(sql_path), "postgres"]
    p = subprocess.run(cmd, capture_output=True, text=True, check=True)
    tps = float(re.search(r"tps = ([0-9.]+)", p.stdout).group(1))
    lat = float(re.search(r"latency average = ([0-9.]+) ms", p.stdout).group(1))
    lats = []
    if sample:
        for f in LOG_DIR.glob("pgbench_log*"):
            with open(f) as fh:
                for line in fh:
                    parts = line.split()
                    if len(parts) >= 3:
                        lats.append(int(parts[2]) / 1000.0)
        lats.sort()
    p50 = lats[int(len(lats) * 0.50)] if lats else lat
    p99 = lats[min(len(lats) - 1, int(len(lats) * 0.99))] if lats else lat
    return tps, lat, p50, p99

p_main, lf_main = start_kvist("mainfeed", ROOT / "bin/mainfeed/kvistdb", 15432)
p_tie, lf_tie = start_kvist("feedtie", ROOT / "bin/feedtie/kvistdb", 15433)
PORTS = {"mainfeed": 15432, "feedtie": 15433, "pg18": 5432}

try:
    print("Seeding mainfeed, feedtie, and pg18...", flush=True)
    for eng, port in PORTS.items():
        t0 = time.time()
        subprocess.run(
            ["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1"],
            input=SEED_SQL, text=True, check=True, stdout=subprocess.DEVNULL,
        )
        print(f"  seeded {eng} in {time.time()-t0:.1f}s", flush=True)

    print("Warmup pass...", flush=True)
    for q in QUERIES:
        for eng in ("mainfeed", "feedtie", "pg18"):
            run_pgbench(PORTS[eng], q, 1, 1, sample=False)
    print("Warmup complete.", flush=True)

    raw = []
    TURNS = 9
    for turn in range(1, TURNS + 1):
        base_order = ["mainfeed", "feedtie", "pg18"]
        shift = (turn - 1) % 3
        order = base_order[shift:] + base_order[:shift]
        print(f"=== Turn {turn}/{TURNS} ({order}) ===", flush=True)
        for eng in order:
            for q, c in CASES:
                tps, lat, p50, p99 = run_pgbench(PORTS[eng], q, c, 2, sample=True)
                raw.append((turn, eng, q, c, tps, lat, p50, p99))

    with open(OUT / "raw.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["turn", "engine", "query", "clients", "tps", "lat_avg_ms", "p50_ms", "p99_ms"])
        for r in raw:
            w.writerow(r)

    by_key = defaultdict(list)
    for r in raw:
        by_key[(r[1], r[2], r[3])].append((r[4], r[6], r[7]))

    def med(vals):
        s = sorted(vals)
        return s[len(s) // 2]

    lines = [
        "## PR #487 Benchmark (`mainfeed` `ff9eb4366` vs `feedtie` `943c58d1d` vs PG 18, 9 rotating turns)",
        "| query | c | mainfeed stmts/s | feedtie stmts/s | vs base | pg18 stmts/s | feedtie/pg18 | base p50/p99 | feedtie p50/p99 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for q, c in CASES:
        b = by_key[("mainfeed", q, c)]
        t = by_key[("feedtie", q, c)]
        p = by_key[("pg18", q, c)]
        bt, bp50, bp99 = med([x[0] for x in b]), med([x[1] for x in b]), med([x[2] for x in b])
        tt, tp50, tp99 = med([x[0] for x in t]), med([x[1] for x in t]), med([x[2] for x in t])
        pt = med([x[0] for x in p])
        ratio = tt / bt
        pct = (ratio - 1.0) * 100.0
        delta = f"{ratio:.2f}x ({pct:+.1f}%)" if ratio >= 1.2 else f"{pct:+.1f}%"
        lines.append(f"| {q} | {c} | {bt:.0f} | {tt:.0f} | {delta} | {pt:.0f} | {tt/pt:.2f}x | {bp50:.2f}/{bp99:.2f} | {tp50:.2f}/{tp99:.2f} |")

    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary)
    print(summary, flush=True)
finally:
    for proc, lf in [(p_main, lf_main), (p_tie, lf_tie)]:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        lf.close()
