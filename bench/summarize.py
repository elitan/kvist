
import glob, json, statistics, sys

base_name, pr_name = sys.argv[1], sys.argv[2]

def load_merged(prefix):
    files = sorted(glob.glob(f"out/{prefix}_r*.json"))
    merged = {}
    for fn in files:
        with open(fn) as f:
            d = json.load(f)
        for k, v in d.items():
            cur = merged.setdefault(k, {"times": [], "rss_mb": 0.0, "sig": v.get("sig")})
            cur["times"].extend(v["times"])
            cur["rss_mb"] = max(cur["rss_mb"], v.get("rss_mb", 0.0))
            if "wall_ms" in v:
                cur.setdefault("walls", []).append(v["wall_ms"])
    return merged

base = load_merged(base_name)
pr = load_merged(pr_name)
pg = load_merged("pg18")

mismatches = []
lines = []
hdr = f"| {'Query':28s} | {base_name+' ms':>10s} | {pr_name+' ms':>10s} | {'Speedup':>8s} | {'PG18 ms':>9s} | {'Base MB':>7s} | {'PR MB':>7s} |"
sep = f"|{'-'*30}|{'-'*12}|{'-'*12}|{'-'*10}|{'-'*11}|{'-'*9}|{'-'*9}|"
lines.extend([hdr, sep])

for k in base.keys():
    bm = statistics.median(base[k]["times"])
    pm = statistics.median(pr[k]["times"])
    gm = statistics.median(pg[k]["times"]) if k in pg else 0.0
    ratio = bm / pm if pm > 0 else 0.0
    br = base[k]["rss_mb"]
    prr = pr[k]["rss_mb"]
    bs, ps, gs = base[k].get("sig"), pr[k].get("sig"), pg.get(k, {}).get("sig")
    if bs is not None and ps is not None and bs != ps:
        mismatches.append((k, "base!=pr", bs, ps))
    if gs is not None and ps is not None and gs != ps:
        if "lim20" not in k or gs[0] != ps[0]:
            mismatches.append((k, "pg!=pr", gs, ps))
    lines.append(f"| {k:28s} | {bm:10.2f} | {pm:10.2f} | {ratio:7.2f}x | {gm:9.2f} | {br:7.1f} | {prr:7.1f} |")

out = "\n".join(lines) + "\n"
if mismatches:
    out += "\nMISMATCHES:\n" + "\n".join(str(m) for m in mismatches) + "\n"
else:
    out += "\nResult verification: ALL queries match across base, PR, and PG 18.\n"
print(out)
with open("out/summary.md", "w") as f:
    f.write(out)
