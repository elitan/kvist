import json
import os
import select
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import time
from pathlib import Path

CLK_TCK = os.sysconf("SC_CLK_TCK")


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("unexpected EOF from server")
        buf.extend(chunk)
    return bytes(buf)


class PgError(RuntimeError):
    pass


class PgConn:
    def __init__(self, host="127.0.0.1", port=5432, user="main", database="postgres", timeout=60.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.notifications = []
        params = f"user\x00{user}\x00database\x00{database}\x00\x00".encode("utf-8")
        body = struct.pack("!I", 196608) + params
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        self._read_until_ready()

    def _read_msg(self):
        hdr = _recv_exact(self.sock, 5)
        mtype = hdr[0:1]
        mlen = struct.unpack("!I", hdr[1:5])[0]
        payload = _recv_exact(self.sock, mlen - 4) if mlen > 4 else b""
        return mtype, payload

    def _parse_error(self, payload: bytes) -> str:
        fields = {}
        i = 0
        while i < len(payload) and payload[i] != 0:
            code = chr(payload[i])
            end = payload.index(0, i + 1)
            fields[code] = payload[i + 1 : end].decode("utf-8", "replace")
            i = end + 1
        return f"{fields.get('C', '')}: {fields.get('M', 'unknown error')}"

    def _parse_notify(self, payload: bytes):
        pid = struct.unpack("!i", payload[0:4])[0]
        parts = payload[4:].split(b"\x00")
        chan = parts[0].decode("utf-8", "replace") if len(parts) > 0 else ""
        msg = parts[1].decode("utf-8", "replace") if len(parts) > 1 else ""
        return (pid, chan, msg)

    def _parse_data_row(self, payload: bytes):
        ncols = struct.unpack("!H", payload[0:2])[0]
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
        return row

    def _read_until_ready(self):
        rows = []
        err = None
        while True:
            mtype, payload = self._read_msg()
            if mtype == b"D":
                rows.append(self._parse_data_row(payload))
            elif mtype == b"A":
                self.notifications.append(self._parse_notify(payload))
            elif mtype == b"E":
                err = self._parse_error(payload)
            elif mtype == b"Z":
                if err is not None:
                    raise PgError(err)
                return rows
            elif mtype in (b"R", b"S", b"K", b"T", b"C", b"I", b"N", b"1", b"2", b"n", b"t"):
                pass

    def query(self, sql: str):
        data = sql.encode("utf-8") + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
        return self._read_until_ready()

    def drain_notifications(self, wait_secs: float = 0.0):
        deadline = time.monotonic() + wait_secs
        while True:
            rem = max(0.0, deadline - time.monotonic())
            r, _, _ = select.select([self.sock], [], [], rem)
            if not r:
                break
            mtype, payload = self._read_msg()
            if mtype == b"A":
                self.notifications.append(self._parse_notify(payload))
            elif mtype == b"E":
                raise PgError(self._parse_error(payload))
            if time.monotonic() >= deadline:
                break
        out = list(self.notifications)
        self.notifications.clear()
        return out

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


def admin_cmd(data_dir: str, payload: dict):
    sock_path = os.path.join(data_dir, "kvistdb.sock")
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(60.0)
    try:
        s.connect(sock_path)
        s.sendall((json.dumps(payload) + "\n").encode("utf-8"))
        buf = bytearray()
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            buf.extend(chunk)
            if b"\n" in chunk:
                break
        line = bytes(buf).split(b"\n", 1)[0].decode("utf-8")
        resp = json.loads(line)
        if "ok" in resp:
            return resp["ok"]
        raise RuntimeError(f"admin error: {resp.get('error')}")
    finally:
        s.close()


def collect_commits(data_dir: str, branch: str = "main", since_commit_id: int = 0, max_pages: int = 400):
    commits = []
    before = None
    for _ in range(max_pages):
        req = {"op": "commits", "name": branch, "limit": 500}
        if before is not None:
            req["before_commit"] = before
        items = admin_cmd(data_dir, req)
        if not items:
            break
        reached_floor = False
        for c in items:
            cid = c.get("commitId", c.get("id", 0))
            if cid <= since_commit_id:
                reached_floor = True
                break
            commits.append(c)
        if reached_floor or len(items) < 500:
            break
        last_id = items[-1].get("commitId", items[-1].get("id"))
        if last_id is None or last_id == before:
            break
        before = last_id
    return commits


def count_auto_analyze_commits(data_dir: str, branch: str = "main", since_commit_id: int = 0, max_pages: int = 400):
    commits = collect_commits(data_dir, branch=branch, since_commit_id=since_commit_id, max_pages=max_pages)
    aa = [c for c in commits if c.get("message") == "AUTO ANALYZE"]
    return {
        "commits_scanned": len(commits),
        "auto_analyze_count": len(aa),
        "auto_analyze_timestamps_ms": [c.get("timestampMs") for c in reversed(aa)],
        "auto_analyze_commit_ids": [c.get("commitId") for c in reversed(aa)],
    }


def read_proc_metrics(pid: int) -> dict:
    m = {}
    try:
        with open(f"/proc/{pid}/stat", "r") as f:
            raw = f.read()
        rparen = raw.rfind(")")
        fields = raw[rparen + 2 :].split()
        # fields[0] is state (field 3 in proc(5)):
        # minflt=10 (idx 7), majflt=12 (idx 9), utime=14 (idx 11), stime=15 (idx 12), num_threads=20 (idx 17)
        m["minflt"] = int(fields[7])
        m["majflt"] = int(fields[9])
        m["utime_s"] = int(fields[11]) / CLK_TCK
        m["stime_s"] = int(fields[12]) / CLK_TCK
        m["cpu_s"] = m["utime_s"] + m["stime_s"]
        m["threads"] = int(fields[17])
    except Exception:
        pass
    try:
        with open(f"/proc/{pid}/status", "r") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    m["vm_rss_kb"] = int(line.split()[1])
                elif line.startswith("VmHWM:"):
                    m["vm_hwm_kb"] = int(line.split()[1])
    except Exception:
        pass
    # Sum context switches across all threads in /proc/<pid>/task/*/status
    vol = 0
    invol = 0
    try:
        for tid in os.listdir(f"/proc/{pid}/task"):
            try:
                with open(f"/proc/{pid}/task/{tid}/status", "r") as f:
                    for line in f:
                        if line.startswith("voluntary_ctxt_switches:"):
                            vol += int(line.split()[1])
                        elif line.startswith("nonvoluntary_ctxt_switches:"):
                            invol += int(line.split()[1])
            except FileNotFoundError:
                pass
    except Exception:
        pass
    m["vol_ctxt"] = vol
    m["invol_ctxt"] = invol
    m["total_ctxt"] = vol + invol
    try:
        with open(f"/proc/{pid}/io", "r") as f:
            for line in f:
                k, v = line.strip().split(":", 1)
                m[f"io_{k}"] = int(v.strip())
    except Exception:
        pass
    return m


def dir_sizes(data_dir: str) -> dict:
    total = 0
    wal = 0
    data = 0
    files = {}
    for root, _, fnames in os.walk(data_dir):
        for fn in fnames:
            p = os.path.join(root, fn)
            try:
                st = os.lstat(p)
                if not os.path.isfile(p):
                    continue
                sz = st.st_size
                total += sz
                rel = os.path.relpath(p, data_dir)
                files[rel] = sz
                low = fn.lower()
                if "wal" in low:
                    wal += sz
                elif "data" in low or "page" in low or low.endswith(".db") or low.endswith(".kvist"):
                    data += sz
            except OSError:
                pass
    return {"total_bytes": total, "wal_bytes": wal, "data_bytes": data, "files": files}


def start_kvist(bin_path: str, data_dir: str, port: int = 55432, env_extra: dict = None, log_path: str = None):
    os.makedirs(data_dir, exist_ok=True)
    env = os.environ.copy()
    env.pop("KVIST_AUTO_ANALYZE", None)
    env.pop("KVIST_CACHE_MB", None)
    if env_extra:
        for k, v in env_extra.items():
            if v is None:
                env.pop(k, None)
            else:
                env[k] = str(v)
    log_file = open(log_path or os.path.join(data_dir, "server.log"), "wb")
    proc = subprocess.Popen(
        [bin_path, "--data-dir", data_dir, "--listen", f"127.0.0.1:{port}", "--no-password"],
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    deadline = time.monotonic() + 30.0
    last_err = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            log_file.close()
            raise RuntimeError(f"kvistdb exited early with code {proc.returncode}")
        try:
            c = PgConn("127.0.0.1", port, timeout=2.0)
            c.query("SELECT 1")
            c.close()
            return proc, log_file
        except Exception as e:
            last_err = e
            time.sleep(0.1)
    stop_kvist(proc, log_file)
    raise RuntimeError(f"kvistdb failed to become ready: {last_err}")


def stop_kvist(proc, log_file=None):
    if proc is not None and proc.poll() is None:
        try:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    if log_file is not None:
        try:
            log_file.close()
        except Exception:
            pass


def copy_data_dir(src: str, dst: str):
    if os.path.exists(dst):
        shutil.rmtree(dst)
    os.makedirs(dst, exist_ok=True)
    for name in os.listdir(src):
        if name in ("kvistdb.sock", "kvistdb.lock", "server.log"):
            continue
        sp = os.path.join(src, name)
        dp = os.path.join(dst, name)
        if os.path.isdir(sp):
            shutil.copytree(sp, dp)
        else:
            shutil.copy2(sp, dp)


def percentile(sorted_vals, p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    idx = (len(sorted_vals) - 1) * p
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def summarize(vals) -> dict:
    s = sorted(float(x) for x in vals)
    if not s:
        return {"n": 0, "median": 0.0, "p25": 0.0, "p75": 0.0, "iqr": 0.0, "min": 0.0, "max": 0.0, "mean": 0.0}
    p25 = percentile(s, 0.25)
    p75 = percentile(s, 0.75)
    return {
        "n": len(s),
        "median": round(statistics.median(s), 4),
        "p25": round(p25, 4),
        "p75": round(p75, 4),
        "iqr": round(p75 - p25, 4),
        "min": round(s[0], 4),
        "max": round(s[-1], 4),
        "mean": round(statistics.fmean(s), 4),
    }


VARIANTS = [
    ("mainnoauto", "bin/mainnoauto/kvistdb", {}),
    ("mainauto_0", "bin/mainauto/kvistdb", {"KVIST_AUTO_ANALYZE": "0"}),
    ("mainauto_def", "bin/mainauto/kvistdb", {}),
]
