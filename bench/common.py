
import concurrent.futures
import json
import os
import socket
import statistics
import struct
import sys
import threading
import time


class PgConn:
    def __init__(self, host, port, user="postgres", db="postgres"):
        self.sock = socket.create_connection((host, port), timeout=60)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        body = struct.pack("!I", 196608)
        for k, v in [("user", user), ("database", db)]:
            body += k.encode() + b"\x00" + v.encode() + b"\x00"
        body += b"\x00"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        while True:
            t, payload = self._read_msg()
            if t == b"Z":
                break
            if t == b"E":
                raise RuntimeError(f"startup error: {payload}")
        self.exec_sql("SET statement_timeout = '20s'")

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
        t = hdr[:1]
        length = struct.unpack("!I", hdr[1:])[0]
        payload = self._read_exact(length - 4)
        return t, payload

    def exec_sql(self, sql):
        data = sql.encode("utf-8") + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", len(data) + 4) + data)
        rows = []
        err = None
        while True:
            t, payload = self._read_msg()
            if t == b"D":
                ncols = struct.unpack("!H", payload[:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    clen = struct.unpack("!i", payload[pos:pos + 4])[0]
                    pos += 4
                    if clen < 0:
                        row.append(None)
                    else:
                        row.append(payload[pos:pos + clen].decode("utf-8", errors="replace"))
                        pos += clen
                rows.append(tuple(row))
            elif t == b"E":
                err = payload.decode("utf-8", errors="replace")
            elif t == b"Z":
                break
        if err is not None:
            raise RuntimeError(f"SQL error on {sql[:80]!r}: {err}")
        return rows

    def close(self):
        try:
            self.sock.sendall(b"X\x00\x00\x00\x04")
        except OSError:
            pass
        self.sock.close()


def read_rss_mb(pid):
    try:
        with open(f"/proc/{pid}/status", "r") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        return 0.0
    return 0.0


def measure_one(conn, sql, pid, runs):
    # Warmup
    res = conn.exec_sql(sql)
    sig = (len(res), res[:3])
    times = []
    peak_delta = 0.0
    for _ in range(runs):
        base_rss = read_rss_mb(pid) if pid else 0.0
        peak_rss = [base_rss]
        stop = threading.Event()
        if pid:
            def sampler():
                while not stop.is_set():
                    r = read_rss_mb(pid)
                    if r > peak_rss[0]:
                        peak_rss[0] = r
                    stop.wait(0.004)
            th = threading.Thread(target=sampler, daemon=True)
            th.start()
        t0 = time.perf_counter()
        conn.exec_sql(sql)
        dt = (time.perf_counter() - t0) * 1000.0
        if pid:
            stop.set()
            th.join()
            after_rss = read_rss_mb(pid)
            if after_rss > peak_rss[0]:
                peak_rss[0] = after_rss
            delta = max(0.0, peak_rss[0] - base_rss)
            if delta > peak_delta:
                peak_delta = delta
        times.append(dt)
    return times, peak_delta, sig


def measure_concurrent(host, port, sql, clients, per_client):
    conns = [PgConn(host, port) for _ in range(clients)]
    try:
        for c in conns:
            c.exec_sql(sql)
        def worker(c):
            ts = []
            for _ in range(per_client):
                t0 = time.perf_counter()
                c.exec_sql(sql)
                ts.append((time.perf_counter() - t0) * 1000.0)
            return ts
        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as ex:
            all_ts = [t for sub in ex.map(worker, conns) for t in sub]
        wall_ms = (time.perf_counter() - t0) * 1000.0
        return all_ts, wall_ms
    finally:
        for c in conns:
            c.close()
