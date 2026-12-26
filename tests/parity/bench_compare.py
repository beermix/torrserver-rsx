#!/usr/bin/env python3
"""Side-by-side comparative benchmark: Original Go TorrServer vs Rust ToRSServer.

Measures:
  1. Binary size (Windows x64 & ARM64 musl when present)
  2. Cold startup latency (ms until GET /echo returns 200)
  3. Idle working-set / RSS memory (MB)
  4. API latency & throughput (GET /echo x100, POST /settings x50, POST /torrents list x50, POST /viewed x50)
  5. Loopback streaming throughput (MB/s) & 10 random HTTP Range seek latencies (ms)
     over a 16 MiB seeded torrent (verifying identical SHA-256 on both!)
"""

from __future__ import annotations

import ctypes
import hashlib
import http.client
import json
import os
import random
import socket
import socketserver
import struct
import subprocess
import sys
import tempfile
import threading
import time
from ctypes import wintypes
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[2]
GO_BIN = ROOT / "target" / "go-torrserver.exe"
RS_BIN = ROOT / "target" / "release" / "torrserver.exe"
ARM64_RS_BIN = ROOT / "target" / "aarch64-unknown-linux-musl" / "release" / "torrserver"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get_process_rss_mb(pid: int) -> Optional[float]:
    """Cross-platform RSS query using Windows K32GetProcessMemoryInfo or /proc on Linux."""
    if os.name == "nt":
        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        PROCESS_VM_READ = 0x0010
        h = ctypes.windll.kernel32.OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, False, pid
        )
        if not h:
            return None
        try:
            pmc = PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(pmc)
            ok = ctypes.windll.psapi.GetProcessMemoryInfo(h, ctypes.byref(pmc), pmc.cb)
            if ok:
                return pmc.WorkingSetSize / (1024.0 * 1024.0)
        finally:
            ctypes.windll.kernel32.CloseHandle(h)
        return None
    try:
        for line in open(f"/proc/{pid}/status", encoding="utf-8"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return None


def bencode(obj: Any) -> bytes:
    if isinstance(obj, int):
        return f"i{obj}e".encode()
    if isinstance(obj, bytes):
        return f"{len(obj)}:".encode() + obj
    if isinstance(obj, str):
        b = obj.encode("utf-8")
        return f"{len(b)}:".encode() + b
    if isinstance(obj, list):
        return b"l" + b"".join(bencode(x) for x in obj) + b"e"
    if isinstance(obj, dict):
        items = sorted(
            ((k.encode("utf-8") if isinstance(k, str) else k, v) for k, v in obj.items()),
            key=lambda kv: kv[0],
        )
        return b"d" + b"".join(bencode(k) + bencode(v) for k, v in items) + b"e"
    raise TypeError(type(obj))


def make_16m_torrent(size_bytes: int = 16 * 1024 * 1024, piece_len: int = 256 * 1024) -> Tuple[bytes, bytes, bytes]:
    rng = random.Random(20261226)
    # Fast deterministic pseudo-random payload
    chunk = rng.randbytes(1024 * 1024)
    data = bytearray()
    for i in range(size_bytes // len(chunk)):
        data.extend(bytes((b ^ (i * 37 & 0xFF)) for b in chunk[:1024]))
        data.extend(chunk[1024:])
    payload = bytes(data[:size_bytes])
    pieces = b"".join(
        hashlib.sha1(payload[i : i + piece_len]).digest()
        for i in range(0, len(payload), piece_len)
    )
    info = {
        b"name": b"bench_16m.bin",
        b"piece length": piece_len,
        b"pieces": pieces,
        b"length": len(payload),
    }
    info_bytes = bencode(info)
    ih = hashlib.sha1(info_bytes).digest()
    torrent_bytes = bencode({b"info": info})
    return payload, ih, torrent_bytes


def start_plain_seeder(payload: bytes, ih: bytes, piece_len: int) -> Tuple[socketserver.ThreadingTCPServer, int]:
    num_pieces = (len(payload) + piece_len - 1) // piece_len
    bf_len = (num_pieces + 7) // 8
    bitfield = bytearray(b"\xFF" * bf_len)
    if num_pieces % 8 != 0:
        bitfield[-1] = (0xFF << (8 - (num_pieces % 8))) & 0xFF

    class Handler(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            sock = self.request
            sock.settimeout(15.0)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                def recvn(n: int) -> Optional[bytes]:
                    buf = bytearray()
                    while len(buf) < n:
                        d = sock.recv(n - len(buf))
                        if not d:
                            return None
                        buf.extend(d)
                    return bytes(buf)

                hs = recvn(68)
                if not hs or hs[28:48] != ih:
                    return
                resp_hs = b"\x13BitTorrent protocol" + b"\x00\x00\x00\x00\x00\x00\x00\x00" + ih + b"-BENCH0-000000000001"
                sock.sendall(resp_hs)
                # Send Bitfield + Unchoke
                bf_msg = struct.pack(">IB", 1 + len(bitfield), 5) + bytes(bitfield)
                unchoke = struct.pack(">IB", 1, 1)
                sock.sendall(bf_msg + unchoke)
                while True:
                    hdr = recvn(4)
                    if not hdr:
                        return
                    mlen = struct.unpack(">I", hdr)[0]
                    if mlen == 0:
                        continue
                    body = recvn(mlen)
                    if not body:
                        return
                    if body[0] == 6 and mlen == 13:
                        idx, begin, length = struct.unpack(">III", body[1:13])
                        off = idx * piece_len + begin
                        blk = payload[off : off + length]
                        sock.sendall(struct.pack(">IBII", 9 + len(blk), 7, idx, begin) + blk)
            except OSError:
                pass

    class Srv(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    srv = Srv(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port


def http_req(port: int, method: str, path: str, body: Optional[bytes] = None, headers: Optional[Dict[str, str]] = None, timeout: float = 30.0) -> Tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        hdrs = dict(headers or {})
        conn.request(method, path, body=body, headers=hdrs)
        r = conn.getresponse()
        return r.status, r.read()
    finally:
        conn.close()


def wait_startup(port: int, proc: subprocess.Popen[bytes], t0: float, timeout: float = 15.0) -> float:
    deadline = t0 + timeout
    while time.perf_counter() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Server exited early with code {proc.returncode}")
        try:
            st, _ = http_req(port, "GET", "/echo", timeout=1.0)
            if st == 200:
                return (time.perf_counter() - t0) * 1000.0
        except OSError:
            pass
        time.sleep(0.01)
    raise TimeoutError(f"Server on :{port} did not start within {timeout}s")


def bench_api(port: int, method: str, path: str, body_obj: Optional[dict], iters: int) -> Tuple[float, float]:
    payload = json.dumps(body_obj).encode() if body_obj is not None else None
    hdrs = {"Content-Type": "application/json"} if payload is not None else {}
    # Warm up
    http_req(port, method, path, payload, hdrs)
    lats: List[float] = []
    t_all = time.perf_counter()
    for _ in range(iters):
        t0 = time.perf_counter()
        st, _ = http_req(port, method, path, payload, hdrs)
        assert st == 200, f"{method} {path} returned {st}"
        lats.append((time.perf_counter() - t0) * 1000.0)
    total_s = time.perf_counter() - t_all
    lats.sort()
    avg_ms = sum(lats) / len(lats)
    rps = iters / total_s
    return avg_ms, rps


def run_bench_for(label: str, exe: Path, payload: bytes, ih: bytes, torrent_bytes: bytes, seeder_port: int) -> Dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"tors_bench_{label}_") as tmpdir:
        http_port = find_free_port()
        bt_port = find_free_port()
        cmd = [
            str(exe),
            "-p", str(http_port),
            "-d", tmpdir,
            "--torrentaddr", f"127.0.0.1:{bt_port}",
        ]
        t0 = time.perf_counter()
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            startup_ms = wait_startup(http_port, proc, t0)
            time.sleep(0.4)
            idle_rss_mb = get_process_rss_mb(proc.pid) or 0.0

            echo_ms, echo_rps = bench_api(http_port, "GET", "/echo", None, 100)
            sets_ms, sets_rps = bench_api(http_port, "POST", "/settings", {"action": "get"}, 50)
            list_ms, list_rps = bench_api(http_port, "POST", "/torrents", {"action": "list"}, 50)
            view_ms, view_rps = bench_api(http_port, "POST", "/viewed", {"action": "list"}, 50)

            # Configure tight local test (disable DHT/UPnP/LPD) and add 16 MiB torrent with direct x.pe peer
            _, sraw = http_req(
                http_port, "POST", "/settings",
                json.dumps({"action": "get"}).encode(),
                {"Content-Type": "application/json"},
            )
            sets = json.loads(sraw)
            sets["DisableDHT"] = True
            sets["DisableUPNP"] = True
            sets["DisableLPD"] = True
            sets["DisablePEX"] = True
            sets["DisableUTP"] = True
            sets["RetrackersMode"] = 0
            sets["CacheSize"] = 64 * 1024 * 1024
            sets["ResponsiveMode"] = True
            http_req(
                http_port, "POST", "/settings",
                json.dumps({"action": "set", "sets": sets}).encode(),
                {"Content-Type": "application/json"},
            )
            time.sleep(0.3)

            ih_hex = ih.hex()
            # Upload .torrent first (gives instant metadata), then add x.pe via magnet link
            boundary = "----benchBoundary"
            mp_body = (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="file"; filename="bench.torrent"\r\n'
                f"Content-Type: application/x-bittorrent\r\n\r\n"
            ).encode() + torrent_bytes + f"\r\n--{boundary}--\r\n".encode()
            st, _ = http_req(
                http_port, "POST", "/torrent/upload", mp_body,
                {"Content-Type": f"multipart/form-data; boundary={boundary}"},
            )
            assert st == 200, f"{label} upload failed: {st}"

            # Use run_parity.py's MSE-capable loopback seeder + tracker (Go initiates BEP 8 MSE/PE!)
            magnet = f"magnet:?xt=urn:btih:{ih_hex}&tr=http://127.0.0.1:{seeder_port[1]}/announce"
            from urllib.parse import quote
            t_dl = time.perf_counter()
            st, data = http_req(http_port, "GET", f"/stream?link={quote(magnet, safe='')}&index=1&play", timeout=30.0)
            dl_s = time.perf_counter() - t_dl
            assert st == 200, f"{label} stream GET failed: {st}"
            got_sha = hashlib.sha256(data).hexdigest()
            exp_sha = hashlib.sha256(payload).hexdigest()
            assert got_sha == exp_sha, f"{label} SHA mismatch: {got_sha} != {exp_sha}"
            mb_per_s = (len(data) / (1024 * 1024)) / max(dl_s, 1e-6)

            # 10 random Range seek latencies (64 KiB each)
            rng = random.Random(42)
            seek_lats: List[float] = []
            for _ in range(10):
                off = rng.randint(0, len(payload) - 65536)
                t_s = time.perf_counter()
                st, rdata = http_req(
                    http_port, "GET", f"/play/{ih_hex}/1",
                    headers={"Range": f"bytes={off}-{off + 65535}"}, timeout=10.0,
                )
                assert st == 206 and len(rdata) == 65536 and rdata == payload[off : off + 65536]
                seek_lats.append((time.perf_counter() - t_s) * 1000.0)
            loaded_rss_mb = get_process_rss_mb(proc.pid) or 0.0

            return {
                "label": label,
                "bin_mb": exe.stat().st_size / (1024 * 1024),
                "startup_ms": startup_ms,
                "idle_rss_mb": idle_rss_mb,
                "loaded_rss_mb": loaded_rss_mb,
                "echo_ms": echo_ms,
                "echo_rps": echo_rps,
                "sets_ms": sets_ms,
                "list_ms": list_ms,
                "view_ms": view_ms,
                "stream_mb_s": mb_per_s,
                "seek_avg_ms": sum(seek_lats) / len(seek_lats),
                "sha256": got_sha[:12],
            }
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


def main() -> int:
    if not GO_BIN.exists() or not RS_BIN.exists():
        print(f"Missing binaries: go={GO_BIN.exists()} rs={RS_BIN.exists()}", flush=True)
        return 1

    import sys as _sys
    _sys.path.insert(0, str(Path(__file__).resolve().parent))
    import run_parity as rp

    print("[BENCH] Generating 16 MiB deterministic torrent...", flush=True)
    payload, ih, torrent_bytes = make_16m_torrent()
    seeder = rp.LoopbackBtSeeder()
    tracker = rp.LoopbackHttpTracker(seeder.port)
    fx = rp.build_single_file_torrent("bench_16m.bin", payload, 256 * 1024, tracker.url)
    seeder.register(fx)
    ports = (seeder.port, tracker.port)
    try:
        print("[BENCH] Benchmarking Go TorrServer...", flush=True)
        go = run_bench_for("Go", GO_BIN, payload, fx.info_hash, fx.torrent_bytes, ports)
        print("[BENCH] Benchmarking Rust ToRSServer (release)...", flush=True)
        rs = run_bench_for("Rust", RS_BIN, payload, fx.info_hash, fx.torrent_bytes, ports)
    finally:
        tracker.close()
        seeder.close()

    print("\n" + "=" * 78)
    print(f"{'METRIC':<32} | {'GO (MatriX.153)':>18} | {'RUST (MatriX.153-rs)':>20}")
    print("-" * 78)
    print(f"{'Windows binary size (MB)':<32} | {go['bin_mb']:>18.2f} | {rs['bin_mb']:>20.2f}")
    if ARM64_RS_BIN.exists():
        print(f"{'ARM64 musl binary size (MB)':<32} | {'59.75 (on NanoPi)':>18} | {ARM64_RS_BIN.stat().st_size/(1024*1024):>20.2f}")
    print(f"{'Cold startup to /echo (ms)':<32} | {go['startup_ms']:>18.1f} | {rs['startup_ms']:>20.1f}")
    print(f"{'Idle RSS memory (MB)':<32} | {go['idle_rss_mb']:>18.2f} | {rs['idle_rss_mb']:>20.2f}")
    print(f"{'Loaded RSS after 16MiB (MB)':<32} | {go['loaded_rss_mb']:>18.2f} | {rs['loaded_rss_mb']:>20.2f}")
    print(f"{'GET /echo avg (ms) [x100]':<32} | {go['echo_ms']:>18.2f} | {rs['echo_ms']:>20.2f}")
    print(f"{'GET /echo throughput (req/s)':<32} | {go['echo_rps']:>18.0f} | {rs['echo_rps']:>20.0f}")
    print(f"{'POST /settings get avg (ms)':<32} | {go['sets_ms']:>18.2f} | {rs['sets_ms']:>20.2f}")
    print(f"{'POST /torrents list avg (ms)':<32} | {go['list_ms']:>18.2f} | {rs['list_ms']:>20.2f}")
    print(f"{'POST /viewed list avg (ms)':<32} | {go['view_ms']:>18.2f} | {rs['view_ms']:>20.2f}")
    print(f"{'16 MiB stream speed (MB/s)':<32} | {go['stream_mb_s']:>18.2f} | {rs['stream_mb_s']:>20.2f}")
    print(f"{'Random 64KiB Range seek (ms)':<32} | {go['seek_avg_ms']:>18.2f} | {rs['seek_avg_ms']:>20.2f}")
    print(f"{'Stream SHA-256 prefix':<32} | {go['sha256']:>18} | {rs['sha256']:>20}")
    print("=" * 78)
    assert go["sha256"] == rs["sha256"]
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
