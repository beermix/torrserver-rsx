#!/usr/bin/env python3
"""
Long-running differential stress, preload (Lampa), seek-latency, and adversarial swarm
benchmark comparing original Go TorrServer vs Rust ToRSServer (MatriX.153-rs).

Reuses wire/MSE/tracker/process helpers from tests/parity/run_parity.py.
Python 3 standard library ONLY.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import queue
import random
import socket
import struct
import sys
import tempfile
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import run_parity as rp  # noqa: E402

DEFAULT_GO_BIN = rp.DEFAULT_GO_BIN
DEFAULT_RUST_BIN = str(rp.REPO_ROOT / "target" / "release" / f"torrserver{rp._EXE}")


def pct(vals: Sequence[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def make_fast_payload(size: int, seed: int) -> bytes:
    """Fast deterministic pseudo-random payload (suitable for 64 MiB)."""
    block = rp.make_deterministic_bytes(65536, seed)
    full, rem = divmod(size, len(block))
    out = bytearray()
    for i in range(full):
        # Mix block index into first 4 bytes so every 64 KiB chunk is unique!
        b = bytearray(block)
        struct.pack_into("<I", b, 0, (seed ^ (i * 2654435761)) & 0xFFFFFFFF)
        out.extend(b)
    if rem:
        out.extend(block[:rem])
    return bytes(out)


def build_mpls_n_clips(clips: Sequence[Tuple[str, int, int]]) -> bytes:
    """Build a valid MPLS0200 seamless-branching playlist referencing N clips."""
    items = []
    for idx, (clip, in_45k, out_45k) in enumerate(clips):
        body = bytearray()
        body.extend(clip.encode("ascii")[:5].ljust(5, b"0"))
        body.extend(b"M2TS")
        conn_cond = 1 if idx == 0 else 5
        body.extend(struct.pack(">H", conn_cond))
        body.append(0)
        body.extend(struct.pack(">II", in_45k, out_45k))
        body.extend(bytes(12))
        body.extend(struct.pack(">HHBBB", 5, 0, 1, 2, 1))
        items.append(struct.pack(">H", len(body)) + bytes(body))

    playlist_body = bytearray()
    playlist_body.extend(struct.pack(">HHH", 0, len(items), 0))
    for it in items:
        playlist_body.extend(it)
    playlist_section = struct.pack(">I", len(playlist_body)) + bytes(playlist_body)

    header = bytearray(40)
    header[0:8] = b"MPLS0200"
    struct.pack_into(">I", header, 8, 40)
    struct.pack_into(">I", header, 12, 40 + len(playlist_section))
    struct.pack_into(">I", header, 16, 40 + len(playlist_section))
    return bytes(header) + playlist_section


def build_bdmv_4clip_torrent(tracker_url: str) -> Tuple[rp.TorrentFixture, int, List[Tuple[int, int]]]:
    """Synthetic 4-clip seamless branching BDMV (~4.5 MB TS output) for seek/preload torture."""
    pkts_per_clip = 6000  # 6000 * 192B = 1.152 MB raw; 1.128 MB TS output per clip
    in_45k = 45000 * 600
    dur_45k = 45000 * 30
    clips_data = [
        rp.build_m2ts_clip(pkts_per_clip, clip_marker=0x10 + i * 0x20, start_pcr_90k=in_45k * 2)
        for i in range(4)
    ]
    mpls = build_mpls_n_clips(
        [(f"{i+1:05d}", in_45k, in_45k + dur_45k) for i in range(4)]
    )
    clpi = rp.build_clpi_minimal(0x1011)
    entries = [
        (["BDMV", "index.bdmv"], b"INDX0200" + bytes(40)),
        (["BDMV", "PLAYLIST", "00001.mpls"], mpls),
    ]
    for i, cbytes in enumerate(clips_data):
        entries.append((["BDMV", "CLIPINF", f"{i+1:05d}.clpi"], clpi))
        entries.append((["BDMV", "STREAM", f"{i+1:05d}.m2ts"], cbytes))
    fix = rp.build_multi_file_torrent("StressBDMV", entries, piece_length=131072, tracker_url=tracker_url)
    clip_len_ts = pkts_per_clip * 188
    boundaries = [(i * clip_len_ts, (i + 1) * clip_len_ts) for i in range(4)]
    return fix, 4 * clip_len_ts, boundaries


@dataclass
class PeerFaultProfile:
    name: str = "healthy"
    throttle_bps: float = 0.0  # 0 = unlimited
    drop_prob: float = 0.0
    choke_storm_sec: float = 0.0
    corrupt_piece_once: Optional[int] = None
    disconnect_after_blocks: int = 0
    always_choke: bool = False
    hang_handshake: bool = False
    rng_seed: int = 42
    cancel_count: int = 0
    blocks_served: int = 0
    corrupted_sent: bool = False
    disconnected_once: bool = False
    _lock: threading.Lock = field(default_factory=threading.Lock)


class StressSeeder:
    """Configurable multi-torrent BitTorrent seeder supporting Plain + MSE/PE and fault injection."""

    UT_METADATA_LOCAL_ID = 1

    def __init__(self, profile: Optional[PeerFaultProfile] = None) -> None:
        self.profile = profile or PeerFaultProfile()
        self._lock = threading.Lock()
        self._torrents: Dict[bytes, rp.TorrentFixture] = {}
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(128)
        self._sock.settimeout(0.5)
        self.port: int = self._sock.getsockname()[1]
        self._cid = 0
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def register(self, fixture: rp.TorrentFixture) -> None:
        with self._lock:
            self._torrents[fixture.info_hash] = fixture

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._lock:
                self._cid += 1
                cid = self._cid
            threading.Thread(target=self._serve_peer, args=(conn, addr, cid), daemon=True).start()

    def _serve_peer(self, conn: socket.socket, _addr: Tuple[str, int], cid: int) -> None:
        prof = self.profile
        rng = random.Random(prof.rng_seed + cid)
        send_q: Optional["queue.Queue[Optional[bytes]]"] = None
        writer_t: Optional[threading.Thread] = None
        try:
            if prof.hang_handshake:
                # Blackhole peer: accepts TCP and holds it open silently to saturate half-open slots.
                end_at = time.monotonic() + 15.0
                while not self._stop.is_set() and time.monotonic() < end_at:
                    time.sleep(0.2)
                return

            conn.settimeout(15.0)
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            first20 = rp.recv_exact(conn, 20)
            if first20 == rp.BT_PSTR:
                stream = rp._PeerStream(conn, prebuf=first20)
            else:
                with self._lock:
                    skeys = list(self._torrents.keys())
                stream, _skey, _chosen = rp._mse_receive_handshake(conn, first20, skeys)

            hs48 = stream.recv_exact(48)
            if hs48[0:20] != rp.BT_PSTR:
                return
            info_hash = hs48[28:48]
            with self._lock:
                fixture = self._torrents.get(info_hash)
            if fixture is None:
                return

            # Full-duplex writer thread so slow/throttled sends never block recv_exact()!
            send_q = queue.Queue(maxsize=2048)
            writer_dead = threading.Event()

            def writer_loop() -> None:
                throttle_next = time.monotonic()
                try:
                    while not self._stop.is_set() and not writer_dead.is_set():
                        try:
                            item = send_q.get(timeout=0.2)
                        except queue.Empty:
                            continue
                        if item is None:
                            return
                        if prof.throttle_bps > 0 and len(item) > 13 and item[4] == 7:
                            now = time.monotonic()
                            dur = (len(item) - 13) / prof.throttle_bps
                            throttle_next = max(throttle_next, now) + dur
                            wait = throttle_next - now
                            if wait > 0:
                                time.sleep(min(wait, 0.5))
                        stream.sendall(item)
                except (EOFError, ConnectionError, OSError):
                    pass
                finally:
                    writer_dead.set()

            writer_t = threading.Thread(target=writer_loop, daemon=True)
            writer_t.start()

            def send_frame(raw: bytes) -> None:
                if writer_dead.is_set():
                    return
                try:
                    send_q.put(raw, timeout=2.0)
                except queue.Full:
                    pass

            reserved = bytes([0, 0, 0, 0, 0, 0x10, 0, 0])
            peer_id = f"-ST{cid:04d}-0000000000000".encode("ascii")[:20]
            send_frame(rp.BT_PSTR + reserved + info_hash + peer_id)
            _ = stream.recv_exact(20)

            ext_hs = rp.bencode(
                {
                    b"m": {b"ut_metadata": self.UT_METADATA_LOCAL_ID},
                    b"metadata_size": len(fixture.info_bytes),
                    b"reqq": 250,
                }
            )
            send_frame(struct.pack(">IBB", 2 + len(ext_hs), 20, 0) + ext_hs)

            pc = fixture.piece_count
            bf = bytearray((pc + 7) // 8)
            for idx in range(pc):
                bf[idx // 8] |= 1 << (7 - (idx % 8))
            send_frame(struct.pack(">IB", 1 + len(bf), 5) + bytes(bf))
            choked = prof.always_choke
            if not choked:
                send_frame(struct.pack(">IB", 1, 1))  # Unchoke
            else:
                send_frame(struct.pack(">IB", 1, 0))  # Choke

            peer_ut_meta_id = 1
            next_choke_toggle = time.monotonic() + prof.choke_storm_sec if prof.choke_storm_sec > 0 else 0.0
            local_blocks = 0

            while not self._stop.is_set() and not writer_dead.is_set():
                if prof.choke_storm_sec > 0 and not prof.always_choke and time.monotonic() >= next_choke_toggle:
                    choked = not choked
                    send_frame(struct.pack(">IB", 1, 0 if choked else 1))
                    next_choke_toggle = time.monotonic() + prof.choke_storm_sec

                conn.settimeout(0.2 if prof.choke_storm_sec > 0 else 15.0)
                try:
                    len_raw = stream.recv_exact(4)
                except socket.timeout:
                    continue
                msg_len = struct.unpack(">I", len_raw)[0]
                if msg_len == 0:
                    continue
                if msg_len > 2 * 1024 * 1024:
                    return
                body = stream.recv_exact(msg_len)
                msg_id = body[0]

                if msg_id == 20 and len(body) >= 2:
                    ext_id = body[1]
                    ext_payload = body[2:]
                    if ext_id == 0:
                        d, _ = rp.bdecode_prefix(ext_payload, 0)
                        if isinstance(d, dict) and isinstance(d.get(b"m"), dict):
                            if isinstance(d[b"m"].get(b"ut_metadata"), int):
                                peer_ut_meta_id = d[b"m"][b"ut_metadata"]
                    elif ext_id == self.UT_METADATA_LOCAL_ID:
                        d, _ = rp.bdecode_prefix(ext_payload, 0)
                        if isinstance(d, dict) and d.get(b"msg_type") == 0:
                            piece = int(d.get(b"piece", 0))
                            start = piece * 16384
                            if 0 <= start < len(fixture.info_bytes):
                                chunk = fixture.info_bytes[start : start + 16384]
                                hdr = rp.bencode(
                                    {b"msg_type": 1, b"piece": piece, b"total_size": len(fixture.info_bytes)}
                                )
                                reply = hdr + chunk
                                send_frame(struct.pack(">IBB", 2 + len(reply), 20, peer_ut_meta_id) + reply)
                elif msg_id == 2:
                    if not choked:
                        send_frame(struct.pack(">IB", 1, 1))
                elif msg_id == 8:
                    with prof._lock:
                        prof.cancel_count += 1
                elif msg_id == 6 and len(body) >= 13:
                    if choked:
                        continue
                    index, begin, req_len = struct.unpack(">III", body[1:13])
                    if prof.drop_prob > 0.0 and rng.random() < prof.drop_prob:
                        continue
                    abs_start = index * fixture.piece_length + begin
                    abs_end = min(abs_start + req_len, len(fixture.payload))
                    if 0 <= abs_start < abs_end:
                        block = fixture.payload[abs_start:abs_end]
                        with prof._lock:
                            if (
                                prof.corrupt_piece_once is not None
                                and index == prof.corrupt_piece_once
                                and not prof.corrupted_sent
                            ):
                                prof.corrupted_sent = True
                                b = bytearray(block)
                                b[0] ^= 0xFF
                                block = bytes(b)
                        send_frame(struct.pack(">IBII", 9 + len(block), 7, index, begin) + block)
                        local_blocks += 1
                        with prof._lock:
                            prof.blocks_served += 1
                            disc_now = (
                                prof.disconnect_after_blocks > 0
                                and not prof.disconnected_once
                                and local_blocks >= prof.disconnect_after_blocks
                            )
                            if disc_now:
                                prof.disconnected_once = True
                        if disc_now:
                            return
        except (EOFError, ConnectionError, OSError):
            pass
        finally:
            if send_q is not None:
                try:
                    send_q.put_nowait(None)
                except queue.Full:
                    pass
            if writer_t is not None:
                writer_t.join(timeout=1.0)
            try:
                conn.close()
            except OSError:
                pass

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=3.0)


class MultiPeerTracker:
    """BEP 3 / BEP 23 compact tracker returning one or more loopback seeder ports."""

    def __init__(self, seeder_ports: Sequence[int]) -> None:
        self._ports = list(seeder_ports)
        self._lock = threading.Lock()
        ports_ref = self._ports
        lock_ref = self._lock

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                with lock_ref:
                    peers = b"".join(socket.inet_aton("127.0.0.1") + struct.pack(">H", p) for p in ports_ref)
                body = rp.bencode({b"interval": 5, b"complete": len(ports_ref), b"incomplete": 0, b"peers": peers})
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt: str, *args: Any) -> None:
                pass

        self._srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._srv.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}/announce"
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()

    def set_ports(self, ports: Sequence[int]) -> None:
        with self._lock:
            self._ports[:] = list(ports)

    def close(self) -> None:
        self._srv.shutdown()
        self._srv.server_close()


def range_get(port: int, path: str, start: int, end_inclusive: int, timeout: float = 30.0) -> Tuple[int, bytes, float]:
    t0 = time.perf_counter()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", path, headers={"Range": f"bytes={start}-{end_inclusive}"})
        resp = conn.getresponse()
        data = resp.read()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return resp.status, data, dt_ms
    finally:
        conn.close()


def range_abort_midstream(port: int, path: str, start: int, abort_after_bytes: int = 16384) -> bool:
    s = socket.create_connection(("127.0.0.1", port), timeout=15.0)
    try:
        req = f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nRange: bytes={start}-\r\nConnection: close\r\n\r\n"
        s.sendall(req.encode("ascii"))
        got = 0
        while got < abort_after_bytes:
            chunk = s.recv(8192)
            if not chunk:
                break
            got += len(chunk)
        return got > 0
    except socket.timeout:
        return False
    finally:
        s.close()


def set_server_settings(
    port: int,
    cache_size: int,
    preload_cache: int,
    timeout_s: int = 30,
    is_rust: bool = False,
    responsive: bool = True,
) -> None:
    sets = {
        "CacheSize": cache_size,
        "ReaderReadAHead": 95,
        "PreloadCache": preload_cache,
        "UseDisk": False,
        "TorrentDisconnectTimeout": timeout_s,
        "EnableIPv6": False,
        "DisableDHT": True,
        "DisableUTP": True,
        "DisableUPNP": True,
        "DisablePEX": True,
        "RetrackersMode": 0,
        "ConnectionsLimit": 50,
        "ResponsiveMode": responsive,
    }
    if is_rust:
        sets["EnableLPD"] = False
        sets["EnableVirtualDiscs"] = True
        sets["ShowRawDiscFiles"] = False
    else:
        sets["EnableLPD"] = False
    rp.post_json(port, "/settings", {"action": "set", "sets": sets})


def upload_and_wait(port: int, fixture: rp.TorrentFixture, save: bool = False) -> str:
    fields = {"title": fixture.name}
    if save:
        fields["save"] = "true"
    r = rp.post_multipart_torrent(port, fixture.name + ".torrent", fixture.torrent_bytes, fields=fields)
    assert r.status == 200, f"upload failed: {r.status} {r.body!r}"
    rp.wait_torrent_ready(port, fixture.info_hash_hex, timeout=20.0)
    return fixture.info_hash_hex


def get_rss_mb(pid: int) -> float:
    try:
        out = subprocess.check_output(
            ["powershell", "-NoProfile", "-Command", f"(Get-Process -Id {pid}).WorkingSet64"],
            timeout=5,
        )
        return int(out.strip()) / (1024.0 * 1024.0)
    except Exception:
        return 0.0


import subprocess  # noqa: E402


def run_engine_scenarios(label: str, binary: str, is_rust: bool, skip_s2: bool = False) -> Dict[str, Any]:
    rp.log(f"\n{'='*90}\n[ENGINE] Starting {label}: {binary}\n{'='*90}")
    results: Dict[str, Any] = {"engine": label, "scenarios": {}}
    tmpdir = None
    proc: Optional[rp.ServerProcess] = None
    seeders: List[StressSeeder] = []
    trackers: List[MultiPeerTracker] = []

    def mk_tracker(ports: Sequence[int]) -> MultiPeerTracker:
        tr = MultiPeerTracker(ports)
        trackers.append(tr)
        return tr

    def mk_seeder(prof: PeerFaultProfile) -> StressSeeder:
        sd = StressSeeder(prof)
        seeders.append(sd)
        return sd

    try:
        proc = rp.ServerProcess(label, binary)
        proc.start()
        port = proc.http_port

        # Build shared 64 MiB fixture (piece = 1 MiB) and 32 MiB fixture (piece = 512 KiB)
        s_preload = mk_seeder(PeerFaultProfile(name="preload-4MBs", throttle_bps=4 * 1024 * 1024))
        tr_preload = mk_tracker([s_preload.port])
        pl_preload = make_fast_payload(32 * 1024 * 1024, seed=101)
        fix_preload = rp.build_single_file_torrent("preload_32m.mkv", pl_preload, 512 * 1024, tr_preload.url)
        s_preload.register(fix_preload)

        # ---- Scenario 1: Lampa Preload Simulation ----
        rp.log(f"[{label}] S1: Lampa Preload Simulation (32 MiB, ~4 MB/s, Cache=16M, Preload=50%)")
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=50, timeout_s=30, is_rust=is_rust)
        upload_and_wait(port, fix_preload)

        poll_stop = threading.Event()
        samples: List[Dict[str, Any]] = []

        def poller() -> None:
            while not poll_stop.is_set():
                try:
                    r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_preload.info_hash_hex}, timeout=5.0)
                    if r.status == 200:
                        samples.append(json.loads(r.body))
                except Exception:
                    pass
                time.sleep(0.25)

        pt = threading.Thread(target=poller, daemon=True)
        pt.start()
        t0 = time.perf_counter()
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=45.0)
        conn.request("GET", f"/stream/preload_32m.mkv?link={fix_preload.info_hash_hex}&index=1&preload&stat")
        resp = conn.getresponse()
        body = resp.read()
        conn.close()
        dt_preload = time.perf_counter() - t0
        poll_stop.set()
        pt.join(timeout=3.0)

        stat2_hits = sum(1 for s in samples if s.get("stat") == 2)
        max_dl_speed = max((s.get("download_speed", 0.0) for s in samples), default=0.0)
        max_preloaded = max((s.get("preloaded_bytes", 0) for s in samples), default=0)
        max_preload_sz = max((s.get("preload_size", 0) for s in samples), default=0)
        max_active = max((s.get("active_peers", 0) for s in samples), default=0)
        max_seeds = max((s.get("connected_seeders", 0) for s in samples), default=0)
        final_stat = json.loads(body) if resp.status == 200 else {}
        s1_ok = (
            resp.status == 200
            and stat2_hits >= 2
            and max_preload_sz > 0
            and max_preloaded > 1024 * 1024
            and max_dl_speed > 0
            and max_active >= 1
            and max_seeds >= 1
            and final_stat.get("stat") == 3
        )
        results["scenarios"]["S1_preload"] = {
            "pass": s1_ok,
            "elapsed_s": round(dt_preload, 2),
            "stat2_hits": stat2_hits,
            "preload_size_mb": round(max_preload_sz / (1024 * 1024), 2),
            "preloaded_mb": round(max_preloaded / (1024 * 1024), 2),
            "max_speed_mbs": round(max_dl_speed / (1024 * 1024), 2),
            "active_peers": max_active,
            "seeders": max_seeds,
            "final_stat": final_stat.get("stat"),
        }
        rp.log(f"[{label}] S1 {'PASS' if s1_ok else 'FAIL'}: {results['scenarios']['S1_preload']}")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_preload.info_hash_hex})

        # ---- Scenario 2: Seeking Torture (64 MiB, piece=1 MiB, Cache=16 MiB forced eviction!) ----
        if skip_s2:
            rp.log(f"[{label}] S2: SKIPPED (--skip-s2)")
        else:
            rp.log(f"[{label}] S2: Seeking Torture (64 MiB, piece=1M, Cache=16M, 25 random seeks)")
            s_seek = mk_seeder(PeerFaultProfile(name="seek-fast"))
            tr_seek = mk_tracker([s_seek.port])
            pl_seek = make_fast_payload(64 * 1024 * 1024, seed=202)
            fix_seek = rp.build_single_file_torrent("seek_64m.mkv", pl_seek, 1024 * 1024, tr_seek.url)
            s_seek.register(fix_seek)
            set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=5, timeout_s=30, is_rust=is_rust)
            upload_and_wait(port, fix_seek)
            play_path = f"/play/{fix_seek.info_hash_hex}/1"

            seek_times: List[float] = []
            s2_ok = True
            rng = random.Random(2026)
            for off, sz in [(0, 512 * 1024), (len(pl_seek) - 65536, 65536)]:
                st, data, dt = range_get(port, play_path, off, off + sz - 1)
                seek_times.append(dt)
                if st != 206 or data != pl_seek[off : off + sz]:
                    s2_ok = False
                    rp.log(f"[{label}] S2 mismatch at opening off={off} st={st} len={len(data)}")

            for i in range(25):
                sz = 2 * 1024 * 1024 if i % 5 == 0 else 65536
                max_off = len(pl_seek) - sz
                piece_idx = rng.randint(0, 62)
                intra = rng.choice([0, 12345, 512 * 1024 + 77, 980 * 1024])
                off = min(max_off, piece_idx * 1024 * 1024 + intra)
                if i % 6 == 3:
                    if not range_abort_midstream(port, play_path, off, abort_after_bytes=16384):
                        s2_ok = False
                        rp.log(f"[{label}] S2 abort_midstream timed out at seek #{i} off={off}")
                try:
                    st, data, dt = range_get(port, play_path, off, off + sz - 1, timeout=20.0)
                    seek_times.append(dt)
                    if st != 206 or data != pl_seek[off : off + sz]:
                        s2_ok = False
                        rp.log(f"[{label}] S2 mismatch at seek #{i} off={off} sz={sz} st={st} len={len(data)}")
                except Exception as exc:
                    s2_ok = False
                    rp.log(f"[{label}] S2 error at seek #{i} off={off} sz={sz}: {exc}")

            st, data, dt = range_get(port, play_path, 0, 131071)
            seek_times.append(dt)
            if st != 206 or data != pl_seek[:131072]:
                s2_ok = False

            results["scenarios"]["S2_seek_torture"] = {
                "pass": s2_ok,
                "count": len(seek_times),
                "p50_ms": round(pct(seek_times, 50), 2),
                "p95_ms": round(pct(seek_times, 95), 2),
                "max_ms": round(max(seek_times), 2),
                "cancels_rx": s_seek.profile.cancel_count,
                "rss_mb": round(get_rss_mb(proc.proc.pid), 1) if proc.proc else 0.0,
            }
            rp.log(f"[{label}] S2 {'PASS' if s2_ok else 'FAIL'}: {results['scenarios']['S2_seek_torture']}")
            rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_seek.info_hash_hex})

        # ---- Scenario 3: Adversarial Swarm ----
        rp.log(f"[{label}] S3: Adversarial Swarm (silent-drop + choke storm + corrupt block + disconnect)")
        pl_adv = make_fast_payload(8 * 1024 * 1024, seed=303)
        s3_details: Dict[str, Any] = {}
        s3_all = True

        # 3a: Silent-drop peer (50%) + healthy peer
        sd_drop = mk_seeder(PeerFaultProfile(name="drop50", drop_prob=0.5, rng_seed=11))
        sd_ok_a = mk_seeder(PeerFaultProfile(name="ok-a"))
        tr_3a = mk_tracker([sd_drop.port, sd_ok_a.port])
        fix_3a = rp.build_single_file_torrent("adv_drop.mkv", pl_adv, 256 * 1024, tr_3a.url)
        sd_drop.register(fix_3a)
        sd_ok_a.register(fix_3a)
        upload_and_wait(port, fix_3a)
        ok_3a = True
        t0 = time.perf_counter()
        for off in [0, 4 * 1024 * 1024, 1 * 1024 * 1024, 7 * 1024 * 1024, 2 * 1024 * 1024, 6 * 1024 * 1024, 512 * 1024, 5 * 1024 * 1024, 3 * 1024 * 1024, 7500000]:
            st, data, _ = range_get(port, f"/play/{fix_3a.info_hash_hex}/1", off, off + 65535, timeout=25.0)
            if st != 206 or data != pl_adv[off : off + 65536]:
                ok_3a = False
        s3_details["3a_silent_drop_s"] = round(time.perf_counter() - t0, 2)
        s3_details["3a_ok"] = ok_3a
        s3_all = s3_all and ok_3a
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_3a.info_hash_hex})

        # 3b: Choke/Unchoke storm (every 400ms)
        sd_choke = mk_seeder(PeerFaultProfile(name="choke-storm", choke_storm_sec=0.4))
        tr_3b = mk_tracker([sd_choke.port])
        fix_3b = rp.build_single_file_torrent("adv_choke.mkv", pl_adv, 256 * 1024, tr_3b.url)
        sd_choke.register(fix_3b)
        upload_and_wait(port, fix_3b)
        ok_3b = True
        t0 = time.perf_counter()
        for off in [0, 2 * 1024 * 1024, 5 * 1024 * 1024, 1024 * 1024, 7 * 1024 * 1024]:
            st, data, _ = range_get(port, f"/play/{fix_3b.info_hash_hex}/1", off, off + 65535, timeout=25.0)
            if st != 206 or data != pl_adv[off : off + 65536]:
                ok_3b = False
        s3_details["3b_choke_s"] = round(time.perf_counter() - t0, 2)
        s3_details["3b_ok"] = ok_3b
        s3_all = s3_all and ok_3b
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_3b.info_hash_hex})

        # 3c: Corrupt block once (bad SHA-1) from peer A + clean peer B (ResponsiveMode=False for SHA-1 check)
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=5, timeout_s=30, is_rust=is_rust, responsive=False)
        sd_bad = mk_seeder(PeerFaultProfile(name="corrupt", corrupt_piece_once=0))
        sd_good = mk_seeder(PeerFaultProfile(name="good-c"))
        tr_3c = mk_tracker([sd_bad.port, sd_good.port])
        fix_3c = rp.build_single_file_torrent("adv_corrupt.mkv", pl_adv, 256 * 1024, tr_3c.url)
        sd_bad.register(fix_3c)
        sd_good.register(fix_3c)
        upload_and_wait(port, fix_3c)
        st, data, dt = range_get(port, f"/play/{fix_3c.info_hash_hex}/1", 0, 256 * 1024 - 1, timeout=25.0)
        ok_3c = st == 206 and data == pl_adv[: 256 * 1024]
        s3_details["3c_corrupt_ms"] = round(dt, 1)
        s3_details["3c_ok"] = ok_3c
        s3_all = s3_all and ok_3c
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_3c.info_hash_hex})
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=5, timeout_s=30, is_rust=is_rust, responsive=True)

        # 3d: Mid-stream disconnect failover
        sd_dc = mk_seeder(PeerFaultProfile(name="dc-once", disconnect_after_blocks=8))
        sd_fb = mk_seeder(PeerFaultProfile(name="fallback"))
        tr_3d = mk_tracker([sd_dc.port, sd_fb.port])
        fix_3d = rp.build_single_file_torrent("adv_dc.mkv", pl_adv, 256 * 1024, tr_3d.url)
        sd_dc.register(fix_3d)
        sd_fb.register(fix_3d)
        upload_and_wait(port, fix_3d)
        st, data, dt = range_get(port, f"/play/{fix_3d.info_hash_hex}/1", 0, 2 * 1024 * 1024 - 1, timeout=25.0)
        ok_3d = st == 206 and data == pl_adv[: 2 * 1024 * 1024]
        s3_details["3d_failover_ms"] = round(dt, 1)
        s3_details["3d_ok"] = ok_3d
        s3_all = s3_all and ok_3d
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_3d.info_hash_hex})

        s3_details["pass"] = s3_all
        results["scenarios"]["S3_adversarial"] = s3_details
        rp.log(f"[{label}] S3 {'PASS' if s3_all else 'FAIL'}: {s3_details}")

        # ---- Scenario 4: Concurrent Multi-File & Multi-Reader ----
        rp.log(f"[{label}] S4: Concurrent Multi-File (ep 1->2->3->1) + 2 simultaneous readers")
        ep1 = make_fast_payload(2 * 1024 * 1024, 401)
        ep2 = make_fast_payload(2 * 1024 * 1024, 402)
        ep3 = make_fast_payload(2 * 1024 * 1024, 403)
        sd_mf = mk_seeder(PeerFaultProfile(name="multifile"))
        tr_mf = mk_tracker([sd_mf.port])
        fix_mf = rp.build_multi_file_torrent(
            "Show", [(["ep01.mkv"], ep1), (["ep02.mkv"], ep2), (["ep03.mkv"], ep3)], 256 * 1024, tr_mf.url
        )
        sd_mf.register(fix_mf)
        upload_and_wait(port, fix_mf)
        s4_ok = True
        for fid, exp in [(1, ep1), (2, ep2), (3, ep3), (1, ep1)]:
            st, data, _ = range_get(port, f"/play/{fix_mf.info_hash_hex}/{fid}", 0, 262143)
            if st != 206 or data != exp[:262144]:
                s4_ok = False

        # Two simultaneous readers on ep1 (0% and 60%)
        err_r: List[str] = []

        def reader_worker(off: int, exp: bytes, tag: str) -> None:
            st, data, _ = range_get(port, f"/play/{fix_mf.info_hash_hex}/1", off, off + 524287, timeout=25.0)
            if st != 206 or data != exp[off : off + 524288]:
                err_r.append(f"{tag}: st={st} len={len(data)}")

        t_a = threading.Thread(target=reader_worker, args=(0, ep1, "R0"))
        t_b = threading.Thread(target=reader_worker, args=(1200000, ep1, "R60"))
        t_a.start(); t_b.start()
        t_a.join(); t_b.join()
        time.sleep(0.3)
        cr = rp.post_json(port, "/cache", {"action": "get", "hash": fix_mf.info_hash_hex})
        readers_left = len(json.loads(cr.body).get("Readers", [])) if cr.status == 200 else -1
        s4_ok = s4_ok and not err_r and readers_left == 0
        results["scenarios"]["S4_multifile_readers"] = {"pass": s4_ok, "errors": err_r, "readers_left": readers_left}
        rp.log(f"[{label}] S4 {'PASS' if s4_ok else 'FAIL'}: {results['scenarios']['S4_multifile_readers']}")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_mf.info_hash_hex})

        # ---- Scenario 5: Preload Cancel (Back button in Lampa) ----
        rp.log(f"[{label}] S5: Preload Cancel (~1 MB/s, abort HTTP after 1.0s)")
        sd_slow = mk_seeder(PeerFaultProfile(name="slow-1MBs", throttle_bps=1024 * 1024))
        tr_slow = mk_tracker([sd_slow.port])
        pl_slow = make_fast_payload(16 * 1024 * 1024, 505)
        fix_slow = rp.build_single_file_torrent("slow_cancel.mkv", pl_slow, 256 * 1024, tr_slow.url)
        sd_slow.register(fix_slow)
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=50, timeout_s=30, is_rust=is_rust)
        upload_and_wait(port, fix_slow)

        s = socket.create_connection(("127.0.0.1", port), timeout=10.0)
        s.sendall(
            f"GET /stream/slow_cancel.mkv?link={fix_slow.info_hash_hex}&index=1&preload HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n".encode("ascii")
        )
        saw_stat2 = False
        for _ in range(30):
            r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_slow.info_hash_hex})
            if r.status == 200 and json.loads(r.body).get("stat") == 2:
                saw_stat2 = True
                break
            time.sleep(0.1)
        time.sleep(0.3)
        t_abort = time.perf_counter()
        s.close()

        recovered_s = None
        for _ in range(40):
            r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_slow.info_hash_hex})
            if r.status == 200 and json.loads(r.body).get("stat") == 3:
                recovered_s = time.perf_counter() - t_abort
                break
            time.sleep(0.1)
        cr = rp.post_json(port, "/cache", {"action": "get", "hash": fix_slow.info_hash_hex})
        readers_left = len(json.loads(cr.body).get("Readers", [])) if cr.status == 200 else -1
        # Immediately verify another range read works
        st, data, _ = range_get(port, f"/play/{fix_slow.info_hash_hex}/1", 0, 65535, timeout=20.0)
        s5_ok = (
            saw_stat2
            and recovered_s is not None
            and recovered_s < 2.0
            and readers_left == 0
            and st == 206
            and data == pl_slow[:65536]
        )
        results["scenarios"]["S5_preload_cancel"] = {
            "pass": s5_ok,
            "saw_stat2": saw_stat2,
            "recovered_s": round(recovered_s, 2) if recovered_s is not None else None,
            "readers_left": readers_left,
        }
        rp.log(f"[{label}] S5 {'PASS' if s5_ok else 'FAIL'}: {results['scenarios']['S5_preload_cancel']}")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_slow.info_hash_hex})

        # ---- Scenario 6: Idle Timeout & Memory Reclamation ----
        rp.log(f"[{label}] S6: Idle Timeout (TorrentDisconnectTimeout=5s -> evicted by 8.5s)")
        set_server_settings(port, cache_size=8 * 1024 * 1024, preload_cache=10, timeout_s=5, is_rust=is_rust)
        sd_idle = mk_seeder(PeerFaultProfile(name="idle"))
        tr_idle = mk_tracker([sd_idle.port])
        pl_idle = make_fast_payload(2 * 1024 * 1024, 606)
        fix_idle = rp.build_single_file_torrent("idle_reclaim.mkv", pl_idle, 256 * 1024, tr_idle.url)
        sd_idle.register(fix_idle)
        upload_and_wait(port, fix_idle, save=True)
        st, data, _ = range_get(port, f"/play/{fix_idle.info_hash_hex}/1", 0, 131071)
        assert st == 206 and data == pl_idle[:131072]
        time.sleep(8.5)
        cr = rp.post_json(port, "/cache", {"action": "get", "hash": fix_idle.info_hash_hex})
        evicted = cr.status == 404 or (cr.status == 200 and json.loads(cr.body) == {})
        # Re-open works!
        rp.wait_torrent_ready(port, fix_idle.info_hash_hex, timeout=15.0)
        st2, data2, _ = range_get(port, f"/play/{fix_idle.info_hash_hex}/1", 0, 65535, timeout=20.0)
        s6_ok = evicted and st2 == 206 and data2 == pl_idle[:65536]
        results["scenarios"]["S6_idle_timeout"] = {"pass": s6_ok, "evicted": evicted, "reopen_status": st2}
        rp.log(f"[{label}] S6 {'PASS' if s6_ok else 'FAIL'}: {results['scenarios']['S6_idle_timeout']}")

        # ---- Scenario 7: Virtual BDMV 4-clip Seeking & Preload Torture (Rust only) ----
        if is_rust:
            rp.log(f"[{label}] S7: Virtual BDMV 4-clip Seeking & Preload Torture (30 seeks + Preload)")
            set_server_settings(port, cache_size=8 * 1024 * 1024, preload_cache=50, timeout_s=30, is_rust=True)
            sd_bdmv = mk_seeder(PeerFaultProfile(name="bdmv-4clip", throttle_bps=3 * 1024 * 1024))
            tr_bdmv = mk_tracker([sd_bdmv.port])
            fix_bdmv, total_ts, bounds = build_bdmv_4clip_torrent(tr_bdmv.url)
            sd_bdmv.register(fix_bdmv)
            upload_and_wait(port, fix_bdmv)

            # Trigger virtual disc resolution via /stream?stat
            v_id = None
            for _ in range(30):
                r = rp.http_request(port, "GET", f"/stream?link={fix_bdmv.info_hash_hex}&stat", timeout=20.0)
                if r.status == 200:
                    fs = json.loads(r.body).get("file_stats") or []
                    virt = [f for f in fs if f.get("id", 0) >= 10_000_000]
                    if virt:
                        v_id = virt[0]["id"]
                        break
                time.sleep(0.3)
            assert v_id is not None, "BDMV virtual stream was not resolved"

            # Preload virtual BDMV and observe stat==2
            b_stop = threading.Event()
            b_stat2 = 0
            def b_poll() -> None:
                nonlocal b_stat2
                while not b_stop.is_set():
                    r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_bdmv.info_hash_hex})
                    if r.status == 200 and json.loads(r.body).get("stat") == 2:
                        b_stat2 += 1
                    time.sleep(0.2)
            bp = threading.Thread(target=b_poll, daemon=True)
            bp.start()
            r_pre = rp.http_request(port, "GET", f"/stream?link={fix_bdmv.info_hash_hex}&index={v_id}&preload&stat", timeout=45.0)
            b_stop.set()
            bp.join(timeout=3.0)
            pre_json = json.loads(r_pre.body) if r_pre.status == 200 else {}

            # 30 random seeks across clip boundaries (aligned & unaligned)
            b_times: List[float] = []
            b_ok = b_stat2 >= 1 and pre_json.get("preloaded_bytes", 0) > 0
            rng7 = random.Random(707)
            for i in range(30):
                if i < 6:
                    # Explicitly cross clip boundary!
                    b_edge = bounds[i % 3][1]
                    off = b_edge - 188 * 4
                else:
                    off = rng7.randint(0, max(0, total_ts - 188 * 10))
                    if i % 2 == 0:
                        off = (off // 188) * 188
                sz = 188 * 8
                st, data, dt = range_get(port, f"/play/{fix_bdmv.info_hash_hex}/{v_id}", off, off + sz - 1, timeout=25.0)
                b_times.append(dt)
                if st != 206 or len(data) != sz:
                    b_ok = False
                elif off % 188 == 0:
                    if not all(data[k] == 0x47 for k in range(0, len(data), 188)):
                        b_ok = False
                        rp.log(f"[{label}] S7 bad 0x47 sync at off={off}")
            results["scenarios"]["S7_bdmv_seek_preload"] = {
                "pass": b_ok,
                "virtual_id": v_id,
                "stat2_hits": b_stat2,
                "preloaded_mb": round(pre_json.get("preloaded_bytes", 0) / (1024 * 1024), 2),
                "p50_ms": round(pct(b_times, 50), 2),
                "p95_ms": round(pct(b_times, 95), 2),
                "max_ms": round(max(b_times), 2),
            }
            rp.log(f"[{label}] S7 {'PASS' if b_ok else 'FAIL'}: {results['scenarios']['S7_bdmv_seek_preload']}")

        # ---- Scenario 8: Head-to-Head Multi-Peer Mixed Swarm (12 peers, 64 MiB) ----
        rp.log(f"[{label}] S8: Mixed Swarm 12 peers (4 fast + 4 med 1MB/s + 2 slow 150KB/s + 2 choked, 64 MiB)")
        set_server_settings(port, cache_size=32 * 1024 * 1024, preload_cache=5, timeout_s=30, is_rust=is_rust)
        pl_s8 = make_fast_payload(64 * 1024 * 1024, 808)
        s8_peers: List[StressSeeder] = []
        for idx in range(4):
            s8_peers.append(mk_seeder(PeerFaultProfile(name=f"fast-{idx}")))
        for idx in range(4):
            s8_peers.append(mk_seeder(PeerFaultProfile(name=f"med-{idx}", throttle_bps=1024 * 1024)))
        for idx in range(2):
            s8_peers.append(mk_seeder(PeerFaultProfile(name=f"slow-{idx}", throttle_bps=150 * 1024)))
        for idx in range(2):
            s8_peers.append(mk_seeder(PeerFaultProfile(name=f"choked-{idx}", always_choke=True)))
        tr_s8 = mk_tracker([p.port for p in s8_peers])
        fix_s8 = rp.build_single_file_torrent("mixed_swarm_64m.mkv", pl_s8, 1024 * 1024, tr_s8.url)
        for p in s8_peers:
            p.register(fix_s8)
        upload_and_wait(port, fix_s8)

        # Sequential 32 MiB stream measuring TTFB + sustained MB/s
        s8_ok = True
        t0 = time.perf_counter()
        conn8 = http.client.HTTPConnection("127.0.0.1", port, timeout=45.0)
        conn8.request("GET", f"/play/{fix_s8.info_hash_hex}/1", headers={"Range": f"bytes=0-{32*1024*1024 - 1}"})
        resp8 = conn8.getresponse()
        first = resp8.read(16384)
        ttfb_ms = (time.perf_counter() - t0) * 1000.0
        rest = resp8.read()
        total_s = time.perf_counter() - t0
        conn8.close()
        got8 = first + rest
        if resp8.status != 206 or got8 != pl_s8[: 32 * 1024 * 1024]:
            s8_ok = False
        st8_r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_s8.info_hash_hex})
        st8 = json.loads(st8_r.body) if st8_r.status == 200 else {}
        seq_mbs = (len(got8) / (1024 * 1024)) / max(total_s, 0.001)

        # 15 seeks competing with mixed swarm
        s8_seeks: List[float] = []
        rng8 = random.Random(808)
        for _ in range(15):
            off = rng8.randint(0, len(pl_s8) - 65536)
            st, data, dt = range_get(port, f"/play/{fix_s8.info_hash_hex}/1", off, off + 65535, timeout=25.0)
            s8_seeks.append(dt)
            if st != 206 or data != pl_s8[off : off + 65536]:
                s8_ok = False
        results["scenarios"]["S8_mixed_swarm_12p"] = {
            "pass": s8_ok,
            "ttfb_ms": round(ttfb_ms, 1),
            "seq_32m_mbs": round(seq_mbs, 2),
            "active_peers": st8.get("active_peers", 0),
            "seeders": st8.get("connected_seeders", 0),
            "seek_p50_ms": round(pct(s8_seeks, 50), 2),
            "seek_p95_ms": round(pct(s8_seeks, 95), 2),
            "seek_max_ms": round(max(s8_seeks), 2),
        }
        rp.log(f"[{label}] S8 {'PASS' if s8_ok else 'FAIL'}: {results['scenarios']['S8_mixed_swarm_12p']}")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_s8.info_hash_hex})

        # ---- Scenario 9: High Half-Open Peer Storm (75 blackhole + 5 real seeders at #75..#79) ----
        rp.log(f"[{label}] S9: Half-Open Peer Storm (75 hanging peers + 5 real seeders at #75..#79)")
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=5, timeout_s=30, is_rust=is_rust)
        pl_s9 = make_fast_payload(2 * 1024 * 1024, 909)
        s9_ports: List[int] = []
        blackholes: List[StressSeeder] = []
        real_s9: List[StressSeeder] = []
        for idx in range(75):
            bh = mk_seeder(PeerFaultProfile(name=f"bh-{idx}", hang_handshake=True))
            blackholes.append(bh)
            s9_ports.append(bh.port)
        for idx in range(5):
            rs = mk_seeder(PeerFaultProfile(name=f"real-{idx}"))
            real_s9.append(rs)
            s9_ports.append(rs.port)
        tr_s9 = mk_tracker(s9_ports)
        fix_s9 = rp.build_single_file_torrent("storm_80p.mkv", pl_s9, 256 * 1024, tr_s9.url)
        for rs in real_s9:
            rs.register(fix_s9)

        t0_s9 = time.perf_counter()
        upload_and_wait(port, fix_s9)
        st9_code, data9, _ = range_get(port, f"/play/{fix_s9.info_hash_hex}/1", 0, 262143, timeout=30.0)
        storm_first_block_s = time.perf_counter() - t0_s9
        st9_r = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_s9.info_hash_hex})
        st9 = json.loads(st9_r.body) if st9_r.status == 200 else {}
        s9_ok = st9_code == 206 and data9 == pl_s9[:262144]
        results["scenarios"]["S9_peer_storm_80p"] = {
            "pass": s9_ok,
            "first_256k_s": round(storm_first_block_s, 3),
            "active_peers": st9.get("active_peers", 0),
            "seeders": st9.get("connected_seeders", 0),
            "total_peers": st9.get("total_peers", 0),
        }
        rp.log(f"[{label}] S9 {'PASS' if s9_ok else 'FAIL'}: {results['scenarios']['S9_peer_storm_80p']}")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_s9.info_hash_hex})

        # ---- Scenario 10: Full End-to-End Lampa Session Lifecycle (10 steps) ----
        rp.log(f"[{label}] S10: Full Lampa Session Lifecycle (magnet+TMDB+M3U+preload+seek+viewed+subs+ep2+fromlast+drop)")
        set_server_settings(port, cache_size=16 * 1024 * 1024, preload_cache=50, timeout_s=30, is_rust=is_rust)
        # Enable TrackTimecode=true
        cur_sets = json.loads(rp.post_json(port, "/settings", {"action": "get"}).body)
        cur_sets["TrackTimecode"] = True
        rp.post_json(port, "/settings", {"action": "set", "sets": cur_sets})

        sd_l = mk_seeder(PeerFaultProfile(name="lampa-4MBs", throttle_bps=4 * 1024 * 1024))
        tr_l = mk_tracker([sd_l.port])
        ep1_l = make_fast_payload(6 * 1024 * 1024, 1001)
        ep2_l = make_fast_payload(6 * 1024 * 1024, 1002)
        sub_l = "1\n00:00:01,000 --> 00:00:03,000\nHello Lampa!\n".encode("utf-8")
        fix_l = rp.build_multi_file_torrent(
            "LampaShow",
            [(["S01E01.mkv"], ep1_l), (["S01E01.srt"], sub_l), (["S01E02.mkv"], ep2_l)],
            256 * 1024,
            tr_l.url,
        )
        sd_l.register(fix_l)
        tmdb_data = json.dumps({"movie": {"id": 550, "title": "Lampa Test", "seasons": 1}}, separators=(",", ":"))
        s10_steps: Dict[str, bool] = {}

        # 1. /echo
        s10_steps["echo"] = rp.http_request(port, "GET", "/echo").status == 200
        # 2. POST /torrents add (magnet + TMDB data + save_to_db)
        r_add = rp.post_json(port, "/torrents", {
            "action": "add", "link": fix_l.magnet, "title": "Lampa Show", "category": "tv",
            "poster": "https://example.com/p.jpg", "data": tmdb_data, "save_to_db": True,
        })
        s10_steps["add"] = r_add.status == 200
        rp.wait_torrent_ready(port, fix_l.info_hash_hex, timeout=20.0)
        # 3. list preserves exact TMDB data
        lst = json.loads(rp.post_json(port, "/torrents", {"action": "list"}).body)
        found = next((x for x in lst if x.get("hash") == fix_l.info_hash_hex), None)
        s10_steps["list_data"] = found is not None and found.get("data") == tmdb_data
        # 4. /stream?m3u
        r_m3u = rp.http_request(port, "GET", f"/stream?link={fix_l.info_hash_hex}&m3u")
        s10_steps["m3u"] = r_m3u.status == 200 and b"#EXTM3U" in r_m3u.body and b"S01E01.mkv" in r_m3u.body
        # 5. /stream?index=1&preload + poll stat=2
        l_stop = threading.Event()
        l_stat2 = 0
        def l_poll() -> None:
            nonlocal l_stat2
            while not l_stop.is_set():
                rr = rp.post_json(port, "/torrents", {"action": "get", "hash": fix_l.info_hash_hex})
                if rr.status == 200 and json.loads(rr.body).get("stat") == 2:
                    l_stat2 += 1
                time.sleep(0.2)
        lp = threading.Thread(target=l_poll, daemon=True)
        lp.start()
        r_lpre = rp.http_request(port, "GET", f"/stream?link={fix_l.info_hash_hex}&index=1&preload&stat", timeout=45.0)
        l_stop.set()
        lp.join(timeout=3.0)
        lpj = json.loads(r_lpre.body) if r_lpre.status == 200 else {}
        s10_steps["preload_ep1"] = r_lpre.status == 200 and l_stat2 >= 1 and lpj.get("preloaded_bytes", 0) > 0
        # 6. Play ep1 head + 35% + 70% + tail
        play_ok = True
        for off in [0, int(len(ep1_l) * 0.35), int(len(ep1_l) * 0.70), len(ep1_l) - 65536]:
            st, d, _ = range_get(port, f"/stream?link={fix_l.info_hash_hex}&index=1&play", off, off + 65535)
            if st != 206 or d != ep1_l[off : off + 65536]:
                play_ok = False
        s10_steps["play_ep1"] = play_ok
        # 7. Viewed timecode
        rp.post_json(port, "/viewed", {"action": "set", "hash": fix_l.info_hash_hex, "file_index": 1, "timecode": 1842.5})
        vl = json.loads(rp.post_json(port, "/viewed", {"action": "list", "hash": fix_l.info_hash_hex}).body)
        s10_steps["viewed_tc"] = any(v.get("file_index") == 1 and abs(v.get("timecode", 0.0) - 1842.5) < 0.01 for v in vl)
        # 8. Subtitles WebVTT
        r_subs = rp.http_request(port, "GET", f"/subs/{fix_l.info_hash_hex}/1")
        tracks = json.loads(r_subs.body) if r_subs.status == 200 else []
        r_vtt = rp.http_request(port, "GET", f"/subs/{fix_l.info_hash_hex}/1?track={tracks[0]['file_index']}") if tracks else None
        s10_steps["subs_vtt"] = bool(tracks) and r_vtt is not None and r_vtt.status == 200 and b"WEBVTT" in r_vtt.body
        # 9. Switch to ep2 (file index 3 because SRT is id=2!)
        r_ep2_pre = rp.http_request(port, "GET", f"/stream?link={fix_l.info_hash_hex}&index=3&preload&stat", timeout=45.0)
        st2, d2, _ = range_get(port, f"/play/{fix_l.info_hash_hex}/3", 0, 65535)
        s10_steps["switch_ep2"] = r_ep2_pre.status == 200 and st2 == 206 and d2 == ep2_l[:65536]
        # 10. m3u&fromlast + drop (stays in DB)
        r_fl = rp.http_request(port, "GET", f"/stream?link={fix_l.info_hash_hex}&m3u&fromlast")
        rp.post_json(port, "/torrents", {"action": "drop", "hash": fix_l.info_hash_hex})
        lst_after = json.loads(rp.post_json(port, "/torrents", {"action": "list"}).body)
        s10_steps["fromlast_drop_db"] = (
            r_fl.status == 200
            and b"S01E02.mkv" in r_fl.body
            and any(x.get("hash") == fix_l.info_hash_hex for x in lst_after)
        )
        s10_ok = all(s10_steps.values())
        results["scenarios"]["S10_lampa_lifecycle"] = {"pass": s10_ok, "stat2_hits": l_stat2, "steps": s10_steps}
        rp.log(f"[{label}] S10 {'PASS' if s10_ok else 'FAIL'}: {results['scenarios']['S10_lampa_lifecycle']}")

        return results
    finally:
        if proc is not None:
            proc.stop()
        for sd in seeders:
            sd.close()
        for tr in trackers:
            tr.close()
        if tmpdir is not None:
            tmpdir.cleanup()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--go-bin", default=DEFAULT_GO_BIN)
    ap.add_argument("--rust-bin", default=DEFAULT_RUST_BIN)
    ap.add_argument("--engine", choices=["both", "go", "rust"], default="both")
    ap.add_argument("--skip-s2", action="store_true")
    args = ap.parse_args()

    go_res = run_engine_scenarios("Go", args.go_bin, is_rust=False, skip_s2=args.skip_s2) if args.engine in ("both", "go") else {"scenarios": {}}
    rs_res = run_engine_scenarios("Rust", args.rust_bin, is_rust=True, skip_s2=args.skip_s2) if args.engine in ("both", "rust") else {"scenarios": {}}

    rp.log("\n" + "=" * 104)
    rp.log("DIFFERENTIAL STRESS & SEEK COMPARISON: GO (MatriX.153) vs RUST (MatriX.153-rs)")
    rp.log("=" * 104)
    all_ok = True
    for key in [
        "S1_preload",
        "S2_seek_torture",
        "S3_adversarial",
        "S4_multifile_readers",
        "S5_preload_cancel",
        "S6_idle_timeout",
        "S7_bdmv_seek_preload",
        "S8_mixed_swarm_12p",
        "S9_peer_storm_80p",
        "S10_lampa_lifecycle",
    ]:
        g = go_res["scenarios"].get(key)
        r = rs_res["scenarios"].get(key)
        if g is None and r is None:
            continue
        ok = (g is None or g.get("pass")) and (r is None or r.get("pass"))
        all_ok = all_ok and ok
        status = "PASS" if ok else "FAIL"
        rp.log(f"[{status}] {key}")
        if g is not None:
            rp.log(f"   Go  : {json.dumps(g)}")
        if r is not None:
            rp.log(f"   Rust: {json.dumps(r)}")
    rp.log("=" * 104)
    rp.log(f"OVERALL: {'ALL PASSED' if all_ok else 'FAILED'}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
