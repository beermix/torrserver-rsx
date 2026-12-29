#!/usr/bin/env python3
"""
Exhaustive differential Go-vs-Rust parity harness for ToRSServer (MatriX.153-rs).

Launches BOTH:
  - Go reference:  <repo>/target/go-torrserver(.exe)
  - Rust target:   <repo>/target/debug/torrserver(.exe)

on ephemeral free loopback TCP ports with isolated temporary directories,
backed by a pure-Python loopback BitTorrent seeder (BEP 3 + BEP 10 + BEP 9
ut_metadata), loopback HTTP tracker, and mock HTTP forward/CONNECT proxy.

Python 3 standard library ONLY (zero pip dependencies).
Exits 0 iff every check in the parity matrix passes.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import http.server
import json
import os
import random
import re
import socket
import socketserver
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple


REPO_ROOT = Path(__file__).resolve().parents[2]
_EXE = ".exe" if os.name == "nt" else ""
DEFAULT_GO_BIN = str(REPO_ROOT / "target" / f"go-torrserver{_EXE}")
DEFAULT_RUST_BIN = str(REPO_ROOT / "target" / "debug" / f"torrserver{_EXE}")

HTTP_TIMEOUT = 20.0
STREAM_TIMEOUT = 30.0
STARTUP_TIMEOUT = 25.0


def log(msg: str) -> None:
    print(msg, flush=True)


# ============================================================================
# Bencode (BEP 3)
# ============================================================================


def bencode(obj: Any) -> bytes:
    if isinstance(obj, bool):
        return f"i{1 if obj else 0}e".encode("ascii")
    if isinstance(obj, int):
        return f"i{obj}e".encode("ascii")
    if isinstance(obj, bytes):
        return f"{len(obj)}:".encode("ascii") + obj
    if isinstance(obj, str):
        raw = obj.encode("utf-8")
        return f"{len(raw)}:".encode("ascii") + raw
    if isinstance(obj, (list, tuple)):
        return b"l" + b"".join(bencode(x) for x in obj) + b"e"
    if isinstance(obj, dict):
        items: List[Tuple[bytes, Any]] = []
        for k, v in obj.items():
            kb = k if isinstance(k, bytes) else str(k).encode("utf-8")
            items.append((kb, v))
        items.sort(key=lambda kv: kv[0])
        out = bytearray(b"d")
        for kb, v in items:
            out.extend(bencode(kb))
            out.extend(bencode(v))
        out.append(ord("e"))
        return bytes(out)
    raise TypeError(f"Unsupported bencode type: {type(obj)!r}")


def bdecode_prefix(data: bytes, offset: int = 0) -> Tuple[Any, int]:
    if offset >= len(data):
        raise ValueError("unexpected EOF in bencode")
    ch = data[offset : offset + 1]
    if ch == b"i":
        end = data.index(b"e", offset + 1)
        return int(data[offset + 1 : end]), end + 1
    if ch == b"l":
        offset += 1
        lst = []
        while data[offset : offset + 1] != b"e":
            val, offset = bdecode_prefix(data, offset)
            lst.append(val)
        return lst, offset + 1
    if ch == b"d":
        offset += 1
        d: Dict[bytes, Any] = {}
        while data[offset : offset + 1] != b"e":
            k, offset = bdecode_prefix(data, offset)
            if not isinstance(k, bytes):
                raise ValueError("bencode dict key must be bytes")
            v, offset = bdecode_prefix(data, offset)
            d[k] = v
        return d, offset + 1
    if ch.isdigit():
        colon = data.index(b":", offset)
        length = int(data[offset:colon])
        start = colon + 1
        end = start + length
        if end > len(data):
            raise ValueError("bencode byte string truncated")
        return data[start:end], end
    raise ValueError(f"invalid bencode token at {offset}: {ch!r}")


# ============================================================================
# Synthetic Torrent / BDMV / DVD Builders
# ============================================================================


@dataclass
class TorrentFixture:
    name: str
    info_hash: bytes
    info_hash_hex: str
    info_bytes: bytes
    torrent_bytes: bytes
    payload: bytes
    piece_length: int
    files_by_relpath: Dict[str, bytes]
    tracker_url: str

    @property
    def magnet(self) -> str:
        dn = urllib.parse.quote(self.name)
        tr = urllib.parse.quote(self.tracker_url, safe="")
        return f"magnet:?xt=urn:btih:{self.info_hash_hex}&dn={dn}&tr={tr}"

    @property
    def piece_count(self) -> int:
        return (len(self.payload) + self.piece_length - 1) // self.piece_length


def build_single_file_torrent(
    filename: str,
    data: bytes,
    piece_length: int,
    tracker_url: str,
) -> TorrentFixture:
    pieces = bytearray()
    for off in range(0, len(data), piece_length):
        pieces.extend(hashlib.sha1(data[off : off + piece_length]).digest())

    info: Dict[bytes, Any] = {
        b"length": len(data),
        b"name": filename.encode("utf-8"),
        b"piece length": piece_length,
        b"pieces": bytes(pieces),
    }
    info_bytes = bencode(info)
    info_hash = hashlib.sha1(info_bytes).digest()
    meta: Dict[bytes, Any] = {
        b"announce": tracker_url.encode("utf-8"),
        b"info": info,
    }
    torrent_bytes = bencode(meta)
    return TorrentFixture(
        name=filename,
        info_hash=info_hash,
        info_hash_hex=info_hash.hex(),
        info_bytes=info_bytes,
        torrent_bytes=torrent_bytes,
        payload=data,
        piece_length=piece_length,
        files_by_relpath={filename: data},
        tracker_url=tracker_url,
    )


def build_multi_file_torrent(
    root_name: str,
    entries: Sequence[Tuple[Sequence[str], bytes]],
    piece_length: int,
    tracker_url: str,
) -> TorrentFixture:
    payload_buf = bytearray()
    b_files = []
    files_map: Dict[str, bytes] = {}
    for path_parts, content in entries:
        payload_buf.extend(content)
        b_files.append(
            {
                b"length": len(content),
                b"path": [p.encode("utf-8") for p in path_parts],
            }
        )
        rel = "/".join([root_name, *path_parts])
        files_map[rel] = content

    payload = bytes(payload_buf)
    pieces = bytearray()
    for off in range(0, len(payload), piece_length):
        pieces.extend(hashlib.sha1(payload[off : off + piece_length]).digest())

    info: Dict[bytes, Any] = {
        b"files": b_files,
        b"name": root_name.encode("utf-8"),
        b"piece length": piece_length,
        b"pieces": bytes(pieces),
    }
    info_bytes = bencode(info)
    info_hash = hashlib.sha1(info_bytes).digest()
    meta: Dict[bytes, Any] = {
        b"announce": tracker_url.encode("utf-8"),
        b"info": info,
    }
    torrent_bytes = bencode(meta)
    return TorrentFixture(
        name=root_name,
        info_hash=info_hash,
        info_hash_hex=info_hash.hex(),
        info_bytes=info_bytes,
        torrent_bytes=torrent_bytes,
        payload=payload,
        piece_length=piece_length,
        files_by_relpath=files_map,
        tracker_url=tracker_url,
    )


def _randbytes(rng: random.Random, size: int) -> bytes:
    if hasattr(rng, "randbytes"):
        return rng.randbytes(size)
    return rng.getrandbits(size * 8).to_bytes(size, "big")


def make_deterministic_bytes(size: int, seed: int, header: bytes = b"") -> bytes:
    rng = random.Random(seed)
    raw = bytearray(_randbytes(rng, size))
    if header:
        raw[: len(header)] = header[:size]
    return bytes(raw)


def build_m2ts_clip(
    packet_count: int,
    clip_marker: int,
    start_pcr_90k: int,
    pid: int = 0x1011,
) -> bytes:
    """Build valid 192-byte BDAV .m2ts packets (4B arrival header + 188B MPEG-TS)."""
    out = bytearray(packet_count * 192)
    for i in range(packet_count):
        base = i * 192
        # 4-byte BDAV TP_extra_header (arrival timestamp)
        struct.pack_into(">I", out, base, (i * 1000) & 0x3FFFFFFF)

        # 188-byte MPEG-TS packet starts at base + 4
        ts = base + 4
        out[ts] = 0x47  # sync byte
        cc = i & 0x0F
        out[ts + 1] = ((pid >> 8) & 0x1F) | (0x40 if i == 0 else 0x00)
        out[ts + 2] = pid & 0xFF

        if i % 20 == 0:
            # Adaptation field + payload (AFC = 0x30) with valid 42-bit PCR
            out[ts + 3] = 0x30 | cc
            out[ts + 4] = 7  # adaptation_field_length
            out[ts + 5] = 0x10  # PCR_flag
            pcr_base = (start_pcr_90k + i * 900) & ((1 << 33) - 1)
            pcr_ext = 0
            out[ts + 6] = (pcr_base >> 25) & 0xFF
            out[ts + 7] = (pcr_base >> 17) & 0xFF
            out[ts + 8] = (pcr_base >> 9) & 0xFF
            out[ts + 9] = (pcr_base >> 1) & 0xFF
            out[ts + 10] = ((pcr_base & 1) << 7) | 0x7E | ((pcr_ext >> 8) & 1)
            out[ts + 11] = pcr_ext & 0xFF
            payload_start = 12
        else:
            # Payload-only (AFC = 0x10)
            out[ts + 3] = 0x10 | cc
            payload_start = 4

        # Fill payload with deterministic marker pattern
        for j in range(payload_start, 188):
            out[ts + j] = (clip_marker + i + j) & 0xFF
    return bytes(out)


def build_mpls_two_clip(
    clip1: str,
    in1_45k: int,
    out1_45k: int,
    clip2: str,
    in2_45k: int,
    out2_45k: int,
) -> bytes:
    """Build a valid MPLS0200 seamless-branching playlist referencing 2 clips."""

    def make_play_item(clip: str, conn_cond: int, in_45k: int, out_45k: int) -> bytes:
        body = bytearray()
        body.extend(clip.encode("ascii")[:5].ljust(5, b"0"))
        body.extend(b"M2TS")
        body.extend(struct.pack(">H", conn_cond & 0x0F))  # is_multi_angle=0
        body.append(0)  # ref_stc
        body.extend(struct.pack(">II", in_45k, out_45k))
        body.extend(bytes(12))  # UO_mask(8) + flags(1) + still_mode(1) + still_time(2)
        # STN_table (7B): len=5, reserved=0, num_video=1, num_audio=2, num_pg=1
        body.extend(struct.pack(">HHBBB", 5, 0, 1, 2, 1))
        return struct.pack(">H", len(body)) + bytes(body)

    pi0 = make_play_item(clip1, 1, in1_45k, out1_45k)
    pi1 = make_play_item(clip2, 5, in2_45k, out2_45k)  # 5 = seamless reset
    pl_body = struct.pack(">HHH", 0, 2, 0) + pi0 + pi1

    hdr = bytearray(40)
    hdr[0:8] = b"MPLS0200"
    struct.pack_into(">I", hdr, 8, 40)  # PlayList_start_address
    struct.pack_into(">I", hdr, 12, 0)  # PlayListMark_start_address
    return bytes(hdr) + struct.pack(">I", len(pl_body)) + pl_body


def build_clpi_minimal(pid: int = 0x1011) -> bytes:
    """Build a valid HDMV0200 .clpi file with 1-PID EP_map starting at SPN 0."""
    hdr = bytearray(40)
    hdr[0:8] = b"HDMV0200"
    struct.pack_into(">I", hdr, 16, 40)  # CPI_start_address = 40

    # CPI body after 4B length:
    # +0..1: reserved(12b) | cpi_type=1(4b) => 0x00 0x01
    # ep_map_start = cpi_addr + 6 = 46
    # +2..3: reserved(8b) | num_pids=1(8b) => 0x00 0x01
    # +4..15: 12B PID entry (num_coarse=1, num_fine=1, table_start=14)
    pid_entry = bytearray(12)
    struct.pack_into(">H", pid_entry, 0, pid)
    pid_entry[2] = 0x00
    pid_entry[3] = 0x00
    pid_entry[4] = 0x00
    pid_entry[5] = 0x04  # num_coarse = 1 -> (0x04 >> 2) == 1
    pid_entry[6] = 0x00
    pid_entry[7] = 0x01  # num_fine = 1
    struct.pack_into(">I", pid_entry, 8, 14)  # table_start relative to ep_map_start

    # Sub-table at ep_map_start + 14:
    # fine_rel_off = 4 + 8 = 12, 1 coarse entry (8B), 1 fine entry (4B)
    sub = struct.pack(">I", 12) + struct.pack(">Q", 0) + struct.pack(">I", 0)
    cpi_body = bytes([0x00, 0x01, 0x00, 0x01]) + bytes(pid_entry) + sub
    return bytes(hdr) + struct.pack(">I", len(cpi_body)) + cpi_body


def build_synthetic_bdmv_torrent(tracker_url: str) -> Tuple[TorrentFixture, int]:
    """Build a synthetic 2-clip seamless-branching BDMV torrent.

    Returns (fixture, expected_ts_bytes).
    """
    clip1_pkts = 400
    clip2_pkts = 300
    clip1_bytes = build_m2ts_clip(clip1_pkts, clip_marker=0x11, start_pcr_90k=90_000)
    clip2_bytes = build_m2ts_clip(clip2_pkts, clip_marker=0x77, start_pcr_90k=180_000)
    mpls = build_mpls_two_clip(
        "00001",
        45_000,
        45_000 * 601,
        "00002",
        90_000,
        90_000 + 45_000 * 600,
    )
    clpi1 = build_clpi_minimal()
    clpi2 = build_clpi_minimal()

    entries = [
        (["BDMV", "PLAYLIST", "00001.mpls"], mpls),
        (["BDMV", "CLIPINF", "00001.clpi"], clpi1),
        (["BDMV", "CLIPINF", "00002.clpi"], clpi2),
        (["BDMV", "STREAM", "00001.m2ts"], clip1_bytes),
        (["BDMV", "STREAM", "00002.m2ts"], clip2_bytes),
    ]
    fixture = build_multi_file_torrent("BDMV_Disc", entries, 32768, tracker_url)
    expected_ts_len = (clip1_pkts + clip2_pkts) * 188
    return fixture, expected_ts_len


def build_vmg_ifo() -> bytes:
    buf = bytearray(4096)
    buf[0:12] = b"DVDVIDEO-VMG"
    struct.pack_into(">I", buf, 0xC4, 1)  # TT_SRPT at sector 1 (offset 2048)
    off = 2048
    struct.pack_into(">H", buf, off, 1)  # nr_titles = 1
    struct.pack_into(">I", buf, off + 4, 8 + 12 - 1)  # last_byte
    e = off + 8
    buf[e + 1] = 1  # num_angles
    struct.pack_into(">H", buf, e + 2, 2)  # num_chapters
    buf[e + 6] = 1  # vts_num = 1
    buf[e + 7] = 1  # vts_title_num = 1
    return bytes(buf)


def build_vts_ifo(vob1_sectors: int, vob2_sectors: int) -> bytes:
    """Build valid VTS_01_0.IFO with 1 PGC spanning 2 cells across VTS_01_1 & VTS_01_2."""
    buf = bytearray(4096)
    buf[0:12] = b"DVDVIDEO-VTS"
    struct.pack_into(">I", buf, 0xCC, 1)  # VTS_PGCIT at sector 1 (offset 2048)

    pgcit = 2048
    struct.pack_into(">H", buf, pgcit, 1)  # nr_srp = 1
    struct.pack_into(">I", buf, pgcit + 4, 2047)  # last_byte within sector

    # SRP 0 at pgcit + 8 (8 bytes)
    struct.pack_into(">I", buf, pgcit + 8, 0x81000000)
    struct.pack_into(">I", buf, pgcit + 12, 16)  # pgc_rel_off = 16 -> pgc_off = 2064

    pgc = pgcit + 16
    buf[pgc + 3] = 2  # nr_cells = 2
    # BCD duration: 00h 25m 00s @ 30fps (0xC0) -> 1500s
    buf[pgc + 4 : pgc + 8] = bytes([0x00, 0x25, 0x00, 0xC0])
    struct.pack_into(">H", buf, pgc + 0xE8, 0xEC)  # cpbit_rel = 236 -> 2300

    cpbit = pgc + 0xEC
    # Cell 0: sectors [0, vob1_sectors - 1]
    struct.pack_into(">I", buf, cpbit + 0, 0)
    struct.pack_into(">I", buf, cpbit + 8, 0)
    struct.pack_into(">I", buf, cpbit + 20, vob1_sectors - 1)
    # Cell 1: sectors [vob1_sectors, vob1_sectors + vob2_sectors - 1]
    c1 = cpbit + 24
    struct.pack_into(">I", buf, c1 + 0, 0)
    struct.pack_into(">I", buf, c1 + 8, vob1_sectors)
    struct.pack_into(">I", buf, c1 + 20, vob1_sectors + vob2_sectors - 1)
    return bytes(buf)


def build_vob_sectors(sector_count: int, seed: int) -> bytes:
    rng = random.Random(seed)
    out = bytearray(sector_count * 2048)
    for s in range(sector_count):
        base = s * 2048
        # MPEG-PS Pack Start Code (00 00 01 BA)
        out[base : base + 4] = b"\x00\x00\x01\xba"
        out[base + 4 : base + 2048] = _randbytes(rng, 2044)
    return bytes(out)


def build_synthetic_dvd_torrent(tracker_url: str) -> Tuple[TorrentFixture, bytes]:
    """Build a synthetic DVD VIDEO_TS torrent with VTS_01_0.IFO + VTS_01_1/2.VOB.

    Returns (fixture, expected_concat_vob_bytes).
    """
    vob1_sectors = 32  # 64 KiB
    vob2_sectors = 32  # 64 KiB
    vmg = build_vmg_ifo()
    vts_ifo = build_vts_ifo(vob1_sectors, vob2_sectors)
    vob1 = build_vob_sectors(vob1_sectors, seed=201)
    vob2 = build_vob_sectors(vob2_sectors, seed=202)
    entries = [
        (["VIDEO_TS", "VIDEO_TS.IFO"], vmg),
        (["VIDEO_TS", "VTS_01_0.IFO"], vts_ifo),
        (["VIDEO_TS", "VTS_01_1.VOB"], vob1),
        (["VIDEO_TS", "VTS_01_2.VOB"], vob2),
    ]
    fixture = build_multi_file_torrent("DVD_Disc", entries, 32768, tracker_url)
    return fixture, vob1 + vob2


def build_multi_media_torrent(tracker_url: str) -> Tuple[TorrentFixture, Dict[str, bytes]]:
    """Build the multi-file media torrent with MKV + UTF-8 SRT + CP1251 SRT + ASS + MKA.

    Alphabetical path order guarantees movie_s01e01.mkv has id=1:
      1. MultiMovie/movie_s01e01.mkv        (512 KiB)
      2. MultiMovie/movie_s01e01.srt        (UTF-8 SRT)
      3. MultiMovie/movie_s01e01_audio.mka  (16 KiB external audio)
      4. MultiMovie/movie_s01e01_ru.srt     (CP1251 Russian SRT)
      5. MultiMovie/movie_s01e02.mkv        (64 KiB second episode for fromlast)
      6. MultiMovie/subs/movie_s01e01.ass   (ASS subtitle)
    """
    mkv1 = make_deterministic_bytes(512 * 1024, seed=101, header=b"\x1a\x45\xdf\xa3")
    mkv2 = make_deterministic_bytes(64 * 1024, seed=102, header=b"\x1a\x45\xdf\xa3")
    mka = make_deterministic_bytes(16 * 1024, seed=103, header=b"\x1a\x45\xdf\xa3")

    srt_utf8 = (
        "1\r\n"
        "00:00:01,000 --> 00:00:03,500\r\n"
        "Hello World\r\n"
        "Line two\r\n\r\n"
        "2\r\n"
        "00:00:05,250 --> 00:00:08,000\r\n"
        "Second cue here\r\n"
    ).encode("utf-8")

    srt_cp1251 = (
        "1\r\n"
        "00:00:01,500 --> 00:00:04,250\r\n"
        "Привет, мир!\r\n"
        "Проверка кодировки CP1251\r\n\r\n"
        "2\r\n"
        "00:00:06,000 --> 00:00:09,000\r\n"
        "Вторая строка субтитров\r\n"
    ).encode("cp1251")

    ass_utf8 = (
        "[Script Info]\r\n"
        "Title: Parity ASS\r\n"
        "ScriptType: v4.00+\r\n\r\n"
        "[V4+ Styles]\r\n"
        "Format: Name, Fontname, Fontsize\r\n"
        "Style: Default,Arial,20\r\n\r\n"
        "[Events]\r\n"
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\r\n"
        "Dialogue: 0,0:00:02.00,0:00:05.50,Default,,0,0,0,,{\\i1}Italic ASS line{\\i0}\\NSecond line\r\n"
        "Dialogue: 0,0:00:06.10,0:00:09.90,Default,,0,0,0,,Plain dialogue, with comma\r\n"
    ).encode("utf-8")

    entries = [
        (["movie_s01e01.mkv"], mkv1),
        (["movie_s01e01.srt"], srt_utf8),
        (["movie_s01e01_audio.mka"], mka),
        (["movie_s01e01_ru.srt"], srt_cp1251),
        (["movie_s01e02.mkv"], mkv2),
        (["subs", "movie_s01e01.ass"], ass_utf8),
    ]
    fixture = build_multi_file_torrent("MultiMovie", entries, 32768, tracker_url)
    expected = {
        "mkv1": mkv1,
        "mkv2": mkv2,
        "mka": mka,
        "srt_utf8": srt_utf8,
        "srt_cp1251": srt_cp1251,
        "ass_utf8": ass_utf8,
    }
    return fixture, expected


# ============================================================================
# Loopback BitTorrent Seeder (BEP 3 + BEP 8 MSE/PE + BEP 10 + BEP 9 ut_metadata)
# ============================================================================

MSE_P = int(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74"
    "020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F1437"
    "4FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563",
    16,
)
MSE_G = 2
BT_PSTR = b"\x13BitTorrent protocol"


class _RC4:
    """Minimal RC4 stream cipher with MSE 1024-byte initial keystream discard."""

    def __init__(self, key: bytes) -> None:
        s = list(range(256))
        j = 0
        klen = len(key)
        for i in range(256):
            j = (j + s[i] + key[i % klen]) & 0xFF
            s[i], s[j] = s[j], s[i]
        self._s = s
        self._i = 0
        self._j = 0
        self.xor(bytes(1024))

    def xor(self, data: bytes) -> bytes:
        s = self._s
        i = self._i
        j = self._j
        out = bytearray(len(data))
        for idx, b in enumerate(data):
            i = (i + 1) & 0xFF
            j = (j + s[i]) & 0xFF
            s[i], s[j] = s[j], s[i]
            out[idx] = b ^ s[(s[i] + s[j]) & 0xFF]
        self._i = i
        self._j = j
        return bytes(out)


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("socket closed during recv_exact")
        buf.extend(chunk)
    return bytes(buf)


class _PeerStream:
    """Buffered TCP stream supporting optional pre-read bytes and MSE RC4."""

    def __init__(
        self,
        sock: socket.socket,
        prebuf: bytes = b"",
        rx_rc4: Optional[_RC4] = None,
        tx_rc4: Optional[_RC4] = None,
    ) -> None:
        self._sock = sock
        self._prebuf = bytearray(prebuf)
        self._rx_rc4 = rx_rc4
        self._tx_rc4 = tx_rc4

    def recv_exact(self, n: int) -> bytes:
        out = bytearray()
        if self._prebuf:
            take = min(n, len(self._prebuf))
            out.extend(self._prebuf[:take])
            del self._prebuf[:take]
        rem = n - len(out)
        if rem > 0:
            raw = recv_exact(self._sock, rem)
            if self._rx_rc4 is not None:
                raw = self._rx_rc4.xor(raw)
            out.extend(raw)
        return bytes(out)

    def sendall(self, data: bytes) -> None:
        if self._tx_rc4 is not None:
            data = self._tx_rc4.xor(data)
        self._sock.sendall(data)


def _mse_receive_handshake(
    sock: socket.socket,
    first20: bytes,
    skeys: Sequence[bytes],
) -> Tuple[_PeerStream, bytes, int]:
    """Complete BEP 8 MSE/PE receiver handshake (used by Go anacrolix/torrent)."""
    ya_bytes = first20 + recv_exact(sock, 96 - len(first20))
    ya_int = int.from_bytes(ya_bytes, "big")

    xb_int = int.from_bytes(os.urandom(20), "big")
    yb_bytes = pow(MSE_G, xb_int, MSE_P).to_bytes(96, "big")
    # Initiator waits for Yb before sending PadA + req1 hash.
    sock.sendall(yb_bytes)

    s_bytes = pow(ya_int, xb_int, MSE_P).to_bytes(96, "big")
    req1_hash = hashlib.sha1(b"req1" + s_bytes).digest()

    # Synchronize on HASH("req1", S) within up to 512B PadA + 20B hash (532 bytes).
    window = bytearray()
    synced = False
    for _ in range(532):
        b = recv_exact(sock, 1)
        window.extend(b)
        if len(window) > 20:
            del window[:-20]
        if len(window) == 20 and bytes(window) == req1_hash:
            synced = True
            break
    if not synced:
        raise ValueError("MSE failed to synchronize on req1 hash")

    skey_xor = recv_exact(sock, 20)
    req3_hash = hashlib.sha1(b"req3" + s_bytes).digest()
    matched_skey: Optional[bytes] = None
    for cand in skeys:
        req2_hash = hashlib.sha1(b"req2" + cand).digest()
        xored = bytes(a ^ b for a, b in zip(req2_hash, req3_hash))
        if xored == skey_xor:
            matched_skey = cand
            break
    if matched_skey is None:
        raise ValueError("MSE no registered info_hash matched skey")

    dec_a = _RC4(hashlib.sha1(b"keyA" + s_bytes + matched_skey).digest())
    hdr = dec_a.xor(recv_exact(sock, 14))
    if hdr[0:8] != b"\x00" * 8:
        raise ValueError(f"MSE invalid VC: {hdr[0:8].hex()}")
    crypto_provide, pad_c_len = struct.unpack(">IH", hdr[8:14])
    if pad_c_len > 0:
        dec_a.xor(recv_exact(sock, pad_c_len))
    len_ia = struct.unpack(">H", dec_a.xor(recv_exact(sock, 2)))[0]
    ia = dec_a.xor(recv_exact(sock, len_ia)) if len_ia > 0 else b""

    # Prefer Plaintext (1) when offered, otherwise RC4 (2).
    chosen = 1 if (crypto_provide & 1) else 2
    enc_b = _RC4(hashlib.sha1(b"keyB" + s_bytes + matched_skey).digest())
    reply = enc_b.xor(b"\x00" * 8 + struct.pack(">IH", chosen, 0))
    sock.sendall(reply)

    stream = _PeerStream(
        sock,
        prebuf=ia,
        rx_rc4=dec_a if chosen == 2 else None,
        tx_rc4=enc_b if chosen == 2 else None,
    )
    return stream, matched_skey, chosen


class LoopbackBtSeeder:
    """Multi-torrent pure-Python BitTorrent seeder on 127.0.0.1:0 (Plain + MSE/PE)."""

    UT_METADATA_LOCAL_ID = 1

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._torrents: Dict[bytes, TorrentFixture] = {}
        self.direct_conns: int = 0
        self.per_hash_conns: Dict[str, int] = {}
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(64)
        self._sock.settimeout(0.5)
        self.port: int = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, name="bt-seeder", daemon=True)
        self._thread.start()

    def register(self, fixture: TorrentFixture) -> None:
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
                self.direct_conns += 1
                cid = self.direct_conns
            t = threading.Thread(target=self._serve_peer, args=(conn, addr, cid), daemon=True)
            t.start()

    def _serve_peer(self, conn: socket.socket, addr: Tuple[str, int], cid: int) -> None:
        try:
            conn.settimeout(15.0)
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

            first20 = recv_exact(conn, 20)
            if first20 == BT_PSTR:
                proto = "PLAIN"
                stream = _PeerStream(conn, prebuf=first20)
            else:
                with self._lock:
                    skeys = list(self._torrents.keys())
                stream, _skey, chosen = _mse_receive_handshake(conn, first20, skeys)
                proto = f"MSE(method={chosen})"

            # Read 48 bytes first (pstr+reserved+info_hash), reply 68B immediately,
            # then read remaining 20B peer_id (avoids deadlock with any client ordering).
            hs48 = stream.recv_exact(48)
            if hs48[0:20] != BT_PSTR:
                log(f"[SEEDER #{cid}] bad BT pstr after {proto}: {hs48[0:20]!r}")
                return
            info_hash = hs48[28:48]

            with self._lock:
                fixture = self._torrents.get(info_hash)
                if fixture is not None:
                    self.per_hash_conns[fixture.info_hash_hex] = (
                        self.per_hash_conns.get(fixture.info_hash_hex, 0) + 1
                    )
            if fixture is None:
                log(f"[SEEDER #{cid}] unknown info_hash {info_hash.hex()} from {addr}")
                return

            # Reply handshake with BEP 10 extended messaging bit (byte 5, 0x10)
            reserved = bytes([0, 0, 0, 0, 0, 0x10, 0, 0])
            peer_id = b"-PYSEED-000000000001"
            stream.sendall(BT_PSTR + reserved + info_hash + peer_id)

            remote_peer_id = stream.recv_exact(20)
            log(
                f"[SEEDER #{cid}] {proto} handshake OK from {addr[0]}:{addr[1]} "
                f"ih={fixture.info_hash_hex[:10]} peer={remote_peer_id[:8]!r}"
            )

            # BEP 10 Extended Handshake (msg_id=20, ext_id=0)
            ext_hs = bencode(
                {
                    b"m": {b"ut_metadata": self.UT_METADATA_LOCAL_ID},
                    b"metadata_size": len(fixture.info_bytes),
                    b"reqq": 250,
                }
            )
            stream.sendall(struct.pack(">IBB", 2 + len(ext_hs), 20, 0) + ext_hs)

            # Full Bitfield (msg_id=5)
            pc = fixture.piece_count
            bf = bytearray((pc + 7) // 8)
            for idx in range(pc):
                bf[idx // 8] |= 1 << (7 - (idx % 8))
            stream.sendall(struct.pack(">IB", 1 + len(bf), 5) + bytes(bf))

            # Unchoke (msg_id=1)
            stream.sendall(struct.pack(">IB", 1, 1))

            peer_ut_meta_id = 1
            blocks_served = 0
            while not self._stop.is_set():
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
                        try:
                            d, _ = bdecode_prefix(ext_payload, 0)
                            if isinstance(d, dict):
                                m = d.get(b"m")
                                if isinstance(m, dict) and isinstance(m.get(b"ut_metadata"), int):
                                    peer_ut_meta_id = m[b"ut_metadata"]
                        except Exception as exc:
                            log(f"[SEEDER #{cid}] ext handshake parse err: {exc}")
                    elif ext_id == self.UT_METADATA_LOCAL_ID:
                        try:
                            d, _ = bdecode_prefix(ext_payload, 0)
                        except Exception as exc:
                            log(f"[SEEDER #{cid}] ut_metadata parse err: {exc}")
                            continue
                        if isinstance(d, dict) and d.get(b"msg_type") == 0:
                            piece = int(d.get(b"piece", 0))
                            start = piece * 16384
                            if 0 <= start < len(fixture.info_bytes):
                                chunk = fixture.info_bytes[start : start + 16384]
                                hdr = bencode(
                                    {
                                        b"msg_type": 1,
                                        b"piece": piece,
                                        b"total_size": len(fixture.info_bytes),
                                    }
                                )
                                reply = hdr + chunk
                                stream.sendall(
                                    struct.pack(">IBB", 2 + len(reply), 20, peer_ut_meta_id) + reply
                                )
                                log(
                                    f"[SEEDER #{cid}] ut_metadata piece={piece} "
                                    f"len={len(chunk)} -> ext_id={peer_ut_meta_id}"
                                )
                elif msg_id == 2:
                    # Interested -> reinforce Unchoke
                    stream.sendall(struct.pack(">IB", 1, 1))
                elif msg_id == 6 and len(body) >= 13:
                    # Request(index, begin, length) -> Piece(msg_id=7)
                    index, begin, req_len = struct.unpack(">III", body[1:13])
                    abs_start = index * fixture.piece_length + begin
                    abs_end = min(abs_start + req_len, len(fixture.payload))
                    if 0 <= abs_start < abs_end:
                        block = fixture.payload[abs_start:abs_end]
                        stream.sendall(
                            struct.pack(">IBII", 9 + len(block), 7, index, begin) + block
                        )
                        blocks_served += 1
                        if blocks_served == 1 or blocks_served % 32 == 0:
                            log(
                                f"[SEEDER #{cid}] served block #{blocks_served} "
                                f"ih={fixture.info_hash_hex[:10]} piece={index} begin={begin} len={len(block)}"
                            )
        except (EOFError, ConnectionError, OSError):
            pass
        except Exception as exc:
            log(f"[SEEDER #{cid}] peer error from {addr}: {type(exc).__name__}: {exc}")
        finally:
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


# ============================================================================
# Loopback HTTP Tracker
# ============================================================================


class LoopbackHttpTracker:
    """Minimal BEP 3 / BEP 23 compact HTTP tracker returning 127.0.0.1:<seeder_port>."""

    def __init__(self, seeder_port: int) -> None:
        self.seeder_port = seeder_port
        self._lock = threading.Lock()
        self.hits: int = 0
        self.compact_peer = socket.inet_aton("127.0.0.1") + struct.pack(">H", seeder_port)

        tracker_ref = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                with tracker_ref._lock:
                    tracker_ref.hits += 1
                body = bencode(
                    {
                        b"complete": 1,
                        b"incomplete": 0,
                        b"interval": 60,
                        b"peers": tracker_ref.compact_peer,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._httpd.daemon_threads = True
        self.port: int = self._httpd.server_address[1]
        self.url: str = f"http://127.0.0.1:{self.port}/announce"
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.2},
            name="http-tracker",
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        try:
            self._httpd.shutdown()
            self._httpd.server_close()
        except OSError:
            pass
        self._thread.join(timeout=3.0)


# ============================================================================
# Loopback Mock HTTP Proxy (Tracks HTTP forward vs CONNECT tunnels)
# ============================================================================


class LoopbackHttpProxy:
    """HTTP forward + CONNECT proxy that counts plain HTTP requests vs CONNECT tunnels."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.http_hits: int = 0
        self.connect_hits: int = 0
        self.peer_connect_hits: int = 0
        self.connect_targets: List[str] = []
        self.http_targets: List[str] = []
        proxy_ref = self

        class _Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                sock: socket.socket = self.request
                sock.settimeout(10.0)
                try:
                    raw = bytearray()
                    while len(raw) < 16384:
                        chunk = sock.recv(4096)
                        if not chunk:
                            return
                        raw.extend(chunk)
                        if b"\r\n\r\n" in raw:
                            break
                    header_end = raw.find(b"\r\n\r\n")
                    if header_end < 0:
                        return
                    head_text = raw[:header_end].decode("latin-1", errors="replace")
                    first_line = head_text.split("\r\n", 1)[0]
                    parts = first_line.split()
                    if len(parts) < 2:
                        return
                    method, target = parts[0], parts[1]

                    if method.upper() == "CONNECT":
                        host, _, port_s = target.rpartition(":")
                        with proxy_ref._lock:
                            proxy_ref.connect_hits += 1
                            proxy_ref.connect_targets.append(target)
                            if host in ("127.0.0.1", "localhost", "::1", "[::1]"):
                                proxy_ref.peer_connect_hits += 1
                        port = int(port_s)
                        with socket.create_connection((host, port), timeout=10.0) as upstream:
                            upstream.settimeout(10.0)
                            sock.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                            t1 = threading.Thread(
                                target=_pipe_sockets, args=(sock, upstream), daemon=True
                            )
                            t1.start()
                            _pipe_sockets(upstream, sock)
                            t1.join(timeout=5.0)
                    else:
                        parsed = urllib.parse.urlsplit(target)
                        host = parsed.hostname or "127.0.0.1"
                        port = parsed.port or 80
                        path_q = parsed.path or "/"
                        if parsed.query:
                            path_q += "?" + parsed.query
                        with proxy_ref._lock:
                            proxy_ref.http_hits += 1
                            proxy_ref.http_targets.append(target)
                        with socket.create_connection((host, port), timeout=10.0) as upstream:
                            upstream.settimeout(10.0)
                            fwd = (
                                f"{method} {path_q} HTTP/1.1\r\n"
                                f"Host: {host}:{port}\r\n"
                                f"Connection: close\r\n\r\n"
                            ).encode("latin-1")
                            upstream.sendall(fwd)
                            while True:
                                data = upstream.recv(16384)
                                if not data:
                                    break
                                sock.sendall(data)
                except OSError:
                    pass

        self._srv = _Server(("127.0.0.1", 0), Handler)
        self.port: int = self._srv.server_address[1]
        self.url: str = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(
            target=self._srv.serve_forever,
            kwargs={"poll_interval": 0.2},
            name="http-proxy",
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        try:
            self._srv.shutdown()
            self._srv.server_close()
        except OSError:
            pass
        self._thread.join(timeout=3.0)


def _pipe_sockets(src: socket.socket, dst: socket.socket) -> None:
    try:
        while True:
            data = src.recv(16384)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass


# ============================================================================
# HTTP Client Helpers (Explicit Timeouts, No Auto-Redirect)
# ============================================================================


@dataclass
class HttpResp:
    status: int
    headers: Dict[str, str]
    body: bytes

    def header(self, name: str, default: str = "") -> str:
        return self.headers.get(name.lower(), default)

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8"))

    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")


def http_request(
    port: int,
    method: str,
    path: str,
    body: Optional[bytes] = None,
    headers: Optional[Dict[str, str]] = None,
    use_https: bool = False,
    timeout: float = HTTP_TIMEOUT,
) -> HttpResp:
    req_headers = {"Connection": "close"}
    if headers:
        req_headers.update(headers)
    if body is not None and "Content-Length" not in req_headers:
        req_headers["Content-Length"] = str(len(body))

    if use_https:
        ctx = ssl._create_unverified_context()
        conn: http.client.HTTPConnection = http.client.HTTPSConnection(
            "127.0.0.1", port, timeout=timeout, context=ctx
        )
    else:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=req_headers)
        resp = conn.getresponse()
        raw = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return HttpResp(status=resp.status, headers=hdrs, body=raw)
    finally:
        try:
            conn.close()
        except OSError:
            pass


def post_json(
    port: int,
    path: str,
    payload: Any,
    headers: Optional[Dict[str, str]] = None,
    use_https: bool = False,
    timeout: float = HTTP_TIMEOUT,
) -> HttpResp:
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    raw = json.dumps(payload).encode("utf-8")
    return http_request(
        port, "POST", path, body=raw, headers=hdrs, use_https=use_https, timeout=timeout
    )


def post_multipart_torrent(
    port: int,
    filename: str,
    torrent_bytes: bytes,
    fields: Optional[Dict[str, str]] = None,
    headers: Optional[Dict[str, str]] = None,
    use_https: bool = False,
    timeout: float = HTTP_TIMEOUT,
) -> HttpResp:
    boundary = f"----ParityBoundary{uuid.uuid4().hex}"
    body = bytearray()
    if fields:
        for k, v in fields.items():
            body.extend(f"--{boundary}\r\n".encode("ascii"))
            body.extend(f'Content-Disposition: form-data; name="{k}"\r\n\r\n'.encode("utf-8"))
            body.extend(v.encode("utf-8"))
            body.extend(b"\r\n")
    body.extend(f"--{boundary}\r\n".encode("ascii"))
    body.extend(
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/x-bittorrent\r\n\r\n".encode("utf-8")
    )
    body.extend(torrent_bytes)
    body.extend(f"\r\n--{boundary}--\r\n".encode("ascii"))

    hdrs = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
    if headers:
        hdrs.update(headers)
    return http_request(
        port,
        "POST",
        "/torrent/upload",
        body=bytes(body),
        headers=hdrs,
        use_https=use_https,
        timeout=timeout,
    )


def raw_http_over_tcp(port: int, path: str, host_header: str, timeout: float = 10.0) -> Tuple[int, Dict[str, str]]:
    """Send raw plain HTTP/1.1 GET over TCP (used to test splitTLS on the HTTPS port)."""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.settimeout(timeout)
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host_header}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("ascii")
        s.sendall(req)
        data = bytearray()
        while len(data) < 65536:
            try:
                chunk = s.recv(4096)
            except socket.timeout:
                break
            if not chunk:
                break
            data.extend(chunk)
            if b"\r\n\r\n" in data:
                break
    head = bytes(data).split(b"\r\n\r\n", 1)[0].decode("latin-1", errors="replace")
    lines = head.split("\r\n")
    if not lines or not lines[0].startswith("HTTP/"):
        raise RuntimeError(f"Non-HTTP response on port {port}: {head!r}")
    status = int(lines[0].split()[1])
    hdrs: Dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            hdrs[k.strip().lower()] = v.strip()
    return status, hdrs


def basic_auth_header(user: str, password: str) -> Dict[str, str]:
    tok = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {tok}"}


# ============================================================================
# Managed Server Process Lifecycle
# ============================================================================


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class ServerProcess:
    def __init__(
        self,
        label: str,
        binary: str,
        extra_args: Optional[List[str]] = None,
        ssl_enabled: bool = False,
        pre_files: Optional[Dict[str, str]] = None,
    ) -> None:
        self.label = label
        self.binary = binary
        self.http_port = pick_free_port()
        self.bt_port = pick_free_port()
        self.ssl_port = pick_free_port() if ssl_enabled else 0
        self.ssl_enabled = ssl_enabled
        self._tmpdir = tempfile.TemporaryDirectory(prefix=f"parity_{label}_")
        self.dir = self._tmpdir.name
        self.log_path = os.path.join(self.dir, f"{label}.stdout.log")
        self._log_fh = None
        self.proc: Optional[subprocess.Popen[bytes]] = None

        if pre_files:
            for rel, content in pre_files.items():
                full = os.path.join(self.dir, rel)
                os.makedirs(os.path.dirname(full), exist_ok=True)
                with open(full, "w", encoding="utf-8") as f:
                    f.write(content)

        cmd = [
            binary,
            "-i",
            "127.0.0.1",
            "-p",
            str(self.http_port),
            "-d",
            self.dir,
            "--torrentaddr",
            f"127.0.0.1:{self.bt_port}",
        ]
        if ssl_enabled:
            cmd.extend(["--ssl", "--sslport", str(self.ssl_port)])
        if extra_args:
            cmd.extend(extra_args)
        self.cmd = cmd

    def start(self, wait_https: bool = False) -> None:
        self._log_fh = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            self.cmd,
            cwd=self.dir,
            stdin=subprocess.DEVNULL,
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + STARTUP_TIMEOUT
        last_err: Optional[str] = None
        probe_port = self.ssl_port if wait_https else self.http_port
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"{self.label} exited early (code={self.proc.returncode}). "
                    f"Log tail:\n{self.tail_log()}"
                )
            try:
                r = http_request(
                    probe_port, "GET", "/echo", use_https=wait_https, timeout=2.0
                )
                if r.status == 200:
                    return
                last_err = f"HTTP {r.status}"
            except Exception as exc:
                last_err = str(exc)
            time.sleep(0.15)
        raise RuntimeError(
            f"{self.label} failed to become ready on port {probe_port} within {STARTUP_TIMEOUT}s "
            f"(last_err={last_err}). Log tail:\n{self.tail_log()}"
        )

    def tail_log(self, max_bytes: int = 4000) -> str:
        try:
            with open(self.log_path, "rb") as f:
                f.seek(0, os.SEEK_END)
                sz = f.tell()
                f.seek(max(0, sz - max_bytes))
                return f.read().decode("utf-8", errors="replace")
        except OSError:
            return "<no log>"

    def stop(self) -> None:
        if self.proc is not None:
            try:
                if self.proc.poll() is None:
                    self.proc.terminate()
                    try:
                        self.proc.wait(timeout=5.0)
                    except subprocess.TimeoutExpired:
                        self.proc.kill()
                        self.proc.wait(timeout=5.0)
            except OSError:
                pass
            self.proc = None
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            except OSError:
                pass
            self._log_fh = None
        try:
            self._tmpdir.cleanup()
        except OSError:
            pass


# ============================================================================
# Parity Check Runner & Result Accounting
# ============================================================================


@dataclass
class CheckResult:
    name: str
    passed: bool
    go_info: str
    rust_info: str
    detail: str = ""


class ParitySuite:
    def __init__(self) -> None:
        self.results: List[CheckResult] = []

    def run_check(self, name: str, fn: Callable[[], Tuple[str, str, str]]) -> None:
        log(f"[RUN ] {name} ...")
        try:
            go_info, rust_info, detail = fn()
            self.results.append(CheckResult(name, True, go_info, rust_info, detail))
            log(f"[PASS] {name} | Go={go_info} | Rust={rust_info}")
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            self.results.append(CheckResult(name, False, "-", "-", err))
            log(f"[FAIL] {name} | {err}")
            traceback.print_exc()
            sys.stdout.flush()

    def print_summary(self) -> bool:
        log("\n" + "=" * 108)
        log("TORRSERVER GO-VS-RUST PARITY MATRIX SUMMARY")
        log("=" * 108)
        header = f"{'STATUS':<6} | {'CHECK':<34} | {'GO REFERENCE':<24} | {'RUST TARGET':<24} | DETAILS"
        log(header)
        log("-" * 108)
        passed = 0
        for r in self.results:
            st = "PASS" if r.passed else "FAIL"
            if r.passed:
                passed += 1
            log(
                f"{st:<6} | {r.name[:34]:<34} | {r.go_info[:24]:<24} | "
                f"{r.rust_info[:24]:<24} | {r.detail}"
            )
        log("=" * 108)
        total = len(self.results)
        log(f"TOTAL: {passed}/{total} PASSED, {total - passed} FAILED")
        return passed == total


def assert_eq(actual: Any, expected: Any, msg: str = "") -> None:
    if actual != expected:
        raise AssertionError(f"{msg}: expected {expected!r}, got {actual!r}")


def assert_true(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def configure_isolated_bt(port: int, is_rust: bool, track_timecode: bool = False) -> Dict[str, Any]:
    r = post_json(port, "/settings", {"action": "get"})
    assert_eq(r.status, 200, "settings get before isolated BT config")
    s = r.json()
    s["RetrackersMode"] = 0
    s["DefaultTrackers"] = ""
    s["DisableDHT"] = True
    s["DisableUTP"] = True
    s["DisableUPNP"] = True
    s["EnableLPD"] = False
    s["EnableBonjour"] = False
    s["EnableDLNA"] = False
    s["TrackTimecode"] = track_timecode
    if is_rust:
        s["EnableVirtualDiscs"] = True
        s["ShowRawDiscFiles"] = False
    r2 = post_json(port, "/settings", {"action": "set", "sets": s})
    assert_eq(r2.status, 200, "settings set isolated BT config")
    return s


def wait_torrent_ready(port: int, info_hash: str, timeout: float = 20.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: Optional[Dict[str, Any]] = None
    while time.monotonic() < deadline:
        r = post_json(port, "/torrents", {"action": "get", "hash": info_hash}, timeout=12.0)
        if r.status == 200:
            st = r.json()
            last = st
            if st.get("file_stats"):
                return st
        time.sleep(0.2)
    raise AssertionError(f"Torrent {info_hash} metadata not ready on port {port}; last={last!r}")


def wait_virtual_disc_ready(
    port: int, info_hash: str, expected_ext: str, min_id: int, timeout: float = 25.0
) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: Optional[Dict[str, Any]] = None
    while time.monotonic() < deadline:
        r = post_json(port, "/torrents", {"action": "get", "hash": info_hash}, timeout=12.0)
        if r.status == 200:
            st = r.json()
            last = st
            fstats = st.get("file_stats") or []
            if fstats and any(
                int(f["id"]) >= min_id and str(f["path"]).lower().endswith(expected_ext)
                for f in fstats
            ):
                return st
        time.sleep(0.3)
    raise AssertionError(
        f"Virtual disc ({expected_ext}) not resolved for {info_hash} on port {port}; last={last!r}"
    )


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ============================================================================
# Individual Parity Checks (1 .. 10)
# ============================================================================


def run_all_checks(go_bin: str, rust_bin: str) -> bool:
    for label, path in [("Go reference", go_bin), ("Rust target", rust_bin)]:
        if not os.path.isfile(path):
            raise FileNotFoundError(f"{label} binary not found at: {path}")

    suite = ParitySuite()
    servers: List[ServerProcess] = []
    seeder: Optional[LoopbackBtSeeder] = None
    tracker: Optional[LoopbackHttpTracker] = None
    proxy: Optional[LoopbackHttpProxy] = None

    try:
        # Start loopback BitTorrent infrastructure
        seeder = LoopbackBtSeeder()
        tracker = LoopbackHttpTracker(seeder.port)
        proxy = LoopbackHttpProxy()
        log(
            f"[INIT] Loopback BT seeder=:{seeder.port}, tracker=:{tracker.port}, "
            f"proxy=:{proxy.port}"
        )

        # Build & register all 4 synthetic torrents
        single_payload = make_deterministic_bytes(192 * 1024, seed=77, header=b"\x1a\x45\xdf\xa3")
        single_fix = build_single_file_torrent("single_video.mkv", single_payload, 32768, tracker.url)
        multi_fix, multi_files = build_multi_media_torrent(tracker.url)
        bdmv_fix, bdmv_expected_ts_len = build_synthetic_bdmv_torrent(tracker.url)
        dvd_fix, dvd_expected_vob = build_synthetic_dvd_torrent(tracker.url)

        for fix in (single_fix, multi_fix, bdmv_fix, dvd_fix):
            seeder.register(fix)

        # Launch main Go & Rust servers (Rust uses --proxyurl ... --proxymode tracker)
        go_srv = ServerProcess("go_main", go_bin)
        rs_srv = ServerProcess(
            "rs_main",
            rust_bin,
            extra_args=["--proxyurl", proxy.url, "--proxymode", "tracker"],
        )
        servers.extend([go_srv, rs_srv])
        go_srv.start()
        rs_srv.start()
        log(
            f"[INIT] Main servers ready: Go=:{go_srv.http_port} (bt=:{go_srv.bt_port}), "
            f"Rust=:{rs_srv.http_port} (bt=:{rs_srv.bt_port})"
        )

        # --------------------------------------------------------------------
        # 1. GET /echo
        # --------------------------------------------------------------------
        def check_1_echo() -> Tuple[str, str, str]:
            rg = http_request(go_srv.http_port, "GET", "/echo")
            rr = http_request(rs_srv.http_port, "GET", "/echo")
            assert_eq(rg.status, 200, "Go /echo status")
            assert_eq(rr.status, 200, "Rust /echo status")
            assert_true(
                rg.header("content-type").startswith("text/plain"),
                f"Go /echo content-type: {rg.header('content-type')}",
            )
            assert_true(
                rr.header("content-type").startswith("text/plain"),
                f"Rust /echo content-type: {rr.header('content-type')}",
            )
            gt, rt = rg.text().strip(), rr.text().strip()
            assert_true(gt.startswith("MatriX.153"), f"Go /echo body unexpected: {gt!r}")
            assert_true(rt.startswith("MatriX.153-rs"), f"Rust /echo body unexpected: {rt!r}")
            return gt, rt, "HTTP 200 text/plain"

        suite.run_check("1. GET /echo", check_1_echo)

        # --------------------------------------------------------------------
        # 2. POST /settings (def, get, set, PascalCase parity, virtual disc flags)
        # --------------------------------------------------------------------
        def check_2_settings() -> Tuple[str, str, str]:
            assert_eq(post_json(go_srv.http_port, "/settings", {"action": "def"}).status, 200, "Go def")
            assert_eq(post_json(rs_srv.http_port, "/settings", {"action": "def"}).status, 200, "Rust def")

            gs = post_json(go_srv.http_port, "/settings", {"action": "get"}).json()
            rs = post_json(rs_srv.http_port, "/settings", {"action": "get"}).json()

            go_keys = set(gs.keys())
            rs_keys = set(rs.keys())
            missing = go_keys - rs_keys
            extra = rs_keys - go_keys
            assert_eq(missing, set(), "Keys present in Go /settings but missing in Rust")
            assert_eq(
                extra,
                {"EnableVirtualDiscs", "ShowRawDiscFiles"},
                "Extra keys in Rust /settings must be ONLY EnableVirtualDiscs & ShowRawDiscFiles",
            )
            assert_eq(rs["EnableVirtualDiscs"], True, "Rust EnableVirtualDiscs default")
            assert_eq(rs["ShowRawDiscFiles"], False, "Rust ShowRawDiscFiles default")

            # Round-trip mutation on both
            gs_mut = dict(gs)
            gs_mut["CacheSize"] = 134217728
            gs_mut["PreloadCache"] = 40
            gs_mut["MergeAllM3U"] = True
            gs_mut["TrackTimecode"] = True
            assert_eq(
                post_json(go_srv.http_port, "/settings", {"action": "set", "sets": gs_mut}).status,
                200,
                "Go settings set",
            )

            rs_mut = dict(rs)
            rs_mut["CacheSize"] = 134217728
            rs_mut["PreloadCache"] = 40
            rs_mut["MergeAllM3U"] = True
            rs_mut["TrackTimecode"] = True
            rs_mut["EnableVirtualDiscs"] = False
            rs_mut["ShowRawDiscFiles"] = True
            assert_eq(
                post_json(rs_srv.http_port, "/settings", {"action": "set", "sets": rs_mut}).status,
                200,
                "Rust settings set",
            )

            gs2 = post_json(go_srv.http_port, "/settings", {"action": "get"}).json()
            rs2 = post_json(rs_srv.http_port, "/settings", {"action": "get"}).json()
            for k, want in [
                ("CacheSize", 134217728),
                ("PreloadCache", 40),
                ("MergeAllM3U", True),
                ("TrackTimecode", True),
            ]:
                assert_eq(gs2[k], want, f"Go mutated {k}")
                assert_eq(rs2[k], want, f"Rust mutated {k}")
            assert_eq(rs2["EnableVirtualDiscs"], False, "Rust mutated EnableVirtualDiscs")
            assert_eq(rs2["ShowRawDiscFiles"], True, "Rust mutated ShowRawDiscFiles")

            # Reset to def and verify restoration + error status parity
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                r_def = post_json(port, "/settings", {"action": "def"})
                assert_eq(r_def.status, 200, f"{label} def2 status")
                assert_eq(r_def.body, b"", f"{label} def2 empty body")

                r_miss = post_json(port, "/settings", {"action": "set"})
                assert_eq(r_miss.status, 400, f"{label} settings set missing sets -> 400")

                r_bad = post_json(port, "/settings", {"action": ""})
                assert_eq(r_bad.status, 400, f"{label} settings empty action -> 400")

            rs3 = post_json(rs_srv.http_port, "/settings", {"action": "get"}).json()
            assert_eq(rs3["EnableVirtualDiscs"], True, "Rust reset EnableVirtualDiscs")
            assert_eq(rs3["ShowRawDiscFiles"], False, "Rust reset ShowRawDiscFiles")

            # Now configure both for clean loopback BT testing
            configure_isolated_bt(go_srv.http_port, is_rust=False, track_timecode=True)
            configure_isolated_bt(rs_srv.http_port, is_rust=True, track_timecode=True)
            time.sleep(0.5)
            return f"{len(go_keys)} keys", f"{len(rs_keys)} keys (+2 disc)", "exact PascalCase + round-trip + 400s"

        suite.run_check("2. POST /settings (def/get/set)", check_2_settings)

        # --------------------------------------------------------------------
        # 3. POST /torrents (list/add/get/set/drop/rem/wipe) + /torrent/upload
        # --------------------------------------------------------------------
        def check_3_torrents_and_upload() -> Tuple[str, str, str]:
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                rl = post_json(port, "/torrents", {"action": "list"})
                assert_eq(rl.status, 200, f"{label} list empty status")
                assert_eq(rl.json(), [], f"{label} initial list must be []")

            lampa_init = json.dumps({"lampa": {"id": 1001, "method": "movie", "title": "Init"}})
            lampa_upd = json.dumps({"lampa": {"id": 2002, "method": "tv", "season": 2}})
            h = single_fix.info_hash_hex

            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                ra = post_json(
                    port,
                    "/torrents",
                    {
                        "action": "add",
                        "link": single_fix.magnet,
                        "title": "Parity Initial",
                        "poster": "http://example.invalid/poster1.jpg",
                        "category": "movie",
                        "data": lampa_init,
                        "save_to_db": True,
                    },
                )
                assert_eq(ra.status, 200, f"{label} add magnet")
                assert_eq(ra.json()["hash"].lower(), h, f"{label} add hash")

                st = wait_torrent_ready(port, h)
                assert_eq(st["title"], "Parity Initial", f"{label} get title")
                assert_eq(st["poster"], "http://example.invalid/poster1.jpg", f"{label} get poster")
                assert_eq(st["category"], "movie", f"{label} get category")
                assert_eq(st["data"], lampa_init, f"{label} get Lampa data")

                # Allow async SaveTorrentToDB goroutine/task to flush before set
                time.sleep(0.3)

                rset = post_json(
                    port,
                    "/torrents",
                    {
                        "action": "set",
                        "hash": h,
                        "title": "Parity Updated",
                        "poster": "http://example.invalid/poster2.jpg",
                        "category": "tv",
                        "data": lampa_upd,
                    },
                )
                assert_eq(rset.status, 200, f"{label} set")

                st2 = post_json(port, "/torrents", {"action": "get", "hash": h}).json()
                assert_eq(st2["title"], "Parity Updated", f"{label} updated title")
                assert_eq(st2["poster"], "http://example.invalid/poster2.jpg", f"{label} updated poster")
                assert_eq(st2["category"], "tv", f"{label} updated category")
                assert_eq(st2["data"], lampa_upd, f"{label} updated Lampa data")

                assert_eq(
                    post_json(port, "/torrents", {"action": "drop", "hash": h}).status,
                    200,
                    f"{label} drop",
                )
                assert_eq(
                    post_json(port, "/torrents", {"action": "rem", "hash": h}).status,
                    200,
                    f"{label} rem",
                )
                lst_after_rem = post_json(port, "/torrents", {"action": "list"}).json()
                assert_true(
                    all(item["hash"].lower() != h for item in lst_after_rem),
                    f"{label} rem did not remove {h}",
                )

                # Multipart /torrent/upload
                up_data = json.dumps({"lampa": {"uploaded": True, "ep": 1}})
                ru = post_multipart_torrent(
                    port,
                    "single_video.torrent",
                    single_fix.torrent_bytes,
                    fields={
                        "save": "true",
                        "title": "Uploaded Film",
                        "category": "movie",
                        "poster": "http://example.invalid/up.jpg",
                        "data": up_data,
                    },
                )
                assert_eq(ru.status, 200, f"{label} /torrent/upload")
                uj = ru.json()
                assert_eq(uj["hash"].lower(), h, f"{label} upload hash")
                assert_eq(uj["title"], "Uploaded Film", f"{label} upload title")
                assert_eq(uj["data"], up_data, f"{label} upload data")
                wait_torrent_ready(port, h)

                assert_eq(
                    post_json(port, "/torrents", {"action": "wipe"}).status,
                    200,
                    f"{label} wipe",
                )
                assert_eq(
                    post_json(port, "/torrents", {"action": "list"}).json(),
                    [],
                    f"{label} list after wipe",
                )

                # Verify /torrents error status code parity (404 missing hash, 400 bad requests)
                assert_eq(
                    post_json(
                        port,
                        "/torrents",
                        {"action": "get", "hash": "0000000000000000000000000000000000000000"},
                    ).status,
                    404,
                    f"{label} /torrents get unknown hash -> 404",
                )
                assert_eq(
                    post_json(port, "/torrents", {"action": "get"}).status,
                    400,
                    f"{label} /torrents get empty hash -> 400",
                )
                assert_eq(
                    post_json(port, "/torrents", {"action": "add"}).status,
                    400,
                    f"{label} /torrents add empty link -> 400",
                )
                assert_eq(
                    post_json(port, "/torrents", {"action": "invalid_action_xyz"}).status,
                    400,
                    f"{label} /torrents unknown action -> 400",
                )

            return "all CRUD+upload+err OK", "all CRUD+upload+err OK", "Lampa JSON preserved, 400/404 parity"

        suite.run_check("3. POST /torrents + /torrent/upload", check_3_torrents_and_upload)

        # --------------------------------------------------------------------
        # 4. POST /viewed (set/list/rem + TrackTimecode=false zeroes timecode)
        # --------------------------------------------------------------------
        def check_4_viewed() -> Tuple[str, str, str]:
            vh = "0123456789abcdef0123456789abcdef01234567"
            for label, port, is_rs in [
                ("Go", go_srv.http_port, False),
                ("Rust", rs_srv.http_port, True),
            ]:
                configure_isolated_bt(port, is_rust=is_rs, track_timecode=True)
                assert_eq(
                    post_json(
                        port,
                        "/viewed",
                        {"action": "set", "hash": vh, "file_index": 1, "timecode": 123.5},
                    ).status,
                    200,
                    f"{label} viewed set (TrackTimecode=true)",
                )
                vl = post_json(port, "/viewed", {"action": "list", "hash": vh}).json()
                assert_eq(len(vl), 1, f"{label} viewed list len")
                assert_eq(vl[0]["hash"], vh, f"{label} viewed hash")
                assert_eq(vl[0]["file_index"], 1, f"{label} viewed file_index")
                assert_true(
                    abs(float(vl[0]["timecode"]) - 123.5) < 1e-3,
                    f"{label} viewed timecode={vl[0]['timecode']}",
                )

                assert_eq(
                    post_json(
                        port, "/viewed", {"action": "rem", "hash": vh, "file_index": 1}
                    ).status,
                    200,
                    f"{label} viewed rem",
                )
                vl_empty = post_json(port, "/viewed", {"action": "list", "hash": vh}).json()
                assert_eq(vl_empty or [], [], f"{label} viewed empty after rem")

                # TrackTimecode=false MUST zero stored timecode
                configure_isolated_bt(port, is_rust=is_rs, track_timecode=False)
                assert_eq(
                    post_json(
                        port,
                        "/viewed",
                        {"action": "set", "hash": vh, "file_index": 2, "timecode": 456.75},
                    ).status,
                    200,
                    f"{label} viewed set (TrackTimecode=false)",
                )
                vl2 = post_json(port, "/viewed", {"action": "list", "hash": vh}).json()
                assert_eq(len(vl2), 1, f"{label} viewed list len 2")
                assert_eq(vl2[0]["file_index"], 2, f"{label} viewed file_index 2")
                tc2 = float(vl2[0].get("timecode", 0.0))
                assert_true(
                    abs(tc2) < 1e-6,
                    f"{label} TrackTimecode=false did not zero timecode: {tc2}",
                )

                post_json(port, "/viewed", {"action": "rem", "hash": vh, "file_index": -1})

            return "tc=123.5, off->0.0", "tc=123.5, off->0.0", "set/list/rem + TrackTimecode parity"

        suite.run_check("4. POST /viewed + TrackTimecode", check_4_viewed)

        # --------------------------------------------------------------------
        # 5. POST /cache (PascalCase schema parity)
        # --------------------------------------------------------------------
        def check_5_cache() -> Tuple[str, str, str]:
            required_keys = {
                "Hash",
                "Capacity",
                "Filled",
                "PiecesLength",
                "PiecesCount",
                "Torrent",
                "Pieces",
                "Readers",
            }
            h = single_fix.info_hash_hex
            summaries: Dict[str, str] = {}
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                ru = post_multipart_torrent(
                    port,
                    "single.torrent",
                    single_fix.torrent_bytes,
                    fields={"save": "true"},
                    timeout=10.0,
                )
                assert_eq(ru.status, 200, f"{label} upload for cache")
                wait_torrent_ready(port, h, timeout=10.0)
                # Trigger a small Range read so cache pieces are actively initialized
                rplay = http_request(
                    port,
                    "GET",
                    f"/play/{h}/1",
                    headers={"Range": "bytes=0-1023"},
                    timeout=10.0,
                )
                assert_eq(rplay.status, 206, f"{label} range read for cache init")

                rc = post_json(port, "/cache", {"action": "get", "hash": h}, timeout=10.0)
                assert_eq(rc.status, 200, f"{label} /cache status")
                cj = rc.json()
                missing = required_keys - set(cj.keys())
                assert_eq(missing, set(), f"{label} /cache missing PascalCase keys")
                assert_eq(cj["Hash"].lower(), h, f"{label} /cache Hash")
                assert_eq(cj["PiecesLength"], single_fix.piece_length, f"{label} PiecesLength")
                assert_eq(cj["PiecesCount"], single_fix.piece_count, f"{label} PiecesCount")
                assert_true(int(cj["Capacity"]) > 0, f"{label} Capacity > 0")
                summaries[label] = f"pieces={cj['PiecesCount']} cap={cj['Capacity']}"

            return summaries["Go"], summaries["Rust"], "8 PascalCase keys exact match"

        suite.run_check("5. POST /cache schema", check_5_cache)

        # --------------------------------------------------------------------
        # 6. GET /download/1 (exact 1 MiB of zeros)
        # --------------------------------------------------------------------
        def check_6_download() -> Tuple[str, str, str]:
            zeros = b"\x00" * 1048576
            # Go registers only GET /download/:size (HEAD returns 404); Rust also supports HEAD.
            rh_go = http_request(go_srv.http_port, "HEAD", "/download/1")
            assert_eq(rh_go.status, 404, "Go HEAD /download/1 expected 404")
            rh_rs = http_request(rs_srv.http_port, "HEAD", "/download/1")
            assert_eq(rh_rs.status, 200, "Rust HEAD /download/1 expected 200")
            assert_eq(rh_rs.header("content-length"), "1048576", "Rust HEAD /download/1 CL")

            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                rg = http_request(port, "GET", "/download/1")
                assert_eq(rg.status, 200, f"{label} GET /download/1")
                assert_eq(len(rg.body), 1048576, f"{label} /download/1 len")
                assert_true(rg.body == zeros, f"{label} /download/1 bytes are not all zeros")
            return "GET 200 (HEAD 404)", "GET 200 (HEAD 200)", "exact 1 MiB zeros"

        suite.run_check("6. GET /download/1", check_6_download)

        # --------------------------------------------------------------------
        # 7. Auxiliary endpoints + WebUI HTML & static JS ETag 304
        # --------------------------------------------------------------------
        def check_7_aux_and_webui() -> Tuple[str, str, str]:
            # /storage/settings
            sg = http_request(go_srv.http_port, "GET", "/storage/settings")
            sr = http_request(rs_srv.http_port, "GET", "/storage/settings")
            assert_eq(sg.status, 200, "Go /storage/settings")
            assert_eq(sr.status, 200, "Rust /storage/settings")
            for k in ("settings", "viewed"):
                assert_true(k in sg.json(), f"Go /storage/settings missing {k}")
                assert_true(k in sr.json(), f"Rust /storage/settings missing {k}")

            # /tmdb/settings
            tg = http_request(go_srv.http_port, "GET", "/tmdb/settings")
            tr = http_request(rs_srv.http_port, "GET", "/tmdb/settings")
            assert_eq(tg.status, 200, "Go /tmdb/settings")
            assert_eq(tr.status, 200, "Rust /tmdb/settings")
            assert_eq(set(tg.json().keys()), set(tr.json().keys()), "/tmdb/settings key parity")

            # /gst/settings
            gg = http_request(go_srv.http_port, "GET", "/gst/settings")
            gr = http_request(rs_srv.http_port, "GET", "/gst/settings")
            assert_eq(gg.status, 200, "Go /gst/settings")
            assert_eq(gr.status, 200, "Rust /gst/settings")
            assert_true("built_in" in gg.json() and "built_in" in gr.json(), "/gst/settings built_in")

            # /ffp/status
            fg = http_request(go_srv.http_port, "GET", "/ffp/status")
            fr = http_request(rs_srv.http_port, "GET", "/ffp/status")
            assert_eq(fg.status, 200, "Go /ffp/status")
            assert_eq(fr.status, 200, "Rust /ffp/status")
            assert_true(
                isinstance(fg.json().get("available"), bool)
                and isinstance(fr.json().get("available"), bool),
                "/ffp/status available bool",
            )

            # GET/POST /waf
            wg = http_request(go_srv.http_port, "GET", "/waf")
            wr = http_request(rs_srv.http_port, "GET", "/waf")
            assert_eq(wg.status, 200, "Go GET /waf")
            assert_eq(wr.status, 200, "Rust GET /waf")
            assert_eq(set(wg.json().keys()), set(wr.json().keys()), "GET /waf key parity")

            waf_payload = {
                "whitelist": "",
                "blacklist": "198.51.100.1",
                "referers": "evil.example.invalid",
            }
            waf_clear = {"whitelist": "", "blacklist": "", "referers": ""}
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                pw = post_json(port, "/waf", waf_payload)
                assert_eq(pw.status, 200, f"{label} POST /waf set")
                pwj = pw.json()
                assert_eq(pwj["ip_enabled"], True, f"{label} waf ip_enabled")
                assert_eq(pwj["referer_enabled"], True, f"{label} waf referer_enabled")
                assert_true(
                    "evil.example.invalid" in pwj["referers"],
                    f"{label} waf custom referer not stored: {pwj['referers']!r}",
                )
                pwc = post_json(port, "/waf", waf_clear)
                assert_eq(pwc.status, 200, f"{label} POST /waf clear")
                pwcj = pwc.json()
                assert_eq(pwcj["ip_enabled"], False, f"{label} waf cleared ip_enabled")
                # Built-in default blocked referers always stay enabled in Go & Rust!
                assert_eq(pwcj["referer_enabled"], True, f"{label} waf built-in referer_enabled")
                assert_eq(pwcj["referers"], "", f"{label} waf cleared custom referers")
                assert_eq(pwcj["blacklist"], "", f"{label} waf cleared blacklist")

            # GET /mediabase
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                mb = http_request(port, "GET", "/mediabase")
                assert_eq(mb.status, 200, f"{label} GET /mediabase")
                base = mb.json().get("base", "")
                assert_true(
                    base.startswith(f"http://127.0.0.1:{port}"),
                    f"{label} /mediabase unexpected: {base!r}",
                )

            # GET / (WebUI HTML + static JS ETag -> 304)
            js_found: Dict[str, str] = {}
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                idx = http_request(port, "GET", "/")
                assert_eq(idx.status, 200, f"{label} GET /")
                html = idx.text()
                assert_true("<html" in html.lower() or "<!doctype html" in html.lower(), f"{label} HTML")
                m = re.search(r'(/static/js/[^"\']+\.js)', html)
                assert_true(m is not None, f"{label} no /static/js/*.js found in index.html")
                js_path = m.group(1)
                js_resp = http_request(port, "GET", js_path)
                assert_eq(js_resp.status, 200, f"{label} GET {js_path}")
                etag = js_resp.header("etag")
                assert_true(bool(etag), f"{label} missing ETag on {js_path}")
                js_304 = http_request(port, "GET", js_path, headers={"If-None-Match": etag})
                assert_eq(js_304.status, 304, f"{label} If-None-Match 304 on {js_path}")
                assert_eq(len(js_304.body), 0, f"{label} 304 body must be empty")
                js_found[label] = f"304 ({os.path.basename(js_path)})"

            return js_found["Go"], js_found["Rust"], "storage/tmdb/gst/ffp/waf/mediabase/WebUI"

        suite.run_check("7. Aux APIs + WebUI ETag 304", check_7_aux_and_webui)

        # --------------------------------------------------------------------
        # 8a. Loopback BT + --proxymode tracker + /stream?stat (regular torrents)
        # --------------------------------------------------------------------
        mh = multi_fix.info_hash_hex
        sh = single_fix.info_hash_hex
        mkv1_bytes = multi_files["mkv1"]
        mkv1_sha = sha256_hex(mkv1_bytes)
        single_sha = sha256_hex(single_payload)

        def check_8a_bt_magnet_proxy_and_stat() -> Tuple[str, str, str]:
            # Snapshot proxy/seeder counts before magnet adds
            proxy_http_before = proxy.http_hits
            seeder_conns_before = seeder.direct_conns

            q_magnet = urllib.parse.quote(multi_fix.magnet, safe="")
            rg = http_request(
                go_srv.http_port, "GET", f"/stream?link={q_magnet}&save&stat", timeout=STREAM_TIMEOUT
            )
            rr = http_request(
                rs_srv.http_port, "GET", f"/stream?link={q_magnet}&save&stat", timeout=STREAM_TIMEOUT
            )
            assert_eq(rg.status, 200, "Go /stream?stat multi")
            assert_eq(rr.status, 200, "Rust /stream?stat multi")
            jg, jr = rg.json(), rr.json()
            assert_eq(jg["hash"].lower(), mh, "Go stat hash")
            assert_eq(jr["hash"].lower(), mh, "Rust stat hash")

            g_fs = [(int(f["id"]), f["path"], int(f["length"])) for f in jg.get("file_stats", [])]
            r_fs = [(int(f["id"]), f["path"], int(f["length"])) for f in jr.get("file_stats", [])]
            assert_eq(r_fs, g_fs, "Multi-file file_stats exact parity (id, path, length)")
            assert_eq(len(r_fs), 6, "Multi-file count")
            assert_eq(r_fs[0][0], 1, "movie_s01e01.mkv must be id=1")
            assert_true(r_fs[0][1].endswith("movie_s01e01.mkv"), f"id=1 path={r_fs[0][1]}")

            # Verify --proxymode tracker on Rust: tracker via HTTP proxy, peers direct!
            http_delta = proxy.http_hits - proxy_http_before
            seeder_delta = seeder.direct_conns - seeder_conns_before
            assert_true(
                http_delta >= 1,
                f"Rust tracker announce did not pass through HTTP proxy (delta={http_delta})",
            )
            assert_eq(
                proxy.peer_connect_hits,
                0,
                f"Peer TCP must NOT use HTTP CONNECT proxy under --proxymode tracker (targets={proxy.connect_targets})",
            )
            assert_true(
                seeder_delta >= 2,
                f"Expected direct loopback seeder connections from Go & Rust (delta={seeder_delta})",
            )
            return (
                f"{len(g_fs)} files",
                f"{len(r_fs)} files proxy={http_delta}",
                f"connect=0 direct_seeder+={seeder_delta}",
            )

        suite.run_check("8a. BT Magnet + Tracker Proxy + stat", check_8a_bt_magnet_proxy_and_stat)

        # --------------------------------------------------------------------
        # 8b. Streaming & HTTP Range Parity (/stream?play & /play/{hash}/1)
        # --------------------------------------------------------------------
        def check_8b_stream_and_ranges() -> Tuple[str, str, str]:
            # Full GET on /stream?link=...&index=1&play and /play/{hash}/1 (multi + single)
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                r_stream = http_request(
                    port, "GET", f"/stream?link={mh}&index=1&play", timeout=STREAM_TIMEOUT
                )
                assert_eq(r_stream.status, 200, f"{label} GET /stream?play")
                assert_eq(len(r_stream.body), len(mkv1_bytes), f"{label} /stream?play len")
                assert_eq(sha256_hex(r_stream.body), mkv1_sha, f"{label} /stream?play SHA-256")

                r_play = http_request(port, "GET", f"/play/{mh}/1", timeout=STREAM_TIMEOUT)
                assert_eq(r_play.status, 200, f"{label} GET /play/{mh}/1")
                assert_eq(sha256_hex(r_play.body), mkv1_sha, f"{label} /play SHA-256")

                # Single-file full GET
                r_s = http_request(port, "GET", f"/play/{sh}/1", timeout=STREAM_TIMEOUT)
                assert_eq(r_s.status, 200, f"{label} single GET /play/{sh}/1")
                assert_eq(sha256_hex(r_s.body), single_sha, f"{label} single SHA-256")

                # HEAD
                r_head = http_request(port, "HEAD", f"/play/{mh}/1", timeout=STREAM_TIMEOUT)
                assert_eq(r_head.status, 200, f"{label} HEAD /play")
                assert_eq(r_head.header("content-length"), str(len(mkv1_bytes)), f"{label} HEAD CL")
                assert_eq(r_head.header("accept-ranges"), "bytes", f"{label} HEAD Accept-Ranges")
                assert_eq(len(r_head.body), 0, f"{label} HEAD empty body")

                # Range: bytes=0-65535 (206)
                r1 = http_request(
                    port, "GET", f"/play/{mh}/1", headers={"Range": "bytes=0-65535"}, timeout=STREAM_TIMEOUT
                )
                assert_eq(r1.status, 206, f"{label} Range 0-65535")
                assert_eq(r1.body, mkv1_bytes[0:65536], f"{label} Range 0-65535 bytes")
                assert_eq(
                    r1.header("content-range"),
                    f"bytes 0-65535/{len(mkv1_bytes)}",
                    f"{label} Content-Range 1",
                )

                # Range: bytes=100000-200000 (206)
                r2 = http_request(
                    port,
                    "GET",
                    f"/stream?link={mh}&index=1&play",
                    headers={"Range": "bytes=100000-200000"},
                    timeout=STREAM_TIMEOUT,
                )
                assert_eq(r2.status, 206, f"{label} Range 100000-200000")
                assert_eq(r2.body, mkv1_bytes[100000:200001], f"{label} Range 100000-200000 bytes")
                assert_eq(
                    r2.header("content-range"),
                    f"bytes 100000-200000/{len(mkv1_bytes)}",
                    f"{label} Content-Range 2",
                )

                # Suffix Range: bytes=-4096 (206)
                r3 = http_request(
                    port, "GET", f"/play/{mh}/1", headers={"Range": "bytes=-4096"}, timeout=STREAM_TIMEOUT
                )
                assert_eq(r3.status, 206, f"{label} Range -4096")
                assert_eq(r3.body, mkv1_bytes[-4096:], f"{label} Range -4096 bytes")
                assert_eq(
                    r3.header("content-range"),
                    f"bytes {len(mkv1_bytes) - 4096}-{len(mkv1_bytes) - 1}/{len(mkv1_bytes)}",
                    f"{label} Content-Range suffix",
                )

                # Out-of-bounds Range: bytes=99999999- (416)
                r4 = http_request(
                    port,
                    "GET",
                    f"/play/{mh}/1",
                    headers={"Range": "bytes=99999999-"},
                    timeout=STREAM_TIMEOUT,
                )
                assert_eq(r4.status, 416, f"{label} Range 99999999- must be 416")

            return f"sha256={mkv1_sha[:12]}", f"sha256={mkv1_sha[:12]}", "200/HEAD/206x3/416 identical"

        suite.run_check("8b. /stream?play & /play Ranges", check_8b_stream_and_ranges)

        # --------------------------------------------------------------------
        # 8c. M3U Playlists (/stream?m3u, /playlist, fromlast, MergeAllM3U)
        # --------------------------------------------------------------------
        def check_8c_m3u_playlists() -> Tuple[str, str, str]:
            for label, port in [("Go", go_srv.http_port), ("Rust", rs_srv.http_port)]:
                rm = http_request(port, "GET", f"/stream?link={mh}&index=1&m3u")
                assert_eq(rm.status, 200, f"{label} /stream?m3u")
                m3u_txt = rm.text()
                assert_true(m3u_txt.startswith("#EXTM3U"), f"{label} #EXTM3U header")
                assert_true(
                    "#EXTVLCOPT:input-slave=" in m3u_txt,
                    f"{label} missing #EXTVLCOPT:input-slave in /stream?m3u",
                )
                assert_true("movie_s01e01" in m3u_txt and "movie_s01e02" in m3u_txt, f"{label} entries")

                # /playlist?hash=...
                rp = http_request(port, "GET", f"/playlist?hash={mh}")
                assert_eq(rp.status, 200, f"{label} /playlist")
                assert_true("#EXTVLCOPT:input-slave=" in rp.text(), f"{label} /playlist input-slave")

                # Mark ep02 (id=5) viewed -> /playlist?hash=...&fromlast should skip ep01
                post_json(port, "/viewed", {"action": "set", "hash": mh, "file_index": 5, "timecode": 0})
                rfl = http_request(port, "GET", f"/playlist?hash={mh}&fromlast")
                assert_eq(rfl.status, 200, f"{label} /playlist?fromlast")
                fl_txt = rfl.text()
                assert_true(
                    "movie_s01e02.mkv" in fl_txt and "movie_s01e01.mkv" not in fl_txt,
                    f"{label} fromlast did not start at ep02: {fl_txt!r}",
                )

                # /playlistall/all.m3u with MergeAllM3U=False vs True
                s = post_json(port, "/settings", {"action": "get"}).json()
                s["MergeAllM3U"] = False
                post_json(port, "/settings", {"action": "set", "sets": s})
                ra_unmerged = http_request(port, "GET", "/playlistall/all.m3u")
                assert_eq(ra_unmerged.status, 200, f"{label} all.m3u unmerged")
                assert_true('type="playlist"' in ra_unmerged.text(), f"{label} unmerged playlist ref")

                s["MergeAllM3U"] = True
                post_json(port, "/settings", {"action": "set", "sets": s})
                ra_merged = http_request(port, "GET", "/playlistall/all.m3u")
                assert_eq(ra_merged.status, 200, f"{label} all.m3u merged")
                assert_true(
                    'type="playlist"' not in ra_merged.text() and "&play" in ra_merged.text(),
                    f"{label} merged all.m3u must inline &play entries",
                )
                s["MergeAllM3U"] = False
                post_json(port, "/settings", {"action": "set", "sets": s})

            return "M3U+slave+fromlast+merge", "M3U+slave+fromlast+merge", "full playlist parity"

        suite.run_check("8c. M3U / playlist / fromlast / merge", check_8c_m3u_playlists)

        # --------------------------------------------------------------------
        # 8d. Subtitles Parity (GET /subs/{hash}/1: SRT UTF-8, CP1251, ASS -> VTT)
        # --------------------------------------------------------------------
        def check_8d_subtitles() -> Tuple[str, str, str]:
            lg = http_request(go_srv.http_port, "GET", f"/subs/{mh}/1")
            lr = http_request(rs_srv.http_port, "GET", f"/subs/{mh}/1")
            assert_eq(lg.status, 200, "Go GET /subs list")
            assert_eq(lr.status, 200, "Rust GET /subs list")
            tracks_g = lg.json()
            tracks_r = lr.json()
            assert_eq(len(tracks_g), 3, f"Go subs track count: {tracks_g!r}")
            assert_eq(len(tracks_r), 3, f"Rust subs track count: {tracks_r!r}")

            by_name_g = {t["name"]: t for t in tracks_g}
            by_name_r = {t["name"]: t for t in tracks_r}
            assert_eq(set(by_name_g.keys()), set(by_name_r.keys()), "Subtitle track names parity")

            for name in ("movie_s01e01.srt", "movie_s01e01_ru.srt", "movie_s01e01.ass"):
                vg = http_request(go_srv.http_port, "GET", by_name_g[name]["url"], timeout=STREAM_TIMEOUT)
                vr = http_request(rs_srv.http_port, "GET", by_name_r[name]["url"], timeout=STREAM_TIMEOUT)
                assert_eq(vg.status, 200, f"Go VTT {name}")
                assert_eq(vr.status, 200, f"Rust VTT {name}")
                assert_true(
                    vg.header("content-type").lower().startswith("text/vtt"),
                    f"Go VTT content-type {name}",
                )
                assert_true(
                    vr.header("content-type").lower().startswith("text/vtt"),
                    f"Rust VTT content-type {name}",
                )
                txt_g = vg.text()
                txt_r = vr.text()
                assert_true(txt_g.startswith("WEBVTT"), f"Go {name} WEBVTT header")
                assert_eq(txt_r, txt_g, f"VTT byte-for-byte parity failed for {name}")

                if name == "movie_s01e01_ru.srt":
                    assert_true("Привет, мир!" in txt_r, "CP1251 Russian text missing in VTT")
                elif name == "movie_s01e01.ass":
                    assert_true("{\\i1}" not in txt_r, "ASS override tags not stripped")
                    assert_true("Italic ASS line\nSecond line" in txt_r, "ASS \\N conversion missing")

            return "3 tracks (SRT/1251/ASS)", "3 tracks (SRT/1251/ASS)", "identical WebVTT output"

        suite.run_check("8d. GET /subs (SRT/CP1251/ASS->VTT)", check_8d_subtitles)

        # --------------------------------------------------------------------
        # 8e. Rust Virtual BDMV Seamless-Branching & DVD VIDEO_TS
        # --------------------------------------------------------------------
        def check_8e_virtual_discs() -> Tuple[str, str, str]:
            # --- BDMV Seamless-Branching ---
            bh = bdmv_fix.info_hash_hex
            # Upload to Go (raw files) & Rust (virtual .ts)
            assert_eq(
                post_multipart_torrent(
                    go_srv.http_port, "bdmv.torrent", bdmv_fix.torrent_bytes, fields={"save": "true"}
                ).status,
                200,
                "Go upload BDMV",
            )
            assert_eq(
                post_multipart_torrent(
                    rs_srv.http_port, "bdmv.torrent", bdmv_fix.torrent_bytes, fields={"save": "true"}
                ).status,
                200,
                "Rust upload BDMV",
            )
            go_bdmv_st = wait_torrent_ready(go_srv.http_port, bh)
            rs_bdmv_st = wait_virtual_disc_ready(rs_srv.http_port, bh, ".ts", 10_000_000)

            rs_bdmv_stat = http_request(
                rs_srv.http_port, "GET", f"/stream?link={bh}&stat", timeout=STREAM_TIMEOUT
            ).json()
            v_entries = rs_bdmv_stat.get("file_stats", [])
            assert_eq(len(v_entries), 1, f"Rust BDMV should hide raw files & expose 1 virtual .ts: {v_entries!r}")
            ventry = v_entries[0]
            vid = int(ventry["id"])
            assert_true(vid >= 10_000_000, f"BDMV virtual id >= 10M, got {vid}")
            assert_true(ventry["path"].lower().endswith(".ts"), f"BDMV virtual path: {ventry['path']}")
            assert_eq(int(ventry["length"]), bdmv_expected_ts_len, "BDMV virtual .ts Content-Length")

            # Full GET of seamless-branching virtual .ts stream
            r_ts = http_request(rs_srv.http_port, "GET", f"/play/{bh}/{vid}", timeout=STREAM_TIMEOUT)
            assert_eq(r_ts.status, 200, "Rust BDMV virtual .ts GET")
            assert_eq(r_ts.header("content-length"), str(bdmv_expected_ts_len), "BDMV Content-Length header")
            ts_bytes = r_ts.body
            assert_eq(len(ts_bytes), bdmv_expected_ts_len, "BDMV streamed byte count")
            for off in range(0, len(ts_bytes), 188):
                if ts_bytes[off] != 0x47:
                    raise AssertionError(
                        f"Missing 0x47 sync byte at TS offset {off} (pkt {off // 188}): 0x{ts_bytes[off]:02x}"
                    )

            # Arbitrary unaligned mid-stream Range seek across Clip 1 -> Clip 2 boundary (75200)
            rng_start, rng_end = 74000, 77000
            r_ts_rng = http_request(
                rs_srv.http_port,
                "GET",
                f"/play/{bh}/{vid}",
                headers={"Range": f"bytes={rng_start}-{rng_end}"},
                timeout=STREAM_TIMEOUT,
            )
            assert_eq(r_ts_rng.status, 206, "Rust BDMV cross-clip Range 206")
            assert_eq(
                r_ts_rng.header("content-range"),
                f"bytes {rng_start}-{rng_end}/{bdmv_expected_ts_len}",
                "BDMV Range Content-Range",
            )
            assert_eq(
                r_ts_rng.body,
                ts_bytes[rng_start : rng_end + 1],
                "BDMV unaligned cross-clip Range bytes must match full stream exactly",
            )

            # --- DVD VIDEO_TS ---
            dh = dvd_fix.info_hash_hex
            assert_eq(
                post_multipart_torrent(
                    rs_srv.http_port, "dvd.torrent", dvd_fix.torrent_bytes, fields={"save": "true"}
                ).status,
                200,
                "Rust upload DVD",
            )
            wait_virtual_disc_ready(rs_srv.http_port, dh, ".vob", 20_000_000)
            rs_dvd_stat = http_request(
                rs_srv.http_port, "GET", f"/stream?link={dh}&stat", timeout=STREAM_TIMEOUT
            ).json()
            dvd_entries = rs_dvd_stat.get("file_stats", [])
            assert_eq(len(dvd_entries), 1, f"Rust DVD virtual entries: {dvd_entries!r}")
            d_entry = dvd_entries[0]
            did = int(d_entry["id"])
            assert_true(did >= 20_000_000, f"DVD virtual id >= 20M, got {did}")
            assert_true(d_entry["path"].lower().endswith(".vob"), f"DVD virtual path: {d_entry['path']}")
            assert_eq(int(d_entry["length"]), len(dvd_expected_vob), "DVD virtual .vob length")

            r_vob = http_request(rs_srv.http_port, "GET", f"/play/{dh}/{did}", timeout=STREAM_TIMEOUT)
            assert_eq(r_vob.status, 200, "Rust DVD virtual .vob GET")
            assert_eq(
                sha256_hex(r_vob.body),
                sha256_hex(dvd_expected_vob),
                "Rust DVD virtual .vob SHA-256 vs VTS_01_1+2",
            )
            # Cross-VOB Range seek (boundary at 65536)
            r_vob_rng = http_request(
                rs_srv.http_port,
                "GET",
                f"/play/{dh}/{did}",
                headers={"Range": "bytes=65000-66000"},
                timeout=STREAM_TIMEOUT,
            )
            assert_eq(r_vob_rng.status, 206, "Rust DVD cross-VOB Range")
            assert_eq(r_vob_rng.body, dvd_expected_vob[65000:66001], "DVD cross-VOB Range bytes")

            return (
                f"raw={len(go_bdmv_st.get('file_stats', []))} files",
                f"BDMV .ts + DVD .vob",
                f"700x188B 0x47 OK + cross-clip Range",
            )

        suite.run_check("8e. Rust Virtual BDMV & DVD Discs", check_8e_virtual_discs)

        # --------------------------------------------------------------------
        # 9. HTTP Basic Auth (-a + accs.db + streamNoAuth)
        # --------------------------------------------------------------------
        def check_9_basic_auth() -> Tuple[str, str, str]:
            accs_json = json.dumps({"admin": "s3cr3t"})
            go_auth = ServerProcess(
                "go_auth", go_bin, extra_args=["-a"], pre_files={"accs.db": accs_json}
            )
            rs_auth = ServerProcess(
                "rs_auth", rust_bin, extra_args=["-a"], pre_files={"accs.db": accs_json}
            )
            servers.extend([go_auth, rs_auth])
            go_auth.start()
            rs_auth.start()

            good_hdr = basic_auth_header("admin", "s3cr3t")
            bad_hdr = basic_auth_header("admin", "wrong")

            for label, port, is_rs in [
                ("Go", go_auth.http_port, False),
                ("Rust", rs_auth.http_port, True),
            ]:
                # Unauthenticated /settings -> 401
                assert_eq(
                    post_json(port, "/settings", {"action": "get"}).status,
                    401,
                    f"{label} unauth /settings must be 401",
                )
                assert_eq(
                    post_json(port, "/settings", {"action": "get"}, headers=bad_hdr).status,
                    401,
                    f"{label} wrong-pass /settings must be 401",
                )
                # Valid Basic Auth -> 200
                r_ok = post_json(port, "/settings", {"action": "get"}, headers=good_hdr)
                assert_eq(r_ok.status, 200, f"{label} valid auth /settings")

                # Configure isolated BT with auth header
                s = r_ok.json()
                s["RetrackersMode"] = 0
                s["DefaultTrackers"] = ""
                s["DisableDHT"] = True
                s["DisableUTP"] = True
                s["DisableUPNP"] = True
                s["EnableLPD"] = False
                s["EnableBonjour"] = False
                s["EnableDLNA"] = False
                assert_eq(
                    post_json(port, "/settings", {"action": "set", "sets": s}, headers=good_hdr).status,
                    200,
                    f"{label} auth settings set",
                )
                time.sleep(0.3)

                # Upload single-file torrent with auth
                ru = post_multipart_torrent(
                    port,
                    "single.torrent",
                    single_fix.torrent_bytes,
                    fields={"save": "true"},
                    headers=good_hdr,
                )
                assert_eq(ru.status, 200, f"{label} auth upload")

                # Wait ready with auth
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    rg = post_json(port, "/torrents", {"action": "get", "hash": sh}, headers=good_hdr)
                    if rg.status == 200 and rg.json().get("file_stats"):
                        break
                    time.sleep(0.2)

                # streamNoAuth: existing torrent /play & /stream?play work WITHOUT auth
                rp = http_request(port, "GET", f"/play/{sh}/1", timeout=STREAM_TIMEOUT)
                assert_eq(rp.status, 200, f"{label} streamNoAuth /play/{sh}/1")
                assert_eq(sha256_hex(rp.body), single_sha, f"{label} streamNoAuth /play SHA-256")

                rs_play = http_request(
                    port, "GET", f"/stream?link={sh}&index=1&play", timeout=STREAM_TIMEOUT
                )
                assert_eq(rs_play.status, 200, f"{label} streamNoAuth /stream?play")

                # /stream?stat WITHOUT auth -> 401
                assert_eq(
                    http_request(port, "GET", f"/stream?link={sh}&stat").status,
                    401,
                    f"{label} /stream?stat unauth must be 401",
                )
                # /play/<unknown>/1 WITHOUT auth -> 401
                assert_eq(
                    http_request(
                        port, "GET", "/play/deadbeefdeadbeefdeadbeefdeadbeefdeadbeef/1"
                    ).status,
                    401,
                    f"{label} unknown hash /play unauth must be 401",
                )

            go_auth.stop()
            rs_auth.stop()
            return "401/200/streamNoAuth OK", "401/200/streamNoAuth OK", "-a + accs.db parity"

        suite.run_check("9. Basic Auth (-a + streamNoAuth)", check_9_basic_auth)

        # --------------------------------------------------------------------
        # 10. HTTPS (--ssl + --force-https + --http-media + splitTLS)
        # --------------------------------------------------------------------
        def check_10_https_and_split_tls() -> Tuple[str, str, str]:
            ssl_flags = ["--force-https", "--http-media"]
            go_ssl = ServerProcess("go_ssl", go_bin, extra_args=ssl_flags, ssl_enabled=True)
            rs_ssl = ServerProcess("rs_ssl", rust_bin, extra_args=ssl_flags, ssl_enabled=True)
            servers.extend([go_ssl, rs_ssl])
            go_ssl.start(wait_https=True)
            rs_ssl.start(wait_https=True)

            info_map: Dict[str, str] = {}
            for label, srv in [("Go", go_ssl), ("Rust", rs_ssl)]:
                # 1. Auto-generated self-signed cert & TLS handshake works
                r_tls = http_request(srv.ssl_port, "GET", "/echo", use_https=True)
                assert_eq(r_tls.status, 200, f"{label} HTTPS /echo")

                # Verify cert/key generated on disk (via /ssl/status or settings)
                s = post_json(srv.ssl_port, "/settings", {"action": "get"}, use_https=True).json()
                assert_true(
                    bool(s.get("SslCert")) and bool(s.get("SslKey")),
                    f"{label} auto-generated SslCert/SslKey not populated",
                )
                assert_true(
                    os.path.isfile(s["SslCert"]) and os.path.isfile(s["SslKey"]),
                    f"{label} cert/key files missing on disk: {s['SslCert']}, {s['SslKey']}",
                )

                # Configure isolated BT over HTTPS
                s["RetrackersMode"] = 0
                s["DefaultTrackers"] = ""
                s["DisableDHT"] = True
                s["DisableUTP"] = True
                s["DisableUPNP"] = True
                s["EnableLPD"] = False
                s["EnableBonjour"] = False
                s["EnableDLNA"] = False
                post_json(srv.ssl_port, "/settings", {"action": "set", "sets": s}, use_https=True)
                time.sleep(0.3)

                # 2. splitTLS: plain HTTP sent directly to SSL port -> 301/307 redirect to https://
                split_status, split_hdrs = raw_http_over_tcp(
                    srv.ssl_port, "/echo", f"127.0.0.1:{srv.ssl_port}"
                )
                assert_true(
                    split_status in (301, 307),
                    f"{label} splitTLS expected 301/307, got {split_status}",
                )
                split_loc = split_hdrs.get("location", "")
                assert_true(
                    split_loc.startswith(f"https://127.0.0.1:{srv.ssl_port}/echo"),
                    f"{label} splitTLS Location unexpected: {split_loc!r}",
                )

                # 3. --force-https on plain HTTP port: GET / redirects to https://
                r_root = http_request(srv.http_port, "GET", "/")
                assert_true(
                    r_root.status in (301, 307),
                    f"{label} --force-https GET / expected 301/307, got {r_root.status}",
                )
                root_loc = r_root.header("location")
                assert_true(
                    root_loc.startswith(f"https://127.0.0.1:{srv.ssl_port}/"),
                    f"{label} --force-https Location unexpected: {root_loc!r}",
                )

                # 4. --http-media: upload over HTTPS, then stream /stream & /play over PLAIN HTTP!
                ru = post_multipart_torrent(
                    srv.ssl_port,
                    "single.torrent",
                    single_fix.torrent_bytes,
                    fields={"save": "true"},
                    use_https=True,
                )
                assert_eq(ru.status, 200, f"{label} HTTPS upload")

                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    rg = post_json(
                        srv.ssl_port, "/torrents", {"action": "get", "hash": sh}, use_https=True
                    )
                    if rg.status == 200 and rg.json().get("file_stats"):
                        break
                    time.sleep(0.2)

                r_http_stream = http_request(
                    srv.http_port,
                    "GET",
                    f"/stream?link={sh}&index=1&play",
                    timeout=STREAM_TIMEOUT,
                )
                assert_eq(r_http_stream.status, 200, f"{label} --http-media /stream over HTTP")
                assert_eq(
                    sha256_hex(r_http_stream.body), single_sha, f"{label} --http-media SHA-256"
                )

                r_http_play = http_request(
                    srv.http_port, "GET", f"/play/{sh}/1", timeout=STREAM_TIMEOUT
                )
                assert_eq(r_http_play.status, 200, f"{label} --http-media /play over HTTP")
                info_map[label] = f"TLS+split({split_status})+media"

            go_ssl.stop()
            rs_ssl.stop()
            return info_map["Go"], info_map["Rust"], "auto-cert, splitTLS, force-https+http-media"

        suite.run_check("10. HTTPS + splitTLS + http-media", check_10_https_and_split_tls)

    finally:
        log("[CLEANUP] Stopping all child servers & loopback services...")
        for srv in servers:
            srv.stop()
        if proxy is not None:
            proxy.close()
        if tracker is not None:
            tracker.close()
        if seeder is not None:
            seeder.close()

    return suite.print_summary()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Differential Go-vs-Rust parity harness for ToRSServer."
    )
    parser.add_argument("--go-bin", default=DEFAULT_GO_BIN, help="Path to Go TorrServer binary")
    parser.add_argument("--rust-bin", default=DEFAULT_RUST_BIN, help="Path to Rust ToRSServer binary")
    args = parser.parse_args()

    try:
        all_ok = run_all_checks(args.go_bin, args.rust_bin)
        return 0 if all_ok else 1
    except Exception as exc:
        log(f"[FATAL] Parity harness aborted: {type(exc).__name__}: {exc}")
        traceback.print_exc()
        sys.stdout.flush()
        return 1


if __name__ == "__main__":
    sys.exit(main())
