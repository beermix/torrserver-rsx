# torrserver-rsx

English | [Русский](README.ru.md)

Pure-Rust, drop-in alternative to [YouROK/TorrServer](https://github.com/YouROK/TorrServer) (`MatriX.153-rs`), compatible with LAMPA, TorrServer WebUI, DLNA, and WebDAV.

## Features

- **TorrServer API & DB compatibility**: drop-in replacement for LAMPA and existing clients; automatic read-only import from `config.db` (bbolt) into `torsserver.redb`.
- **Virtual optical discs (zero extraction)**: direct streaming of **BDMV**, **DVD `VIDEO_TS`**, **BD-ISO** (UDF 2.50/2.60), and **DVD-ISO** (ISO9660/UDF 1.02) with 192B→188B MPEG-TS rebase, seamless branching, Play-All guard, and ScreenPass ranking.
- **Human-readable disc naming**: reads `BDMV/META/DL/bdmt_*.xml`, `STN_table` (resolution, codec, audio languages), and DVD IFO metadata; labels Extended/Theatrical/Alternate cuts, TV series episodes, and low-bitrate bonuses; RU/EN selection; hides playlist IDs while keeping stable virtual IDs for `viewed` history.
- **Fast peer & seek engine**: pure-Rust BitTorrent (DHT/PEX/uTP/MSE), adaptive BDP pipelining, `Cancel`, intra-piece seeking, 200ms hedging, and accurate live seed/speed preloading for LAMPA.
- **Auto-prefetch of next episode**: near the end of a file (last 15%, ignoring short metadata probes), prefetches the head & tail of the next playlist item at low priority with eviction protection for instant switching.
- **Corrupt-peer protection & smooth preload**: strict SHA-1-gated reads, paranoid single-peer mode with automatic banning of corrupt IPs, scoped preload window, and smooth 1s stats updates.
- **Single static binary**: pure-Rust TLS, low RAM footprint, no CGO or runtime dependencies.

## Quick Install

**Linux / OpenWrt / macOS:**

```sh
curl -fsSL https://raw.githubusercontent.com/beermix/torrserver-rsx/main/install.sh | sh
```

Options: `--port 8090`, `--dir /path/to/data`, `--version v1.1.0`, `--bin-only`, `--uninstall`.

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/beermix/torrserver-rsx/main/install.ps1 | iex
```

## Prebuilt Binaries

Available on the [Releases](https://github.com/beermix/torrserver-rsx/releases/latest) page:

| Platform | File |
|---|---|
| Linux x86_64 (static musl) | `torrserver-rsx-linux-amd64` |
| Linux ARM64 (static musl) | `torrserver-rsx-linux-arm64` |
| Linux ARMv7 (static musl) | `torrserver-rsx-linux-armv7` |
| Windows x86_64 | `torrserver-rsx-windows-amd64.exe` |
| macOS ARM64 / x86_64 (via Actions) | `torrserver-rsx-darwin-arm64` / `torrserver-rsx-darwin-amd64` |

Verify downloads with `checksums.txt`.

## Usage

```sh
torrserver-rsx --port 8090 --path /etc/torrserver
```

Common flags:

- `-p, --port <PORT>` — HTTP port (default `8090`)
- `-d, --path <DIR>` — config & database directory
- `-a, --httpauth` — enable HTTP Basic Auth (`accs.db`)
- `--ssl`, `--sslport <PORT>` — enable HTTPS
- `--webdav` — enable WebDAV server
- `--proxyurl <URL>` / `--proxymode <tracker|peers|full>` — proxy BitTorrent traffic

## Build from Source

```sh
cargo test --workspace
cargo build --release
# Cross-compile for ARM64 OpenWrt/NanoPi:
cargo build --release --target aarch64-unknown-linux-musl
```

## License

[GPL-3.0](LICENSE). Inspired by and API-compatible with [YouROK/TorrServer](https://github.com/YouROK/TorrServer).
