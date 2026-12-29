#!/bin/sh
set -eu

REPO="beermix/torrserver-rsx"
PORT="8090"
DATA_DIR=""
VERSION="latest"
BIN_ONLY="0"
UNINSTALL="0"

usage() {
    cat <<EOF
Usage: install.sh [options]

Options:
  --port <N>         HTTP server port (default: 8090)
  --dir <PATH>       Data/config directory
  --version <TAG>    Release tag to install, e.g. v1.4.0 (default: latest)
  --bin-only         Install binary only, do not configure a service
  --uninstall        Stop/remove service and binary (keeps data directory)
  -h, --help         Show this help
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --port)
            PORT="$2"
            shift 2
            ;;
        --dir)
            DATA_DIR="$2"
            shift 2
            ;;
        --version)
            VERSION="$2"
            shift 2
            ;;
        --bin-only)
            BIN_ONLY="1"
            shift
            ;;
        --uninstall)
            UNINSTALL="1"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

log() {
    printf '[torrserver-rsx] %s\n' "$*"
}

die() {
    printf '[torrserver-rsx] ERROR: %s\n' "$*" >&2
    exit 1
}

download() {
    url="$1"
    dest="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$url" -o "$dest"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$dest" "$url"
    else
        die "Neither curl nor wget is installed."
    fi
}

detect_platform() {
    raw_os="$(uname -s | tr '[:upper:]' '[:lower:]')"
    case "$raw_os" in
        linux) OS="linux" ;;
        darwin) OS="darwin" ;;
        *) die "Unsupported OS: $raw_os" ;;
    esac

    raw_arch="$(uname -m | tr '[:upper:]' '[:lower:]')"
    case "$raw_arch" in
        x86_64|amd64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        armv7*|armhf|armv6*) ARCH="armv7" ;;
        *) die "Unsupported architecture: $raw_arch" ;;
    esac

    if [ "$OS" = "darwin" ] && [ "$ARCH" = "armv7" ]; then
        die "Unsupported platform: $OS/$ARCH"
    fi

    ASSET="torrserver-rsx-${OS}-${ARCH}"
}

is_openwrt() {
    [ -f /etc/openwrt_release ]
}

has_systemd() {
    [ "$OS" = "linux" ] && command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]
}

do_uninstall() {
    if is_openwrt; then
        if [ -x /etc/init.d/torrserver ]; then
            /etc/init.d/torrserver stop >/dev/null 2>&1 || :
            /etc/init.d/torrserver disable >/dev/null 2>&1 || :
        fi
        rm -f /etc/init.d/torrserver /usr/bin/torrserver
        log "Removed OpenWrt service and /usr/bin/torrserver (data dir preserved)."
    elif has_systemd; then
        systemctl stop torrserver-rsx >/dev/null 2>&1 || :
        systemctl disable torrserver-rsx >/dev/null 2>&1 || :
        rm -f /etc/systemd/system/torrserver-rsx.service /usr/local/bin/torrserver-rsx
        systemctl daemon-reload >/dev/null 2>&1 || :
        log "Removed systemd service and /usr/local/bin/torrserver-rsx (data dir preserved)."
    else
        rm -f /usr/local/bin/torrserver-rsx "$HOME/.local/bin/torrserver-rsx"
        log "Removed torrserver-rsx binary (data dir preserved)."
    fi
}

verify_checksum() {
    bin_path="$1"
    sums_path="$2"
    asset_name="$3"
    expected="$(awk -v f="$asset_name" '$2 == f || $2 == "*"f { print $1; exit }' "$sums_path")"
    if [ -z "$expected" ]; then
        log "Warning: checksum entry for $asset_name not found, skipping verification."
        return 0
    fi
    if command -v sha256sum >/dev/null 2>&1; then
        actual="$(sha256sum "$bin_path" | awk '{ print $1 }')"
    elif command -v shasum >/dev/null 2>&1; then
        actual="$(shasum -a 256 "$bin_path" | awk '{ print $1 }')"
    else
        log "Warning: sha256sum/shasum not found, skipping verification."
        return 0
    fi
    if [ "$actual" != "$expected" ]; then
        die "SHA-256 mismatch for $asset_name (expected $expected, got $actual)"
    fi
    log "SHA-256 verified."
}

install_atomic() {
    src="$1"
    dst="$2"
    dst_dir="$(dirname "$dst")"
    mkdir -p "$dst_dir"
    cp "$src" "${dst}.new"
    chmod 0755 "${dst}.new"
    mv -f "${dst}.new" "$dst"
}

check_health() {
    url="http://127.0.0.1:${PORT}/echo"
    i=0
    while [ "$i" -lt 10 ]; do
        if command -v curl >/dev/null 2>&1; then
            resp="$(curl -fsS --max-time 2 "$url" 2>/dev/null || :)"
        elif command -v wget >/dev/null 2>&1; then
            resp="$(wget -qO- --timeout=2 "$url" 2>/dev/null || :)"
        else
            resp=""
        fi
        if [ -n "$resp" ]; then
            log "Server is up: $resp ($url)"
            return 0
        fi
        i=$((i + 1))
        sleep 1
    done
    log "Warning: server did not respond on $url within 10s."
    return 0
}

detect_platform

if [ "$UNINSTALL" = "1" ]; then
    do_uninstall
    exit 0
fi

if [ "$VERSION" = "latest" ]; then
    BASE_URL="https://github.com/${REPO}/releases/latest/download"
else
    BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

log "Downloading ${ASSET} (${VERSION})..."
download "${BASE_URL}/${ASSET}" "${TMP_DIR}/${ASSET}"

if download "${BASE_URL}/checksums.txt" "${TMP_DIR}/checksums.txt" 2>/dev/null; then
    verify_checksum "${TMP_DIR}/${ASSET}" "${TMP_DIR}/checksums.txt" "$ASSET"
fi

if [ "$BIN_ONLY" = "1" ]; then
    if [ "$(id -u)" -eq 0 ] || [ -w /usr/local/bin ]; then
        TARGET_BIN="/usr/local/bin/torrserver-rsx"
    else
        TARGET_BIN="${HOME}/.local/bin/torrserver-rsx"
    fi
    install_atomic "${TMP_DIR}/${ASSET}" "$TARGET_BIN"
    [ -n "$DATA_DIR" ] || DATA_DIR="${HOME}/.local/share/torrserver-rsx"
    log "Installed to ${TARGET_BIN}"
    log "Run: ${TARGET_BIN} --port ${PORT} --path \"${DATA_DIR}\""
    exit 0
fi

if is_openwrt; then
    [ "$(id -u)" -eq 0 ] || die "Run as root on OpenWrt."
    [ -n "$DATA_DIR" ] || DATA_DIR="/etc/torrserver"
    mkdir -p "$DATA_DIR"
    if [ -f /usr/bin/torrserver ] && [ ! -f /usr/bin/torrserver.bak ]; then
        cp /usr/bin/torrserver /usr/bin/torrserver.bak
        log "Backed up existing binary to /usr/bin/torrserver.bak"
    fi
    install_atomic "${TMP_DIR}/${ASSET}" /usr/bin/torrserver
    cat >/etc/init.d/torrserver <<EOF
#!/bin/sh /etc/rc.common

START=95
STOP=10
USE_PROCD=1

PROG=/usr/bin/torrserver
DATA_DIR="${DATA_DIR}"
PORT="${PORT}"

start_service() {
    mkdir -p "\$DATA_DIR"
    procd_open_instance
    procd_set_param command "\$PROG" --port "\$PORT" --path "\$DATA_DIR"
    procd_set_param respawn 3600 5 5
    procd_set_param stdout 1
    procd_set_param stderr 1
    procd_close_instance
}
EOF
    chmod 0755 /etc/init.d/torrserver
    /etc/init.d/torrserver enable
    /etc/init.d/torrserver restart
    log "Installed and started OpenWrt service (port ${PORT}, data dir ${DATA_DIR})."
    check_health
elif has_systemd; then
    [ "$(id -u)" -eq 0 ] || die "Run as root (or pass --bin-only)."
    [ -n "$DATA_DIR" ] || DATA_DIR="/var/lib/torrserver-rsx"
    mkdir -p "$DATA_DIR"
    install_atomic "${TMP_DIR}/${ASSET}" /usr/local/bin/torrserver-rsx
    cat >/etc/systemd/system/torrserver-rsx.service <<EOF
[Unit]
Description=torrserver-rsx (pure-Rust TorrServer alternative)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/torrserver-rsx --port ${PORT} --path ${DATA_DIR}
Restart=on-failure
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable --now torrserver-rsx
    log "Installed and started systemd service torrserver-rsx (port ${PORT}, data dir ${DATA_DIR})."
    check_health
else
    if [ "$(id -u)" -eq 0 ] || [ -w /usr/local/bin ]; then
        TARGET_BIN="/usr/local/bin/torrserver-rsx"
    else
        TARGET_BIN="${HOME}/.local/bin/torrserver-rsx"
    fi
    install_atomic "${TMP_DIR}/${ASSET}" "$TARGET_BIN"
    [ -n "$DATA_DIR" ] || DATA_DIR="${HOME}/.local/share/torrserver-rsx"
    log "Installed to ${TARGET_BIN}"
    log "Run: ${TARGET_BIN} --port ${PORT} --path \"${DATA_DIR}\""
fi
