# torrserver-rsx

[English](README.md) | Русский

Аналог [YouROK/TorrServer](https://github.com/YouROK/TorrServer) на чистом Rust (`MatriX.153-rs`), совместимый с LAMPA, WebUI, DLNA и WebDAV.

## Возможности

- **Совместимость с API и базой TorrServer**: замена без настройки клиентов; автоматический read-only импорт `config.db` (bbolt) в `torsserver.redb`.
- **Виртуальное воспроизведение дисков без распаковки**: **BDMV**, **DVD `VIDEO_TS`**, **BD-ISO** (UDF 2.50/2.60) и **DVD-ISO** (ISO9660/UDF 1.02), ребейзинг 192B→188B MPEG-TS, seamless branching, защита от Play-All и эвристика ScreenPass.
- **Человекочитаемые названия дисков**: чтение `BDMV/META/DL/bdmt_*.xml`, `STN_table` (разрешение, кодек, языки аудио) и DVD IFO; разметка расширенной/театральной/альтернативной версий, серий сериалов и бонусов; выбор языка RU/EN; скрытие номеров плейлистов при сохранении стабильных виртуальных ID (`viewed`).
- **Быстрый движок пиров и перемотки**: BitTorrent на чистом Rust (DHT/PEX/uTP/MSE), адаптивный BDP pipeline, `Cancel`, перемотка внутри куска, 200ms hedging и корректный показ сидов/скорости в LAMPA.
- **Автопредзагрузка следующей серии**: в последних 15% текущей серии (игнорируя короткие запросы метаданных в начале) в фоне с низким приоритетом и защитой от вытеснения подгружает начало и хвост следующего файла плейлиста для мгновенного переключения.
- **Защита от битых пиров и плавная предзагрузка**: строгая проверка SHA-1 до отдачи байтов, paranoid-режим с автобаном битых IP, ограничение окна предзагрузки и спокойное обновление статистики раз в секунду.
- **Один статический бинарник**: pure-Rust TLS, низкое потребление памяти, без CGO и внешних зависимостей.

## Быстрая установка

**Linux / OpenWrt / macOS:**

```sh
curl -fsSL https://raw.githubusercontent.com/beermix/torrserver-rsx/main/install.sh | sh
```

Параметры: `--port 8090`, `--dir /path/to/data`, `--version v1.1.0`, `--bin-only`, `--uninstall`.

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/beermix/torrserver-rsx/main/install.ps1 | iex
```

## Готовые бинарники

Доступны на странице [Releases](https://github.com/beermix/torrserver-rsx/releases/latest):

| Платформа | Файл |
|---|---|
| Linux x86_64 (static musl) | `torrserver-rsx-linux-amd64` |
| Linux ARM64 (static musl) | `torrserver-rsx-linux-arm64` |
| Linux ARMv7 (static musl) | `torrserver-rsx-linux-armv7` |
| Windows x86_64 | `torrserver-rsx-windows-amd64.exe` |
| macOS ARM64 / x86_64 (через Actions) | `torrserver-rsx-darwin-arm64` / `torrserver-rsx-darwin-amd64` |

Контрольные суммы — в `checksums.txt`.

## Запуск и основные флаги

```sh
torrserver-rsx --port 8090 --path /etc/torrserver
```

- `-p, --port <PORT>` — HTTP-порт (по умолчанию `8090`)
- `-d, --path <DIR>` — каталог настроек и базы
- `-a, --httpauth` — включить HTTP Basic Auth (`accs.db`)
- `--ssl`, `--sslport <PORT>` — включить HTTPS
- `--webdav` — включить WebDAV
- `--proxyurl <URL>` / `--proxymode <tracker|peers|full>` — прокси для BitTorrent

## Сборка из исходников

```sh
cargo test --workspace
cargo build --release
# Кросс-сборка под ARM64 (OpenWrt/NanoPi):
cargo build --release --target aarch64-unknown-linux-musl
```

## Лицензия

[GPL-3.0](LICENSE). Вдохновлено и совместимо по API с [YouROK/TorrServer](https://github.com/YouROK/TorrServer).
