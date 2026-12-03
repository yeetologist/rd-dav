# rd-dav

Lightweight Rust WebDAV & HTTP streaming server for **Real-Debrid** (with optional **AllDebrid** support), designed to be mounted via `rclone` or streamed directly by media players.

## Features

- **Store-mode Archive Streaming (RAR4, RAR5, ZIP)**: Parses archive headers over HTTP `Range` requests and exposes inner files directly in the virtual filesystem with byte-offset translation — including full RAR4 `LHD_UNICODE` (`0x0200`) bit-stream filename decoding and 64-bit `LHD_LARGE` (>4 GB) support.
- **Streaming Resilience**:
  - No whole-request body timeout (paused players stay open indefinitely).
  - Starved-read watchdog: aborts stalled upstream CDN reads (`< 1 MiB` across `30s` of upstream wait) and applies a 2-minute `503 Retry-After` cooldown.
  - RD CDN host latency ranking (6h disk cache) with automatic failover rotation and 13-char `/d/` link truncation.
  - Single-flight unrestrict coalescing, `429 Retry-After` rate-limit pacing, and 81s revoked-link cooldown handling.
  - Transient vs. damaged archive error separation (never caches `429`/`5xx`/timeout failures as raw archives).
- **Categorized Virtual Layout**: Exposes `torrents/`, `links/`, `anime/`, `shows/`, and `movies/` (customizable via `--config rd-dav.toml`).
- **Multiple Views & WebDAV Writes**:
  - `/dav/` — Standard WebDAV (`OPTIONS`, `PROPFIND`, `HEAD`, `GET`, virtual `MOVE`, `DELETE`)
  - `/infuse/` — WebDAV view with `displayname` for Infuse
  - `/http/` & `/http/version.txt` — Minimal HTML directory browser
  - `/strm/<hmac>/<path>` & `/strm-file/<path>.strm` — HMAC-SHA256 signed permanent stream URLs
  - `/status` & `/health` — JSON metrics and liveness check
- **Low Footprint**: ~4.8 MB static-TLS (`rustls`) release binary, ~10 MB RAM.

## Build

```sh
cargo build --release
```

## Usage

Provide your Real-Debrid API token via `REALDEBRID_API_KEY`, `--key-file`, or a `realdebrid_key.txt` file next to the binary:

```sh
rd-dav --host 127.0.0.1 --port 9999 --refresh-sec 30
```

Mount with `rclone`:

```ini
[realdebrid]
type = webdav
url = http://127.0.0.1:9999/dav/
vendor = other
pacer_min_sleep = 0
```

```sh
rclone mount realdebrid: X: --vfs-cache-mode full --dir-cache-time 30s --read-only
```

### CLI Options

| Flag | Env Var | Default |
| --- | --- | --- |
| `--host` | `RD_DAV_HOST` | `127.0.0.1` |
| `--port` | `RD_DAV_PORT` | `9999` |
| `--refresh-sec` | `RD_DAV_REFRESH_SEC` | `30` |
| `--key-file` | `REALDEBRID_KEY_FILE` | `realdebrid_key.txt` next to binary |
| `--alldebrid-key-file` | `ALLDEBRID_KEY_FILE` | *(optional)* |
| `--config` | `RD_DAV_CONFIG` | *(optional TOML category config)* |
| `--cache-dir` | `RD_DAV_CACHE_DIR` | OS cache dir (`%LOCALAPPDATA%\rd-dav` / `~/.cache/rd-dav`) |
| `--log-file` | `RD_DAV_LOG_FILE` | stderr |

## Testing

```sh
# Unit + offline E2E integration tests (mock CDN, RAR4 Unicode, ZIP, STRM, failover, MOVE/DELETE)
cargo test

# Live E2E smoke test against a running rd-dav + rclone mount
bash scripts/e2e-live.sh --mount X:
```
