# dispatcharr-rs

Lightweight Rust rewrite of **Dispatcharr** (`v0.35.1` target) built to drastically reduce disk and RAM footprint while keeping the same web UI, ports, and API surface.

> **Status:** Experimental community port (`AGPL-3.0-only`). Built and verified against Dispatcharr `v0.35.1`. Not affiliated with or maintained by the upstream Dispatcharr project.

## Why?

Running the full Python/Django/Celery/Redis/Postgres/Nginx/PyTorch Dispatcharr container takes **~4.02 GB** on disk and **~1.4 GiB** of idle RAM.

`dispatcharr-rs` replaces that multi-process stack with a single static Rust binary (`axum` + `tokio` + `sqlx` SQLite WAL + `reqwest` + `quick-xml` + `rust-embed`) and optional Alpine `ffmpeg 6.1.2` for transcoding and Safari/iOS HLS:

| Metric | Upstream Dispatcharr | `dispatcharr-rs` (with FFmpeg) | `dispatcharr-rs` (no FFmpeg) |
| :--- | :--- | :--- | :--- |
| **Docker Image** | 4.02 GB | **230 MB** (61.2 MB compressed) | **52.7 MB** (13.3 MB compressed) |
| **Idle / 11k-ch RAM** | ~1.40 GiB | **~5.7 MiB** | **~2.7 MiB** |

## What's Included

- **Embedded Web UI** — Dispatcharr's compiled React SPA served via `rust-embed`.
- **Auth & Accounts** — Django `pbkdf2_sha256$` password verification, JWT `access`/`refresh` tokens, `X-API-Key` / `Authorization: ApiKey`, Xtream Codes auth, and per-user app data.
- **M3U / Xtream Codes** — Account CRUD, M3U playlist parsing, SHA-256 stream hash generation (verified against Python with `rust-anything`), and background auto-refresh scheduler.
- **Channels, Streams, Groups, Profiles & Logos** — Full CRUD, exact DRF pagination shapes (`StreamPagination`, `ChannelPagination`, `LogoPagination`), and `/api/channels/logos/{id}/cache`.
- **EPG** — XMLTV / `.xml.gz` import, `/api/epg/grid/` (`{"data": [...]}`), `/api/epg/current-programs/`, `/output/epg`, and `/xmltv.php`.
- **HDHomeRun** — `/hdhr/discover.json`, `/hdhr/lineup.json`, `/hdhr/lineup_status.json`, `/hdhr/device.xml`, and profile routes.
- **Live Proxy, FFmpeg & Safari/iOS HLS** — Pure-Rust HTTP MPEG-TS pass-through, `Redirect` profiles, `StreamProfile` FFmpeg piping, and `/proxy/hls/live/{channel_id}/index.m3u8` (H.264/AAC `.m3u8` + `.ts` segments with automatic idle reaping).
- **VOD** — Categories, movies, series, episodes, unified content endpoints, and `/movie/...` + `/series/...` streaming routes.
- **DVR, Backups, Connect & Plugins** — Recording/rule CRUD, SQLite backups/restore/schedule, webhook integrations/subscriptions/delivery logs, plugin/repo management, and catch-up session tracking.
- **Migration Helper** — `scripts/migrate_pg_to_sqlite.py` exports an existing Dispatcharr PostgreSQL database into `/data/dispatcharr.db`.

## Quick Start (Docker)

```bash
docker build -t dispatcharr-rs:latest .
docker run -d \
  --name dispatcharr-rs \
  -p 9191:9191 \
  -v /path/to/data:/data \
  dispatcharr-rs:latest
```

### Environment Variables

- `DISPATCHARR_PORT` (default `9191`)
- `DISPATCHARR_DATA_DIR` (default `/data`)
- `RUST_LOG` (default `dispatcharr_rs=info,tower_http=info`)

## Migrating from Upstream Dispatcharr

While the original `dispatcharr` container is running:

```bash
python3 scripts/migrate_pg_to_sqlite.py /path/to/data/dispatcharr.db
```

## Verification

Core Python helper functions (`parse_m3u_hash_keys`, `convert_js_numbered_backreferences`, `parse_is_adult`, `normalize_stream_url`, `format_channel_number`, `generate_hash_key`) were checked with [`erkamyaman/rust-anything`](https://github.com/erkamyaman/rust-anything) against Python (**1,929/1,935** cases matched; remaining 6 are extreme fuzz floats/bignums).

## License

Licensed under **`AGPL-3.0-only`**, matching upstream [Dispatcharr/Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) (whose compiled frontend assets are embedded in `static/`).
