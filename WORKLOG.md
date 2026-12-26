# Worklog — dispatcharr-rs

## 2026-12-25 — Security hardening (`fix/security-hardening`)

- Backups: authenticated one-time download tokens (previously anyone could download backups), `VACUUM INTO` snapshots, restore staged until restart.
- Auth: admin checks on writes and secret reads, access-only JWTs, bounded off-runtime PBKDF2, failed-login lockout, XC password support with a 5-minute cache, race-free first-run setup.
- Network access: upstream-compatible `network_access` policy with trusted-proxy `X-Forwarded-For`; numeric stream IDs limited to private networks; WebSocket auth; permissive CORS removed.
- Proxy: one shared upstream per channel, `max_streams` enforced, viewer cleanup on disconnect, working stop, UUID stream URLs (fixes UI preview), HLS cap and de-duplication, HLS fed from the shared stream, safe FFmpeg argument substitution.
- Fixes: stream/VOD list filters, log viewer for `*.log` names, `/api/core/logs/<name>/download/`, XC `get.php` emits `/live/` URLs, `https` links behind a TLS proxy.
- `set-password` CLI. 22 unit tests plus an end-to-end run against a fake provider.

## 2026-12-25 — `v0.35.1` (Initial Rust Rewrite, Parity, Workers & Live Migration)

- **Analysis & Design:** Inspected `ct105` (`192.168.3.217`) disk/RAM usage (30 GB `/` at 90%, `dispatcharr` consuming **4.02 GB** image and **1.403 GiB** RAM).
- **`rust-anything` Verification:** Installed `erkamyaman/rust-anything` v6.4.0, extracted Dispatcharr core helpers into `py_reference/m3u_core.py`, recorded **1,935** test cases (98% line coverage), caught and fixed Python `ensure_ascii=True` JSON escaping in `generate_hash_key`, achieving **1,929 / 1,935** exact matches (remaining 6 are extreme fuzz floats / bignums).
- **Core Rust Service (`dispatcharr-rs`):**
  - Embedded exact Dispatcharr React frontend (`static/`) via `rust-embed`.
  - Implemented Auth (Django `pbkdf2_sha256$` verifier, JWT `access`/`refresh`, `X-API-Key`, XC auth).
  - Implemented SQLite WAL schema & default seeding (`db.rs`) + Postgres → SQLite migration script (`scripts/migrate_pg_to_sqlite.py`).
  - Implemented DRF-compatible pagination (`StreamPagination`, `ChannelPagination`, `LogoPagination`), full CRUD, `/api/epg/grid/` (`{"data": [...]}`), logo cache, HDHomeRun (`/hdhr/...`), M3U/XC output (`/output/m3u`, `/output/epg`, `/get.php`, `/xmltv.php`, `/player_api.php`).
- **FFmpeg & Safari/iOS HLS:** Added `ffmpeg 6.1.2` to Alpine runtime image, `StreamProfile` command piping, and `/proxy/hls/live/{channel_id}/index.m3u8` transcoding with automatic idle reaping.
- **Background Workers (`src/workers.rs`):**
  - DVR FFmpeg recording scheduler.
  - XC VOD sync worker (`POST /api/vod/sync/` + 6h interval).
  - Connect outbound webhook dispatcher (HMAC-SHA256 signatures + delivery logs).
  - CPU-only fuzzy EPG auto-matcher (`strsim::jaro_winkler`).
  - Upstream GitHub release watcher (24h poll + `GET /api/core/upstream-update/` + inbox notification & webhook).
- **Additional API Modules:** Added `vod_api.rs`, `dvr_api.rs`, and `platform_api.rs` (SQLite backups/restore/schedule, Connect, Plugins, Catch-up sessions).
- **Live Migration (`ct105`):**
  - Backed up `/opt/media-stack/docker-compose.yml` → `docker-compose.yml.pre-rust`.
  - Migrated all **11,341** channels & streams, **185** groups, users, and M3U accounts to `/opt/media-stack/dispatcharr/dispatcharr.db`.
  - Cut over `:9191` to `dispatcharr-rs:latest` and removed `ghcr.io/dispatcharr/dispatcharr:latest` (4.02 GB).
- **Final Measured Results (`ct105`):**
  - Image size: **4.02 GB → 231 MB** (`61.5 MB` compressed, with `ffmpeg 6.1.2`) — **94.3% smaller**.
  - Live RAM: **1.403 GiB → 3.32 MiB** idle (`12.6 MiB` under lineup load) — **>99% less RAM**.
  - Root disk (`/`): **90% (2.9 GB free) → 79% (6.1 GB free)**.

## 2026-12-25: Feature Parity With the Original

- Rewrote the API, playlist import, guide, proxy, recording, films and scheduler code; every action of the web UI now has a working route.
- The database is upgraded in place at the next start (existing channels, users and settings are kept).
- Added `tests/e2e/run.py`, which checks a real server against a made-up provider.
