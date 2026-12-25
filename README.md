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
- `DISPATCHARR_TRUSTED_PROXIES` (default `127.0.0.1/32,::1/128`): comma-separated IPs/CIDRs whose `X-Forwarded-For` is trusted. Behind Caddy/nginx on the Docker host, include the Docker bridge (e.g. `172.16.0.0/12`).
- `DISPATCHARR_MAX_HLS_SESSIONS` (default `2`): concurrent Safari/iOS HLS transcodes (each is a CPU-only `libx264` encode).
- `DISPATCHARR_XC_ALLOW_LOGIN_PASSWORD` (default `true`): let XC clients use a user's login password when no XC password is set. Set to `false` once every XC user has an XC password.
- `RUST_LOG` (default `dispatcharr_rs=info,tower_http=info`)

### Setting a Password

```bash
docker exec -it dispatcharr dispatcharr-rs set-password <username>               # prompts twice, no echo
docker exec -it dispatcharr dispatcharr-rs set-password <username> --create-admin
```

## Security Model

- **Roles:** `user_level` follows Dispatcharr (Streamer 0, Standard 1, Admin 10). Writes and secret-bearing reads (users, M3U accounts, EPG sources, logs, backups, webhooks, plugins) are admin-only; other reads need any signed-in user.
- **Tokens:** only access JWTs authenticate requests; refresh tokens are accepted only by `/api/accounts/token/refresh/`. WebSocket events need `?token=<access JWT>`.
- **Network access:** the UI's *Network Access* setting (`network_access`) is enforced per category: `M3U_EPG` (M3U/EPG/HDHR, private networks by default), `STREAMS`, `XC_API`, `UI` (open by default). Loopback is always allowed.
- **Stream URLs:** generated playlists and HDHR lineups use channel UUIDs. Sequential numeric IDs on `/proxy/ts/stream/` and `/proxy/hls/` follow the `M3U_EPG` allowlist instead, unless XC credentials are used (`/live/<user>/<pass>/<id>.ts`).
- **XC auth:** uses the per-user *XC password* from the user editor, falling back to the login password (see above). Successful checks are cached for 5 minutes; PBKDF2 runs off the async runtime with at most 2 hashes at once; 10 failures per minute lock a username for a minute.
- **Provider connections:** one upstream connection per channel is shared by all viewers and closed 5 s after the last one leaves. Each M3U account's `max_streams` is enforced, falling through to the channel's next stream when an account is full.
- **Backups:** created with `VACUUM INTO` (consistent while live). Downloads need a one-time 60 s token (what the UI uses) or an admin credential. Restores are staged and applied at the next start; the previous database is kept as `dispatcharr.db.pre-restore-<time>`.

## Migrating from Upstream Dispatcharr

While the original `dispatcharr` container is running:

```bash
python3 scripts/migrate_pg_to_sqlite.py /path/to/data/dispatcharr.db
```

## Verification

Core Python helper functions (`parse_m3u_hash_keys`, `convert_js_numbered_backreferences`, `parse_is_adult`, `normalize_stream_url`, `format_channel_number`, `generate_hash_key`) were checked with [`erkamyaman/rust-anything`](https://github.com/erkamyaman/rust-anything) against Python (**1,929/1,935** cases matched; remaining 6 are extreme fuzz floats/bignums).

## License

Licensed under **`AGPL-3.0-only`**, matching upstream [Dispatcharr/Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) (whose compiled frontend assets are embedded in `static/`).
