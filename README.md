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

Every action the original web UI can call has a route here.

- **Web UI**: Dispatcharr's compiled React app, embedded in the binary.
- **Accounts**: Django password hashes, JWT, API keys, user levels, channel profiles per user, stream limits, optional reverse-proxy login.
- **M3U and Xtream Codes**: URL, upload or `<data>/m3us` drop folder; filters, group settings, channel auto-sync, account profiles with their own patterns and limits, stale stream clean-up, refresh by interval or cron.
- **Channels**: bulk editing, regex renaming, overrides for auto-created channels, groups, channel profiles, logos.
- **Guide**: XMLTV (plain or gzip) by URL, upload or `<data>/epgs` drop folder; automatic matching, search, custom dummy guides, placeholders for channels without a guide.
- **Live proxy**: one provider connection per channel for all viewers, failover to the next stream, switching while playing, FFmpeg stream profiles, output profiles, fragmented MP4, HLS for Safari/iOS, stream analysis.
- **Films, series, catch-up**: imported from Xtream accounts; seeking, provider limits and live statistics.
- **Recordings**: single, recurring and series rules, file name templates, extend/stop, playback while recording.
- **Players**: `/output/m3u`, `/output/epg` (also per channel profile), Xtream Codes API (`/player_api.php`, `/get.php`, `/xmltv.php`, live, films, series, timeshift), HDHomeRun (`/hdhr`, `/hdhr/<profile>`).
- **System**: scheduled backups and restore, webhooks with delivery log, notifications, event history, log viewer.
- **Migration**: `scripts/migrate_pg_to_sqlite.py` exports an existing PostgreSQL database.

### Not Included

- Python plugins, Schedules Direct, and commercial detection (Comskip).
- Custom dummy guides support fixed titles, not date/time patterns read from channel names.
- Server groups can be edited, but do not share one connection limit between accounts.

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
- **Provider connections:** one upstream connection per channel is shared by all viewers and closed 5 s after the last one leaves. The limit of each account profile (`max_streams`) is enforced for live, films and catch-up; a full profile falls through to the next profile or stream.
- **Backups:** created with `VACUUM INTO` (consistent while live). Downloads need a one-time 60 s token (what the UI uses) or an admin credential. Restores are staged and applied at the next start; the previous database is kept as `dispatcharr.db.pre-restore-<time>`.

## Migrating from Upstream Dispatcharr

While the original `dispatcharr` container is running:

```bash
python3 scripts/migrate_pg_to_sqlite.py /path/to/data/dispatcharr.db
```

## Verification

Core Python helper functions (`parse_m3u_hash_keys`, `convert_js_numbered_backreferences`, `parse_is_adult`, `normalize_stream_url`, `format_channel_number`, `generate_hash_key`) were checked with [`erkamyaman/rust-anything`](https://github.com/erkamyaman/rust-anything) against Python (**1,929/1,935** cases matched; remaining 6 are extreme fuzz floats/bignums).

End-to-end checks run a real server against a made-up provider:

```bash
cargo build && python3 tests/e2e/run.py target/debug/dispatcharr-rs
```

## License

Licensed under **`AGPL-3.0-only`**, matching upstream [Dispatcharr/Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) (whose compiled frontend assets are embedded in `static/`).
