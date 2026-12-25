use axum::{
    body::Body,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Extension, Path, Query, State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Redirect, Response},
    Json,
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::{broadcast, watch, Mutex};

use crate::auth::{authorize_xc, decode_access_token, user_by_id, AuthUser};
use crate::core_logic::normalize_stream_url;
use crate::gate::ClientIp;
use crate::net::{ip_in, policy_for, AccessCategory};
use crate::state::{ActiveViewer, AppState, ChannelBroadcast, HlsSession};

/// How long an upstream connection stays open after its last viewer leaves.
const IDLE_GRACE: Duration = Duration::from_secs(5);
/// Buffered chunks per channel before a slow viewer starts skipping data.
const BROADCAST_CAPACITY: usize = 256;
const HLS_IDLE_SECS: i64 = 35;

/// Who is watching, for the stats view and per-user stream limits.
struct ViewerCtx {
    ip: String,
    user_agent: String,
    user_id: Option<i64>,
}

fn viewer_ctx(ip: ClientIp, headers: &HeaderMap, user_id: Option<i64>) -> ViewerCtx {
    ViewerCtx {
        ip: ip.0.to_string(),
        user_agent: headers
            .get(header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("unknown")
            .chars()
            .take(200)
            .collect(),
        user_id,
    }
}

/// A channel reference from a URL: `<uuid>` or `<numeric id>`, optionally with an extension.
struct ChannelRef {
    id: i64,
    uuid: String,
    by_uuid: bool,
}

async fn resolve_channel(state: &AppState, raw: &str) -> Option<ChannelRef> {
    let key = raw.split('.').next().unwrap_or(raw);
    if let Ok(id) = key.parse::<i64>() {
        let (uuid,): (String,) = sqlx::query_as("SELECT uuid FROM channels_channel WHERE id = ?")
            .bind(id)
            .fetch_optional(&state.db)
            .await
            .ok()
            .flatten()?;
        return Some(ChannelRef { id, uuid, by_uuid: false });
    }
    if uuid::Uuid::parse_str(key).is_err() {
        return None;
    }
    let (id,): (i64,) = sqlx::query_as("SELECT id FROM channels_channel WHERE uuid = ?")
        .bind(key)
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten()?;
    Some(ChannelRef { id, uuid: key.to_string(), by_uuid: true })
}

/// Channel UUIDs are unguessable, so they follow the STREAMS policy (open by
/// default, like upstream). Sequential numeric IDs are not, so without XC
/// credentials they are limited to the M3U/EPG allowlist (private networks by default).
async fn numeric_id_allowed(state: &AppState, ch: &ChannelRef, ip: ClientIp) -> bool {
    if ch.by_uuid || ip.0.is_loopback() {
        return true;
    }
    let setting = state.network_access_setting().await;
    ip_in(ip.0, &policy_for(setting.as_ref(), AccessCategory::M3uEpg))
}

fn deny_numeric() -> Response {
    (
        StatusCode::FORBIDDEN,
        "Numeric channel IDs are only available on allowed networks; use the channel UUID or XC credentials",
    )
        .into_response()
}

pub async fn stream_ts(
    State(state): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
    Path(channel): Path<String>,
) -> Response {
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, "Channel not found").into_response();
    };
    if !numeric_id_allowed(&state, &ch, ip).await {
        return deny_numeric();
    }
    if channel.ends_with(".m3u8") {
        return serve_hls_playlist(&state, &ch).await;
    }
    serve_shared(&state, ch.id, viewer_ctx(ip, &headers, None)).await
}

pub async fn stream_xc(
    State(state): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
    Path((username, password, channel)): Path<(String, String, String)>,
) -> Response {
    let Some(user) = authorize_xc(&state, &username, &password).await else {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    };
    if user.stream_limit > 0 {
        let active = state
            .active_viewers
            .iter()
            .filter(|v| v.user_id == Some(user.id))
            .count() as i64;
        if active >= user.stream_limit {
            return (StatusCode::TOO_MANY_REQUESTS, "Stream limit reached for this user").into_response();
        }
    }
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, "Channel not found").into_response();
    };
    if channel.ends_with(".m3u8") {
        return serve_hls_playlist(&state, &ch).await;
    }
    serve_shared(&state, ch.id, viewer_ctx(ip, &headers, Some(user.id))).await
}

struct ChannelStreamTarget {
    stream_id: i64,
    url: String,
    account_id: i64,
    max_streams: i64,
    channel_name: String,
    tvg_id: String,
    profile_name: Option<String>,
    profile_cmd: String,
    profile_params: String,
}

async fn resolve_channel_streams(state: &AppState, channel_id: i64) -> Vec<ChannelStreamTarget> {
    let rows = sqlx::query(
        "SELECT s.id AS stream_id, s.url, COALESCE(s.m3u_account_id, 0) AS account_id,
                COALESCE(a.max_streams, 0) AS max_streams,
                c.name AS channel_name, c.tvg_id,
                sp.name AS profile_name, sp.command AS profile_cmd, sp.parameters AS profile_params
         FROM channels_stream s
         INNER JOIN channels_channelstream cs ON cs.stream_id = s.id
         INNER JOIN channels_channel c ON c.id = cs.channel_id
         LEFT JOIN m3u_m3uaccount a ON a.id = s.m3u_account_id
         LEFT JOIN core_streamprofile sp ON sp.id = COALESCE(s.stream_profile_id, c.stream_profile_id)
         WHERE cs.channel_id = ? AND (a.id IS NULL OR a.is_active = 1)
         ORDER BY cs.\"order\", cs.id",
    )
    .bind(channel_id)
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    rows.into_iter()
        .filter_map(|r| {
            let raw_url: Option<String> = r.get("url");
            let url = normalize_stream_url(&raw_url.filter(|u| !u.is_empty())?);
            Some(ChannelStreamTarget {
                stream_id: r.get("stream_id"),
                url,
                account_id: r.get("account_id"),
                max_streams: r.get("max_streams"),
                channel_name: r.get("channel_name"),
                tvg_id: r.get::<Option<String>, _>("tvg_id").unwrap_or_default(),
                profile_name: r.get("profile_name"),
                profile_cmd: r.get::<Option<String>, _>("profile_cmd").unwrap_or_default(),
                profile_params: r.get::<Option<String>, _>("profile_params").unwrap_or_default(),
            })
        })
        .collect()
}

/// Values substituted into a profile command come from the provider's playlist,
/// so they must not be able to introduce options of their own.
fn sanitize_arg_value(v: &str) -> String {
    v.chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim_start_matches('-')
        .to_string()
}

/// Split the profile template into arguments first, then substitute
/// placeholders inside each argument. A value containing spaces stays one
/// argument and cannot become an extra flag.
pub fn build_profile_args(
    template: &str,
    url: &str,
    channel_id: i64,
    channel_name: &str,
    tvg_id: &str,
) -> Vec<String> {
    let name = sanitize_arg_value(channel_name);
    let tvg = sanitize_arg_value(tvg_id);
    template
        .split_whitespace()
        .map(|tok| {
            tok.replace("{userAgent}", "Dispatcharr/0.35.1")
                .replace("{streamUrl}", url)
                .replace("{channelId}", &channel_id.to_string())
                .replace("{channelName}", &name)
                .replace("{tvgId}", &tvg)
        })
        .collect()
}

/// An open upstream: an HTTP response body or an FFmpeg process's stdout.
enum Source {
    Http(futures::stream::BoxStream<'static, reqwest::Result<bytes::Bytes>>),
    Process { _child: Box<Child>, stdout: ChildStdout, buf: Vec<u8> },
}

impl Source {
    async fn next_chunk(&mut self) -> Option<bytes::Bytes> {
        match self {
            Source::Http(s) => match s.next().await {
                Some(Ok(b)) => Some(b),
                _ => None,
            },
            Source::Process { stdout, buf, .. } => match stdout.read(buf).await {
                Ok(0) | Err(_) => None,
                Ok(n) => Some(bytes::Bytes::copy_from_slice(&buf[..n])),
            },
        }
    }
}

enum Started {
    /// The receiver is subscribed before the pump starts, so the first viewer
    /// sees the stream from its first byte.
    Shared(Arc<ChannelBroadcast>, broadcast::Receiver<bytes::Bytes>),
    Redirect(String),
}

async fn open_source(state: &AppState, t: &ChannelStreamTarget, channel_id: i64) -> Option<(Source, String)> {
    if !t.profile_cmd.trim().is_empty() {
        let args = build_profile_args(&t.profile_params, &t.url, channel_id, &t.channel_name, &t.tvg_id);
        let mut child = Command::new(t.profile_cmd.trim())
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .ok()?;
        let stdout = child.stdout.take()?;
        return Some((
            Source::Process { _child: Box::new(child), stdout, buf: vec![0u8; 32 * 1024] },
            "video/mp2t".to_string(),
        ));
    }
    let resp = state.http.get(&t.url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("video/mp2t")
        .to_string();
    Some((Source::Http(resp.bytes_stream().boxed()), ct))
}

/// Open the first usable stream for a channel, respecting each M3U account's
/// `max_streams`, and start a pump that fans it out to viewers.
async fn start_upstream(state: &AppState, channel_id: i64) -> Result<Started, Response> {
    let targets = resolve_channel_streams(state, channel_id).await;
    if targets.is_empty() {
        return Err((StatusCode::NOT_FOUND, "No streams configured for channel").into_response());
    }
    let mut all_full = true;
    for t in targets {
        if t.profile_name.as_deref() == Some("Redirect") {
            return Ok(Started::Redirect(t.url));
        }
        if !state.reserve_profile_slot(t.account_id, t.max_streams) {
            continue;
        }
        all_full = false;
        let Some((source, content_type)) = open_source(state, &t, channel_id).await else {
            state.release_profile_slot(t.account_id);
            continue;
        };
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let (stop, _) = watch::channel(false);
        let bc = Arc::new(ChannelBroadcast { tx, stream_id: t.stream_id, content_type, stop });
        let first_rx = bc.tx.subscribe();
        state.channel_streams.insert(channel_id, bc.clone());
        tokio::spawn(pump(state.clone(), channel_id, t.account_id, bc.clone(), source));
        state.emit_ws_event("channel_started", json!({"channel_id": channel_id, "stream_id": t.stream_id}));
        return Ok(Started::Shared(bc, first_rx));
    }
    Err(if all_full {
        (StatusCode::SERVICE_UNAVAILABLE, "All provider connections for this channel are in use").into_response()
    } else {
        (StatusCode::BAD_GATEWAY, "All upstream streams failed").into_response()
    })
}

async fn pump(state: AppState, channel_id: i64, account_id: i64, bc: Arc<ChannelBroadcast>, mut source: Source) {
    let mut stop_rx = bc.stop.subscribe();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut idle_since: Option<Instant> = None;
    loop {
        tokio::select! {
            chunk = source.next_chunk() => match chunk {
                Some(b) => { let _ = bc.tx.send(b); }
                None => break,
            },
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() { break; }
            }
            _ = tick.tick() => {
                if bc.tx.receiver_count() == 0 {
                    if idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE_GRACE { break; }
                } else {
                    idle_since = None;
                }
            }
        }
    }
    bc.stop.send_replace(true);
    state.channel_streams.remove_if(&channel_id, |_, v| Arc::ptr_eq(v, &bc));
    state.release_profile_slot(account_id);
    state.emit_ws_event("channel_stopped", json!({"channel_id": channel_id}));
    // Dropping `source` closes the HTTP body or kills the FFmpeg child.
}

async fn serve_shared(state: &AppState, channel_id: i64, ctx: ViewerCtx) -> Response {
    let lock = state
        .channel_start_locks
        .entry(channel_id)
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone();
    let guard = lock.lock().await;
    let existing = state
        .channel_streams
        .get(&channel_id)
        .map(|b| b.clone())
        .filter(|b| !*b.stop.borrow());
    let (bc, rx) = match existing {
        Some(b) => {
            let rx = b.tx.subscribe();
            (b, rx)
        }
        None => match start_upstream(state, channel_id).await {
            Ok(Started::Shared(b, rx)) => (b, rx),
            Ok(Started::Redirect(url)) => return Redirect::temporary(&url).into_response(),
            Err(resp) => return resp,
        },
    };
    drop(guard);
    viewer_response(state, channel_id, bc, rx, ctx)
}

/// Removes the viewer from the stats when its response stream is dropped,
/// whether the stream ended or the client disconnected.
struct ViewerGuard {
    state: AppState,
    client_id: String,
}

impl Drop for ViewerGuard {
    fn drop(&mut self) {
        self.state.active_viewers.remove(&self.client_id);
    }
}

fn viewer_response(
    state: &AppState,
    channel_id: i64,
    bc: Arc<ChannelBroadcast>,
    mut rx: broadcast::Receiver<bytes::Bytes>,
    ctx: ViewerCtx,
) -> Response {
    let client_id = uuid::Uuid::new_v4().to_string();
    let bytes_sent = Arc::new(AtomicU64::new(0));
    state.active_viewers.insert(
        client_id.clone(),
        ActiveViewer {
            client_id: client_id.clone(),
            channel_id,
            stream_id: Some(bc.stream_id),
            m3u_profile_id: None,
            user_id: ctx.user_id,
            client_ip: ctx.ip,
            user_agent: ctx.user_agent,
            started_at: chrono::Utc::now().timestamp(),
            bytes_sent: bytes_sent.clone(),
        },
    );
    let guard = ViewerGuard { state: state.clone(), client_id };
    let mut stop_rx = bc.stop.subscribe();
    let content_type = bc.content_type.clone();

    let stream = async_stream::stream! {
        let _guard = guard;
        loop {
            tokio::select! {
                r = rx.recv() => match r {
                    Ok(b) => {
                        bytes_sent.fetch_add(b.len() as u64, Ordering::Relaxed);
                        yield Ok::<_, std::io::Error>(b);
                    }
                    // A slow client skips ahead; MPEG-TS players resynchronise.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() { break; }
                }
            }
        }
        // The upstream ended or was stopped: send what is already buffered
        // (a short response can finish before the viewer reads any of it).
        loop {
            match rx.try_recv() {
                Ok(b) => {
                    bytes_sent.fetch_add(b.len() as u64, Ordering::Relaxed);
                    yield Ok::<_, std::io::Error>(b);
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-cache, no-store")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Safari / iOS HLS transcode endpoint: spawns FFmpeg to produce H.264/AAC `.m3u8` + `.ts` segments.
pub async fn hls_live_playlist(
    State(state): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    Path(channel): Path<String>,
) -> Response {
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, "Channel not found").into_response();
    };
    if !numeric_id_allowed(&state, &ch, ip).await {
        return deny_numeric();
    }
    serve_hls_playlist(&state, &ch).await
}

pub async fn hls_live_segment(
    State(state): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    Path((channel, seg)): Path<(String, String)>,
) -> Response {
    if seg.contains('/') || seg.contains('\\') || seg.contains("..") || !seg.ends_with(".ts") {
        return (StatusCode::BAD_REQUEST, "Invalid segment").into_response();
    }
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, "Channel not found").into_response();
    };
    if !numeric_id_allowed(&state, &ch, ip).await {
        return deny_numeric();
    }
    let dir = state.hls_sessions.get(&ch.id).map(|sess| {
        sess.last_access.store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        sess.dir.clone()
    });
    if let Some(dir) = dir {
        if let Ok(bytes) = tokio::fs::read(dir.join(&seg)).await {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "video/mp2t"), (header::CACHE_CONTROL, "no-cache")],
                bytes,
            )
                .into_response();
        }
    }
    (StatusCode::NOT_FOUND, "Segment not found").into_response()
}

fn playlist_response(txt: String) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
            (header::CACHE_CONTROL, "no-cache, no-store"),
        ],
        txt,
    )
        .into_response()
}

/// Wait up to 8 s for FFmpeg to publish a playlist with at least one segment.
async fn wait_for_playlist(path: &std::path::Path) -> Response {
    for _ in 0..40 {
        if let Ok(txt) = tokio::fs::read_to_string(path).await {
            if txt.contains(".ts") {
                return playlist_response(txt);
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    (StatusCode::GATEWAY_TIMEOUT, "Timed out waiting for HLS playlist").into_response()
}

async fn serve_hls_playlist(state: &AppState, ch: &ChannelRef) -> Response {
    let now = chrono::Utc::now().timestamp();
    let existing = state.hls_sessions.get(&ch.id).map(|s| {
        s.last_access.store(now, Ordering::Relaxed);
        s.dir.join("index.m3u8")
    });
    if let Some(path) = existing {
        return wait_for_playlist(&path).await;
    }

    // One creator at a time: a second request for the same channel waits here
    // and then finds the session instead of starting a duplicate FFmpeg.
    let guard = state.hls_start_lock.lock().await;
    if let Some(path) = state.hls_sessions.get(&ch.id).map(|s| s.dir.join("index.m3u8")) {
        drop(guard);
        return wait_for_playlist(&path).await;
    }
    if state.hls_sessions.len() >= state.max_hls_sessions {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many HLS transcodes running; try again shortly",
        )
            .into_response();
    }

    let hls_dir = PathBuf::from(format!("/tmp/dispatcharr-hls/{}", ch.id));
    let _ = tokio::fs::remove_dir_all(&hls_dir).await;
    if tokio::fs::create_dir_all(&hls_dir).await.is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Failed to create HLS dir").into_response();
    }
    let m3u8_out = hls_dir.join("index.m3u8");
    let seg_pattern = hls_dir.join("seg_%05d.ts");
    let last_access = Arc::new(AtomicI64::new(now));

    // Read from our own shared stream, so the transcode uses the same provider
    // connection (and connection-limit slot) as every other viewer of the channel.
    let input = format!("http://127.0.0.1:{}/proxy/ts/stream/{}", state.port, ch.uuid);
    let spawned = Command::new("ffmpeg")
        .args([
            "-hide_banner", "-loglevel", "warning",
            "-i", &input,
            "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
            "-c:a", "aac", "-ac", "2", "-b:a", "128k",
            "-f", "hls", "-hls_time", "3", "-hls_list_size", "6",
            "-hls_flags", "delete_segments+append_list",
            "-hls_segment_filename", &seg_pattern.to_string_lossy(),
            &m3u8_out.to_string_lossy(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn();
    let mut child = match spawned {
        Ok(c) => c,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to start ffmpeg: {e}")).into_response()
        }
    };
    state.hls_sessions.insert(
        ch.id,
        HlsSession { dir: hls_dir.clone(), last_access: last_access.clone() },
    );
    drop(guard);

    let st_reap = state.clone();
    let channel_id = ch.id;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if let Ok(Some(_)) = child.try_wait() {
                break;
            }
            if chrono::Utc::now().timestamp() - last_access.load(Ordering::Relaxed) > HLS_IDLE_SECS {
                let _ = child.kill().await;
                break;
            }
        }
        st_reap.hls_sessions.remove(&channel_id);
        let _ = tokio::fs::remove_dir_all(&hls_dir).await;
    });

    wait_for_playlist(&m3u8_out).await
}

pub async fn channel_status(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let items: Vec<_> = state
        .active_viewers
        .iter()
        .map(|v| {
            json!({
                "client_id": v.client_id,
                "channel_id": v.channel_id,
                "stream_id": v.stream_id,
                "client_ip": v.client_ip,
                "user_agent": v.user_agent,
                "started_at": v.started_at,
                "bytes_sent": v.bytes_sent.load(Ordering::Relaxed),
            })
        })
        .collect();
    Json(items)
}

pub async fn combined_stats(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    Json(json!({
        "active_streams": state.active_viewers.len(),
        "active_channels": state.channel_streams.len(),
        "active_hls_sessions": state.hls_sessions.len(),
        "provider_connections": state.profile_slots.iter().map(|e| json!({"m3u_account": *e.key(), "active": *e.value()})).collect::<Vec<_>>(),
        "clients": state.active_viewers.iter().map(|v| json!({
            "client_id": v.client_id,
            "channel_id": v.channel_id,
            "client_ip": v.client_ip,
            "bytes_sent": v.bytes_sent.load(Ordering::Relaxed),
        })).collect::<Vec<_>>()
    }))
}

/// Stop a channel for every viewer: closes the upstream connection and any HLS transcode.
pub async fn stop_channel(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(channel): Path<String>,
) -> Response {
    if !auth.is_admin() {
        return (StatusCode::FORBIDDEN, Json(json!({"detail": "Admin only"}))).into_response();
    }
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, Json(json!({"detail": "Channel not found"}))).into_response();
    };
    let had_stream = match state.channel_streams.get(&ch.id) {
        Some(bc) => {
            bc.stop.send_replace(true);
            true
        }
        None => false,
    };
    if let Some(sess) = state.hls_sessions.get(&ch.id) {
        // The reaper kills FFmpeg once the session looks idle.
        sess.last_access.store(0, Ordering::Relaxed);
    }
    Json(json!({"status": if had_stream { "stopped" } else { "not_running" }, "channel_id": ch.id})).into_response()
}

#[derive(Deserialize)]
pub struct WsQuery {
    pub token: Option<String>,
}

/// WebSocket events require a valid access token (`/ws/?token=<jwt>`, as the web UI sends).
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(q): Query<WsQuery>,
) -> Response {
    let user = match q.token.as_deref().and_then(|t| decode_access_token(t, &state.jwt_secret)) {
        Some(uid) => user_by_id(&state, uid).await,
        None => None,
    };
    if user.is_none() {
        return (StatusCode::UNAUTHORIZED, "Authentication required").into_response();
    }
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    let mut rx = state.ws_tx.subscribe();
    loop {
        match rx.recv().await {
            Ok(msg) => {
                if let Ok(txt) = serde_json::to_string(&msg) {
                    if socket.send(Message::Text(txt.into())).await.is_err() {
                        break;
                    }
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_args_keep_values_as_single_arguments() {
        let args = build_profile_args(
            "-user_agent {userAgent} -i {streamUrl} -metadata service_name={channelName} -c copy -f mpegts pipe:1",
            "http://p/1.ts",
            5,
            "Sky Sports  Main Event",
            "sky.uk",
        );
        assert!(args.contains(&"http://p/1.ts".to_string()));
        assert!(args.contains(&"service_name=Sky Sports  Main Event".to_string()));
        assert_eq!(args.len(), 11);
    }

    #[test]
    fn provider_values_cannot_inject_flags() {
        let args = build_profile_args("{channelName}", "u", 1, "-y /data/evil", "");
        assert_eq!(args, vec!["y /data/evil".to_string()]);
        assert_eq!(sanitize_arg_value("--f\nx"), "fx");
    }

    #[tokio::test]
    async fn profile_slots_respect_limits() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().connect_lazy("sqlite::memory:").unwrap();
        let st = AppState::new(pool, std::path::PathBuf::from("/tmp"), "s".into(), 9191);
        assert!(st.reserve_profile_slot(3, 1));
        assert!(!st.reserve_profile_slot(3, 1));
        st.release_profile_slot(3);
        assert!(st.reserve_profile_slot(3, 1));
        assert!(st.reserve_profile_slot(4, 0));
        assert!(st.reserve_profile_slot(4, 0));
    }
}
