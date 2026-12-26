use axum::{
    body::Body,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Extension, Path, State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Redirect, Response},
};
use futures::StreamExt;
use serde_json::{json, Value};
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
use super::input::{Input, Qs};
use crate::provider::{self, Target};
use crate::sqlj::*;
use crate::state::{ActiveViewer, AppState, ChannelBroadcast, Current, HlsSession};
use crate::{events, relay, settings};

/// Buffered chunks per channel before a slow viewer starts skipping data.
const BROADCAST_CAPACITY: usize = 256;
const HLS_IDLE_SECS: i64 = 35;

/// Who is watching, for the stats view and per-user stream limits.
struct ViewerCtx {
    ip: String,
    user_agent: String,
    user_id: Option<i64>,
}

/// The player's name from its request, cut to a sensible length.
pub fn agent(h: &HeaderMap) -> String {
    h.get(header::USER_AGENT).and_then(|v| v.to_str().ok()).unwrap_or("Unknown").chars().take(200).collect()
}

fn viewer_ctx(ip: ClientIp, headers: &HeaderMap, user_id: Option<i64>) -> ViewerCtx {
    ViewerCtx { ip: ip.0.to_string(), user_agent: agent(headers), user_id }
}

/// Whether a user's level and channel profiles include a channel.
async fn may_watch(state: &AppState, u: &AuthUser, id: i64) -> bool {
    int(&state.db, &format!("SELECT COUNT(*) FROM v_channel v WHERE v.id=? AND {}", super::channels_api::user_scope(u)), &[json!(id)]).await.unwrap_or(0) > 0
}

/// Enforce a user's stream limit. By default the oldest stream makes room.
async fn within_limit(state: &AppState, u: &AuthUser, channel: i64) -> bool {
    if u.stream_limit <= 0 {
        return true;
    }
    let s = settings::group(state, "user_limit_settings").await;
    let same = truthy(&s["ignore_same_channel_connections"]);
    let mut l: Vec<_> = state.active_viewers.iter().filter(|v| v.user_id == Some(u.id) && !(same && v.channel_id == channel)).map(|v| (v.started_at, v.kick.clone())).collect();
    let over = l.len() as i64 + 1 - u.stream_limit;
    if over <= 0 {
        return true;
    }
    if !truthy(&s["terminate_on_limit_exceeded"]) {
        return false;
    }
    l.sort_by_key(|x| x.0);
    if !truthy(&s["terminate_oldest"]) {
        l.reverse();
    }
    for (_, k) in l.iter().take(over as usize) {
        k.send_replace(true);
    }
    true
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
    q: Qs,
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
    // The web player and API clients say who they are; others stay anonymous.
    let (mut parts, _) = axum::http::Request::new(()).into_parts();
    parts.headers = headers.clone();
    let user = match q.s("token").and_then(|t| decode_access_token(t, &state.jwt_secret)) {
        Some(i) => user_by_id(&state, i).await,
        None => crate::auth::authenticate_parts(&parts, &state).await,
    };
    if let Some(u) = &user {
        if !may_watch(&state, u, ch.id).await {
            return (StatusCode::FORBIDDEN, "This channel is not available to you").into_response();
        }
        if !within_limit(&state, u, ch.id).await {
            return (StatusCode::TOO_MANY_REQUESTS, "Stream limit reached for this user").into_response();
        }
    }
    let conv = conversion(&state, &q).await;
    serve_shared(&state, ch.id, viewer_ctx(ip, &headers, user.map(|u| u.id)), conv).await
}

pub async fn stream_xc(
    State(state): State<AppState>,
    Extension(ip): Extension<ClientIp>,
    headers: HeaderMap,
    Path((username, password, channel)): Path<(String, String, String)>,
    q: Qs,
) -> Response {
    let Some(user) = authorize_xc(&state, &username, &password).await else {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    };
    let Some(ch) = resolve_channel(&state, &channel).await else {
        return (StatusCode::NOT_FOUND, "Channel not found").into_response();
    };
    if !may_watch(&state, &user, ch.id).await {
        return (StatusCode::FORBIDDEN, "This channel is not available to you").into_response();
    }
    if channel.ends_with(".m3u8") {
        return serve_hls_playlist(&state, &ch).await;
    }
    if !within_limit(&state, &user, ch.id).await {
        return (StatusCode::TOO_MANY_REQUESTS, "Stream limit reached for this user").into_response();
    }
    let conv = conversion(&state, &q).await;
    serve_shared(&state, ch.id, viewer_ctx(ip, &headers, Some(user.id)), conv).await
}

struct StreamTarget {
    stream_id: i64,
    stream_name: String,
    profile_name: String,
    profile_cmd: String,
    profile_params: String,
    t: Target,
}

/// Everything about a channel that playback needs.
struct Playable {
    channel_id: i64,
    uuid: String,
    name: String,
    tvg_id: String,
    logo_id: Value,
    targets: Vec<StreamTarget>,
}

/// The channel's streams in order, each through every profile of its account.
async fn playable(state: &AppState, channel_id: i64) -> Option<Playable> {
    let default = settings::group(state, "stream_settings").await["default_stream_profile"].clone();
    let ch = row(&state.db, "SELECT uuid, e_name AS name, e_tvg_id AS tvg_id, e_logo_id AS logo_id FROM v_channel WHERE id=?", &[json!(channel_id)]).await.ok()??;
    let list = rows(
        &state.db,
        "SELECT s.id, s.name, s.url, s.m3u_account_id AS acc, sp.name AS pn, sp.command AS pc, sp.parameters AS pp
         FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id JOIN v_channel v ON v.id=cs.channel_id
         LEFT JOIN m3u_m3uaccount a ON a.id=s.m3u_account_id
         LEFT JOIN core_streamprofile sp ON sp.id=COALESCE((SELECT id FROM core_streamprofile WHERE id=s.stream_profile_id AND is_active=1), (SELECT id FROM core_streamprofile WHERE id=v.e_profile_id AND is_active=1),
            (SELECT id FROM core_streamprofile WHERE id=a.stream_profile_id AND is_active=1), ?)
         WHERE cs.channel_id=? AND s.url<>'' AND (a.id IS NULL OR a.is_active=1) ORDER BY cs.\"order\", cs.id",
        &[json!(as_int(&default)), json!(channel_id)],
    )
    .await
    .unwrap_or_default();
    let mut targets = Vec::new();
    for s in list {
        for t in provider::targets(state, s["acc"].as_i64(), &normalize_stream_url(text(&s, "url"))).await {
            targets.push(StreamTarget {
                stream_id: s["id"].as_i64().unwrap_or(0),
                stream_name: text(&s, "name").into(),
                profile_name: s["pn"].as_str().unwrap_or("Proxy").into(),
                profile_cmd: text(&s, "pc").into(),
                profile_params: text(&s, "pp").into(),
                t,
            });
        }
    }
    Some(Playable { channel_id, uuid: text(&ch, "uuid").into(), name: text(&ch, "name").into(), tvg_id: text(&ch, "tvg_id").into(), logo_id: ch["logo_id"].clone(), targets })
}

/// Values substituted into a profile command come from the provider's playlist,
/// so they must not be able to introduce options of their own.
fn sanitize_arg_value(v: &str) -> String {
    v.chars().filter(|c| !c.is_control()).collect::<String>().trim_start_matches('-').to_string()
}

/// Split the profile template into arguments first, then substitute
/// placeholders inside each argument. A value containing spaces stays one
/// argument and cannot become an extra flag.
pub fn build_profile_args(template: &str, url: &str, ua: &str, channel_id: i64, channel_name: &str, tvg_id: &str) -> Vec<String> {
    let (name, tvg, ua) = (sanitize_arg_value(channel_name), sanitize_arg_value(tvg_id), sanitize_arg_value(ua));
    template
        .split_whitespace()
        .map(|tok| {
            tok.trim_matches('"')
                .replace("{userAgent}", &ua)
                .replace("{streamUrl}", url)
                .replace("{channelId}", &channel_id.to_string())
                .replace("{channelName}", &name)
                .replace("{tvgId}", &tvg)
        })
        .collect()
}

/// An open upstream: an HTTP response body or a program's output.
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

fn spawn(cmd: &str, args: &[String]) -> Option<Source> {
    let mut child = Command::new(cmd).args(args).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn().ok()?;
    let stdout = child.stdout.take()?;
    Some(Source::Process { _child: Box::new(child), stdout, buf: vec![0u8; 32 * 1024] })
}

/// HLS sources are playlists; FFmpeg turns them into one continuous stream.
fn remux(t: &Target) -> Option<Source> {
    let a: Vec<String> = ["-hide_banner", "-loglevel", "error", "-nostdin", "-user_agent", &sanitize_arg_value(&t.ua), "-i", &t.url, "-c", "copy", "-f", "mpegts", "pipe:1"].iter().map(|s| s.to_string()).collect();
    spawn("ffmpeg", &a)
}

/// Open a stream and wait for its first data, so that a dead one is noticed
/// before viewers are attached to it.
async fn open_source(state: &AppState, p: &Playable, st: &StreamTarget, wait: Duration) -> Option<(Source, String, bytes::Bytes)> {
    let ts = "video/mp2t".to_string();
    let (mut src, ct) = if !st.profile_cmd.trim().is_empty() {
        let args = build_profile_args(&st.profile_params, &st.t.url, &st.t.ua, p.channel_id, &p.name, &p.tvg_id);
        (spawn(st.profile_cmd.trim(), &args)?, ts)
    } else if !st.t.url.starts_with("http") || st.t.url.split('?').next().unwrap_or("").to_lowercase().ends_with(".m3u8") {
        (remux(&st.t)?, ts)
    } else {
        let resp = tokio::time::timeout(wait, state.http.get(&st.t.url).header("User-Agent", &st.t.ua).send()).await.ok()?.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let ct = resp.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or(&ts).to_string();
        if ct.to_lowercase().contains("mpegurl") {
            drop(resp);
            (remux(&st.t)?, ts)
        } else {
            // Many panels label their streams as plain bytes.
            (Source::Http(resp.bytes_stream().boxed()), if ct.starts_with("video/") || ct.starts_with("audio/") { ct } else { ts })
        }
    };
    let first = tokio::time::timeout(wait, src.next_chunk()).await.ok()??;
    Some((src, ct, first))
}

struct Opened {
    source: Source,
    content_type: String,
    first: bytes::Bytes,
    now: Current,
}

enum OpenError {
    Full,
    Failed,
    Redirect(String),
}

/// Open the first target that works, beginning at `from` and wrapping round.
async fn open_any(state: &AppState, p: &Playable, from: usize) -> Result<Opened, OpenError> {
    let wait = Duration::from_secs(as_int(&settings::group(state, "proxy_settings").await["connection_timeout"]).unwrap_or(10).clamp(2, 60) as u64);
    let mut full = true;
    for i in 0..p.targets.len() {
        let st = &p.targets[(from + i) % p.targets.len()];
        if st.profile_name == "Redirect" {
            return Err(OpenError::Redirect(st.t.url.clone()));
        }
        if !state.reserve_profile_slot(st.t.profile_id, st.t.max) {
            continue;
        }
        full = false;
        // Released again even if the viewer gives up while we are waiting.
        let slot = Slot { state: state.clone(), id: st.t.profile_id, armed: true };
        let Some((source, content_type, first)) = open_source(state, p, st, wait).await else { continue };
        slot.keep();
        return Ok(Opened {
            source,
            content_type,
            first,
            now: Current {
                stream_id: st.stream_id, stream_name: st.stream_name.clone(), url: st.t.url.clone(), slot: st.t.profile_id, account: st.t.account_name.clone(),
                provider_profile: st.t.profile_name.clone(), stream_profile: st.profile_name.clone(), since: Instant::now(),
            },
        });
    }
    Err(if full && !p.targets.is_empty() { OpenError::Full } else { OpenError::Failed })
}

struct Slot { state: AppState, id: i64, armed: bool }
impl Slot {
    fn keep(mut self) {
        self.armed = false;
    }
}
impl Drop for Slot {
    fn drop(&mut self) {
        if self.armed {
            self.state.release_profile_slot(self.id);
        }
    }
}

async fn start_upstream(state: &AppState, channel_id: i64) -> Result<Started, Response> {
    let p = playable(state, channel_id).await.ok_or_else(|| (StatusCode::NOT_FOUND, "Channel not found").into_response())?;
    if p.targets.is_empty() {
        return Err((StatusCode::NOT_FOUND, "No streams configured for channel").into_response());
    }
    let o = match open_any(state, &p, 0).await {
        Ok(o) => o,
        Err(OpenError::Redirect(u)) => return Ok(Started::Redirect(u)),
        Err(e) => {
            let full = matches!(e, OpenError::Full);
            let msg = if full { "All provider connections for this channel are in use" } else { "All upstream streams failed" };
            events::emit(state, "channel_error", Some((p.uuid, p.name)), json!({ "error": msg }));
            return Err((if full { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::BAD_GATEWAY }, msg).into_response());
        }
    };
    let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
    let (switch, switch_rx) = tokio::sync::mpsc::channel(1);
    let bc = Arc::new(ChannelBroadcast {
        tx, content_type: o.content_type, stop: watch::channel(false).0, switch, uuid: p.uuid.clone(), name: p.name.clone(), logo_id: p.logo_id.clone(),
        started_at: chrono::Utc::now().timestamp(), bytes: AtomicU64::new(0), now: std::sync::RwLock::new(o.now.clone()),
    });
    let rx = bc.tx.subscribe();
    state.channel_streams.insert(channel_id, bc.clone());
    events::emit(state, "channel_start", Some((p.uuid.clone(), p.name.clone())), json!({ "stream_name": o.now.stream_name, "stream_id": o.now.stream_id, "provider_name": o.now.account }));
    analyse(state.clone(), o.now.stream_id, bc.tx.subscribe());
    tokio::spawn(pump(state.clone(), channel_id, bc.clone(), o.source, o.first, switch_rx));
    Ok(Started::Shared(bc, rx))
}

/// Fan one upstream out to all viewers. When it ends or stalls, reconnect to
/// the same stream once and then try the channel's other streams.
async fn pump(state: AppState, channel_id: i64, bc: Arc<ChannelBroadcast>, source: Source, first: bytes::Bytes, mut switch: tokio::sync::mpsc::Receiver<i64>) {
    let cfg = settings::group(&state, "proxy_settings").await;
    let secs = |k: &str, d: i64, max: i64| Duration::from_secs(as_int(&cfg[k]).unwrap_or(d).clamp(0, max) as u64);
    let idle_limit = secs("channel_shutdown_delay", 5, 3600);
    let stall = secs("buffering_timeout", 15, 300).max(Duration::from_secs(5));
    let retries = as_int(&cfg["max_retries"]).unwrap_or(3).clamp(0, 20);
    let mut stop_rx = bc.stop.subscribe();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut idle: Option<Instant> = None;
    let mut last = Instant::now();
    let mut tries = 0;
    bc.push(first);
    let mut source = Some(source);
    loop {
        let mut wanted = None;
        let Some(s) = source.as_mut() else { break };
        tokio::select! {
            chunk = s.next_chunk() => match chunk {
                Some(b) => { last = Instant::now(); bc.push(b); continue; }
                None => {}
            },
            c = stop_rx.changed() => {
                if c.is_err() || *stop_rx.borrow() { break; }
                continue;
            }
            id = switch.recv() => wanted = id,
            _ = tick.tick() => {
                if bc.tx.receiver_count() == 0 {
                    if idle.get_or_insert_with(Instant::now).elapsed() >= idle_limit { break; }
                } else {
                    idle = None;
                }
                if last.elapsed() < stall { continue; }
            }
        }
        // The source ended, stalled, or another stream was asked for.
        let cur = bc.current();
        source = None;
        state.release_profile_slot(cur.slot);
        bc.set_slot(0);
        if wanted.is_none() {
            if cur.since.elapsed() > Duration::from_secs(30) { tries = 0; }
            tries += 1;
            if tries > retries || bc.tx.receiver_count() == 0 { break; }
        }
        let Some(p) = playable(&state, channel_id).await else { break };
        let here = p.targets.iter().position(|t| t.stream_id == cur.stream_id && t.t.profile_id == cur.slot);
        let from = match wanted {
            Some(id) => p.targets.iter().position(|t| t.stream_id == id).unwrap_or(0),
            // First the same stream again, afterwards the ones that follow.
            None => here.map(|h| h + (tries > 1) as usize).unwrap_or(0),
        };
        let opened = tokio::select! {
            o = open_any(&state, &p, from) => o,
            _ = stop_rx.changed() => break,
        };
        match opened {
            Ok(o) => {
                let same = o.now.stream_id == cur.stream_id;
                let ev = if wanted.is_some() { "stream_switch" } else if same { "channel_reconnect" } else { "channel_failover" };
                events::emit(&state, ev, Some((bc.uuid.clone(), bc.name.clone())), json!({ "stream_name": o.now.stream_name, "stream_id": o.now.stream_id, "previous_stream_id": cur.stream_id }));
                if !same { analyse(state.clone(), o.now.stream_id, bc.tx.subscribe()); }
                bc.set(o.now);
                last = Instant::now();
                bc.push(o.first);
                source = Some(o.source);
                if tries > 1 { tokio::time::sleep(Duration::from_millis(500)).await; }
            }
            Err(_) => break,
        }
    }
    drop(source);
    let slot = bc.current().slot;
    bc.stop.send_replace(true);
    state.channel_streams.remove_if(&channel_id, |_, v| Arc::ptr_eq(v, &bc));
    // Slot 0 counts streams without an account and is never limited.
    if slot != 0 {
        state.release_profile_slot(slot);
    }
    events::emit(&state, "channel_stop", Some((bc.uuid.clone(), bc.name.clone())), json!({ "runtime": chrono::Utc::now().timestamp() - bc.started_at, "total_bytes": bc.bytes.load(Ordering::Relaxed) }));
    push_stats(&state).await;
}

/// Read codec and resolution from the first seconds of a stream.
fn analyse(state: AppState, stream_id: i64, mut rx: broadcast::Receiver<bytes::Bytes>) {
    tokio::spawn(async move {
        let fresh = int(&state.db, "SELECT COUNT(*) FROM channels_stream WHERE id=? AND stream_stats_updated_at>datetime('now','-1 day')", &[json!(stream_id)]).await.unwrap_or(1);
        if fresh > 0 {
            return;
        }
        let mut data = Vec::new();
        let until = tokio::time::Instant::now() + Duration::from_secs(8);
        while data.len() < 4 << 20 {
            match tokio::time::timeout_at(until, rx.recv()).await {
                Ok(Ok(b)) => data.extend_from_slice(&b),
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                _ => break,
            }
        }
        drop(rx);
        if let Some(v) = probe(data).await {
            let _ = exec(&state.db, "UPDATE channels_stream SET stream_stats=json_patch(stream_stats,?), stream_stats_updated_at=datetime('now') WHERE id=?", &[v, json!(stream_id)]).await;
        }
    });
}

async fn probe(data: Vec<u8>) -> Option<Value> {
    use tokio::io::AsyncWriteExt;
    let mut c = Command::new("ffprobe").args(["-v", "error", "-show_streams", "-of", "json", "-i", "pipe:0"]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn().ok()?;
    let mut i = c.stdin.take()?;
    tokio::spawn(async move { let _ = i.write_all(&data).await; });
    let out = tokio::time::timeout(Duration::from_secs(20), c.wait_with_output()).await.ok()?.ok()?;
    let v: Value = serde_json::from_slice(&out.stdout).ok()?;
    let l = v["streams"].as_array()?;
    let mut s = json!({});
    if let Some(x) = l.iter().find(|x| x["codec_type"] == "video") {
        s["video_codec"] = x["codec_name"].clone();
        if let (Some(w), Some(h)) = (x["width"].as_i64(), x["height"].as_i64()) {
            s["resolution"] = json!(format!("{w}x{h}"));
            s["width"] = json!(w);
            s["height"] = json!(h);
        }
        let fps = x["avg_frame_rate"].as_str().and_then(|r| r.split_once('/')).and_then(|(a, b)| Some(a.parse::<f64>().ok()? / b.parse::<f64>().ok().filter(|b| *b > 0.0)?));
        if let Some(f) = fps { s["source_fps"] = json!((f * 100.0).round() / 100.0); }
        s["pixel_format"] = x["pix_fmt"].clone();
    }
    if let Some(x) = l.iter().find(|x| x["codec_type"] == "audio") {
        s["audio_codec"] = x["codec_name"].clone();
        s["sample_rate"] = json!(as_int(&x["sample_rate"]));
        s["audio_channels"] = x["channel_layout"].clone();
    }
    (!s.as_object()?.is_empty()).then_some(s)
}

/// Change the format for one viewer: an output profile, or fragmented MP4.
struct Convert { cmd: String, args: Vec<String>, mime: &'static str, name: &'static str, id: Option<i64> }

async fn conversion(state: &AppState, q: &Qs) -> Option<Convert> {
    let id = match q.s("output_profile") { Some(p) => p.parse::<i64>().ok(), None => None };
    let fmp4 = matches!(q.s("output_format"), Some("fmp4" | "mp4"));
    if let Some(i) = id {
        let p = row(&state.db, "SELECT command, parameters FROM core_outputprofile WHERE id=? AND is_active=1 AND command<>''", &[json!(i)]).await.ok().flatten();
        if let Some(p) = p {
            let args: Vec<String> = text(&p, "parameters").split_whitespace().map(|a| a.trim_matches('"').to_string()).collect();
            let mp4 = args.iter().any(|a| a == "mp4");
            return Some(Convert { cmd: text(&p, "command").into(), args, mime: if mp4 { "video/mp4" } else { "video/mp2t" }, name: if mp4 { "fmp4" } else { "mpegts" }, id: Some(i) });
        }
    }
    fmp4.then(|| Convert {
        cmd: "ffmpeg".into(),
        args: "-hide_banner -loglevel error -i pipe:0 -c copy -bsf:a aac_adtstoasc -f mp4 -movflags frag_keyframe+empty_moov+default_base_moof pipe:1".split(' ').map(str::to_string).collect(),
        mime: "video/mp4",
        name: "fmp4",
        id: None,
    })
}

async fn serve_shared(state: &AppState, channel_id: i64, ctx: ViewerCtx, conv: Option<Convert>) -> Response {
    let lock = state.channel_start_locks.entry(channel_id).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
    let guard = lock.lock().await;
    let existing = state.channel_streams.get(&channel_id).map(|b| b.clone()).filter(|b| !*b.stop.borrow());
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
    viewer_response(state, channel_id, bc, rx, ctx, conv)
}

/// Removes the viewer from the stats when its response stream is dropped,
/// whether the stream ended or the client disconnected.
struct ViewerGuard {
    state: AppState,
    client_id: String,
    channel: (String, String),
}

impl Drop for ViewerGuard {
    fn drop(&mut self) {
        if let Some((_, v)) = self.state.active_viewers.remove(&self.client_id) {
            if tokio::runtime::Handle::try_current().is_ok() {
                events::emit(&self.state, "client_disconnect", Some(self.channel.clone()), json!({ "client_ip": v.client_ip, "client_id": v.client_id, "user_agent": v.user_agent, "duration": chrono::Utc::now().timestamp() - v.started_at, "bytes_sent": v.bytes_sent.load(Ordering::Relaxed) }));
            }
        }
    }
}

/// What a viewer receives: the shared stream until it ends or either side stops.
fn chunks(mut rx: broadcast::Receiver<bytes::Bytes>, mut stop_rx: watch::Receiver<bool>, mut kick: watch::Receiver<bool>) -> impl futures::Stream<Item = bytes::Bytes> {
    async_stream::stream! {
        loop {
            tokio::select! {
                r = rx.recv() => match r {
                    Ok(b) => yield b,
                    // A slow client skips ahead; MPEG-TS players resynchronise.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() { break; }
                }
                _ = kick.changed() => return,
            }
        }
        // The upstream ended or was stopped: send what is already buffered
        // (a short response can finish before the viewer reads any of it).
        loop {
            match rx.try_recv() {
                Ok(b) => yield b,
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    }
}

fn viewer_response(state: &AppState, channel_id: i64, bc: Arc<ChannelBroadcast>, rx: broadcast::Receiver<bytes::Bytes>, ctx: ViewerCtx, conv: Option<Convert>) -> Response {
    let client_id = uuid::Uuid::new_v4().to_string();
    let bytes_sent = Arc::new(AtomicU64::new(0));
    let kick = Arc::new(watch::channel(false).0);
    state.active_viewers.insert(
        client_id.clone(),
        ActiveViewer {
            client_id: client_id.clone(),
            channel_id,
            user_id: ctx.user_id,
            client_ip: ctx.ip.clone(),
            user_agent: ctx.user_agent.clone(),
            started_at: chrono::Utc::now().timestamp(),
            bytes_sent: bytes_sent.clone(),
            output_format: conv.as_ref().map(|c| c.name).unwrap_or("mpegts"),
            output_profile_id: conv.as_ref().and_then(|c| c.id),
            kick: kick.clone(),
        },
    );
    let channel = (bc.uuid.clone(), bc.name.clone());
    events::emit(state, "client_connect", Some(channel.clone()), json!({ "client_ip": ctx.ip, "client_id": client_id, "user_agent": ctx.user_agent }));
    let guard = ViewerGuard { state: state.clone(), client_id, channel };
    let input = chunks(rx, bc.stop.subscribe(), kick.subscribe());
    let mut mime = bc.content_type.clone();
    let body = match conv {
        None => Body::from_stream(async_stream::stream! {
            let _guard = guard;
            futures::pin_mut!(input);
            while let Some(b) = input.next().await {
                bytes_sent.fetch_add(b.len() as u64, Ordering::Relaxed);
                yield Ok::<_, std::io::Error>(b);
            }
        }),
        Some(c) => {
            use tokio::io::AsyncWriteExt;
            let child = Command::new(&c.cmd).args(&c.args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn();
            let Ok(mut child) = child else { return (StatusCode::INTERNAL_SERVER_ERROR, "The output profile could not be started").into_response() };
            let (Some(mut stdin), Some(mut stdout)) = (child.stdin.take(), child.stdout.take()) else { return StatusCode::INTERNAL_SERVER_ERROR.into_response() };
            tokio::spawn(async move {
                futures::pin_mut!(input);
                while let Some(b) = input.next().await {
                    if stdin.write_all(&b).await.is_err() { break; }
                }
            });
            mime = c.mime.into();
            Body::from_stream(async_stream::stream! {
                let _guard = guard;
                let _child = child;
                let mut buf = vec![0u8; 32 * 1024];
                loop {
                    match stdout.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            bytes_sent.fetch_add(n as u64, Ordering::Relaxed);
                            yield Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&buf[..n]));
                        }
                    }
                }
            })
        }
    };
    Response::builder().status(StatusCode::OK).header(header::CONTENT_TYPE, mime).header(header::CACHE_CONTROL, "no-cache, no-store").body(body).unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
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

// --------------------------------------------------------- stats and control

pub fn admin(u: &AuthUser) -> Result<(), ApiErr> {
    if u.is_admin() { Ok(()) } else { Err(ApiErr(StatusCode::FORBIDDEN, json!({ "detail": "Admin only", "error": "Admin only" }))) }
}

pub async fn live_stats(state: &AppState) -> Value {
    let now = chrono::Utc::now().timestamp();
    let list: Vec<(i64, Arc<ChannelBroadcast>)> = state.channel_streams.iter().map(|e| (*e.key(), e.value().clone())).collect();
    let mut out = Vec::new();
    for (id, b) in list {
        let c = b.current();
        let clients: Vec<Value> = state.active_viewers.iter().filter(|v| v.channel_id == id).map(|v| json!({
            "client_id": v.client_id, "user_agent": v.user_agent, "ip_address": v.client_ip, "connected_at": v.started_at, "connected_since": now - v.started_at, "user_id": v.user_id,
            "output_format": v.output_format, "output_profile_id": v.output_profile_id, "bytes_sent": v.bytes_sent.load(Ordering::Relaxed),
        })).collect();
        let (bytes, up) = (b.bytes.load(Ordering::Relaxed), (now - b.started_at).max(1));
        let kbps = bytes as f64 * 8.0 / 1000.0 / up as f64;
        let mut o = row(&state.db, r#"SELECT stream_stats AS "j:s" FROM channels_stream WHERE id=?"#, &[json!(c.stream_id)]).await.ok().flatten().map(|r| r["s"].clone()).filter(Value::is_object).unwrap_or(json!({}));
        if let (Some(o), Value::Object(n)) = (o.as_object_mut(), json!({
            "channel_id": b.uuid, "channel_name": b.name, "logo_id": b.logo_id, "state": "active", "url": hide(&c.url), "stream_profile": c.stream_profile, "owner": "rust", "buffer_index": 0,
            "client_count": clients.len(), "clients": clients, "uptime": up, "started_at": b.started_at, "m3u_profile_id": c.slot, "m3u_profile_name": c.provider_profile, "stream_id": c.stream_id, "stream_name": c.stream_name,
            "total_bytes": bytes, "avg_bitrate_kbps": kbps, "avg_bitrate": if kbps > 1000.0 { format!("{:.2} Mbps", kbps / 1000.0) } else { format!("{kbps:.2} Kbps") }, "healthy": true, "stream_type": "mpegts",
        })) { o.extend(n); }
        out.push(o);
    }
    json!({ "count": out.len(), "channels": out })
}
/// Provider addresses contain credentials; show only the server.
fn hide(u: &str) -> String {
    url::Url::parse(u).ok().and_then(|u| Some(format!("{}://{}/…", u.scheme(), u.host_str()?))).unwrap_or_default()
}

/// Send the current numbers to open web pages.
pub async fn push_stats(state: &AppState) {
    if state.ws_tx.receiver_count() > 0 {
        state.emit_ws_event("channel_stats", json!({ "success": true, "stats": live_stats(state).await.to_string() }));
        state.emit_ws_event("vod_stats", json!({ "stats": relay::vod_stats(state).to_string() }));
        state.emit_ws_event("timeshift_stats", json!({ "stats": relay::catchup_stats(state).to_string() }));
    }
}

pub async fn status(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    admin(&u)?;
    ok(live_stats(&state).await)
}
pub async fn channel_status(State(state): State<AppState>, u: AuthUser, Path(ch): Path<String>) -> ApiResult {
    admin(&u)?;
    let c = resolve_channel(&state, &ch).await.ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let l = live_stats(&state).await;
    ok(l["channels"].as_array().into_iter().flatten().find(|x| x["channel_id"] == json!(c.uuid)).cloned().ok_or_else(|| ApiErr::not_found("Channel is not running"))?)
}
pub async fn combined_stats(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    admin(&u)?;
    ok(json!({ "live": live_stats(&state).await, "vod": relay::vod_stats(&state), "catchup": relay::catchup_stats(&state), "timestamp": chrono::Utc::now().timestamp() }))
}

/// Close a channel's upstream and any HLS transcode. False if it was not running.
pub fn stop_channel_id(state: &AppState, id: i64) -> bool {
    if let Some(s) = state.hls_sessions.get(&id) {
        // The reaper kills FFmpeg once the session looks idle.
        s.last_access.store(0, Ordering::Relaxed);
    }
    let b = state.channel_streams.get(&id).map(|b| b.clone());
    b.is_some_and(|b| { b.stop.send_replace(true); true })
}

pub async fn stop_channel(State(state): State<AppState>, u: AuthUser, Path(channel): Path<String>) -> ApiResult {
    admin(&u)?;
    let c = resolve_channel(&state, &channel).await.ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let ran = stop_channel_id(&state, c.id);
    ok(json!({ "message": "Channel stopped", "status": if ran { "stopped" } else { "not_running" }, "channel_id": c.uuid }))
}

pub async fn stop_client(State(state): State<AppState>, u: AuthUser, Path(channel): Path<String>, b: Input) -> ApiResult {
    admin(&u)?;
    let id = text(&b.v, "client_id").to_string();
    if id.is_empty() {
        return Err(ApiErr::bad("No client_id provided"));
    }
    let v = state.active_viewers.get(&id).map(|v| v.kick.clone()).ok_or_else(|| ApiErr::not_found("Client not found"))?;
    v.send_replace(true);
    ok(json!({ "message": "Client stop request processed", "channel_id": channel, "client_id": id, "locally_processed": true }))
}

async fn switch_to(state: &AppState, channel: &str, pick: impl Fn(&Current, &[i64]) -> Option<i64>) -> ApiResult {
    let c = resolve_channel(state, channel).await.ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let b = state.channel_streams.get(&c.id).map(|b| b.clone()).ok_or_else(|| ApiErr::not_found("Channel is not running"))?;
    let l = ids(&state.db, "SELECT stream_id FROM channels_channelstream WHERE channel_id=? ORDER BY \"order\", id", &[json!(c.id)]).await?;
    let id = pick(&b.current(), &l).ok_or_else(|| ApiErr::not_found("No alternate streams available for this channel"))?;
    b.switch.try_send(id).map_err(|_| ApiErr::bad("A stream change is already in progress"))?;
    ok(json!({ "message": "Stream change requested", "channel": c.uuid, "channel_id": c.uuid, "url": "", "stream_id": id, "owner": true, "worker_id": "rust" }))
}
pub async fn change_stream(State(state): State<AppState>, u: AuthUser, Path(channel): Path<String>, b: Input) -> ApiResult {
    admin(&u)?;
    let id = b.v.get("stream_id").and_then(as_int).ok_or_else(|| ApiErr::bad("stream_id is required"))?;
    switch_to(&state, &channel, |_, l| l.contains(&id).then_some(id)).await
}
pub async fn next_stream(State(state): State<AppState>, u: AuthUser, Path(channel): Path<String>) -> ApiResult {
    admin(&u)?;
    switch_to(&state, &channel, |c, l| {
        let i = l.iter().position(|s| *s == c.stream_id).map(|i| i + 1).unwrap_or(0);
        l.get(i % l.len().max(1)).copied().filter(|s| *s != c.stream_id)
    })
    .await
}

// ---------------------------------------------------------------- catch-up

/// Turn a client's start time ("2026-12-25:20-30", UTC) into the provider's
/// local time, which its archive is addressed by.
fn provider_start(start: &str, zone: Option<&str>) -> Option<(chrono::DateTime<chrono::Utc>, String)> {
    let d: Vec<u32> = start.split(|c: char| !c.is_ascii_digit()).filter(|x| !x.is_empty()).filter_map(|x| x.parse().ok()).collect();
    let t = match d[..] {
        [ts] if start.len() >= 9 => chrono::DateTime::from_timestamp(ts as i64, 0)?,
        [y, m, day, h, min, ..] => chrono::NaiveDate::from_ymd_opt(y as i32, m, day)?.and_hms_opt(h, min, 0)?.and_utc(),
        _ => return None,
    };
    let tz: chrono_tz::Tz = zone.and_then(|z| z.parse().ok()).unwrap_or(chrono_tz::Tz::UTC);
    Some((t, t.with_timezone(&tz).format("%Y-%m-%d:%H-%M").to_string()))
}

async fn timeshift(state: &AppState, ip: ClientIp, h: &HeaderMap, user: &AuthUser, channel: &str, start: &str, minutes: i64) -> Response {
    let Some(ch) = resolve_channel(state, channel).await else { return (StatusCode::NOT_FOUND, "Channel not found").into_response() };
    if !may_watch(state, user, ch.id).await || !truthy(&settings::group(state, "system_settings").await["catchup_enabled"]) {
        return (StatusCode::FORBIDDEN, "Not allowed").into_response();
    }
    let src = row(
        &state.db,
        "SELECT s.stream_id AS sid, s.url, s.m3u_account_id AS acc, a.server_url AS base, a.username AS u, a.password AS p, v.uuid, v.e_name AS name, v.e_logo_id AS logo_id
         FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id JOIN m3u_m3uaccount a ON a.id=s.m3u_account_id JOIN v_channel v ON v.id=cs.channel_id
         WHERE cs.channel_id=? AND s.is_catchup=1 AND s.stream_id IS NOT NULL AND a.account_type='XC' AND a.is_active=1 ORDER BY cs.\"order\", cs.id LIMIT 1",
        &[json!(ch.id)],
    )
    .await;
    let Ok(Some(s)) = src else { return (StatusCode::NOT_FOUND, "This channel has no archive").into_response() };
    let base = crate::m3u_refresh::xc_base(text(&s, "base"));
    // Profiles rewrite the live URL, so credentials are taken from its result.
    let live = format!("{base}/live/{}/{}/{}.ts", text(&s, "u"), text(&s, "p"), s["sid"]);
    let mut targets = provider::targets(state, s["acc"].as_i64(), &live).await;
    let mut at = None;
    for t in &mut targets {
        let Some((utc, local)) = provider_start(start, t.info["timezone"].as_str()) else { return (StatusCode::BAD_REQUEST, "Invalid start time").into_response() };
        at = Some(utc);
        if let Some((b, rest)) = t.url.clone().split_once("/live/") {
            let p: Vec<&str> = rest.split('/').collect();
            if let [u, w, id] = p[..] {
                t.url = format!("{b}/timeshift/{u}/{w}/{}/{local}/{id}", minutes.clamp(1, 1440));
            }
        }
    }
    let content = json!({ "content_uuid": s["uuid"], "content_name": s["name"], "channel_id": ch.id, "channel_uuid": s["uuid"], "channel_name": s["name"], "logo_id": s["logo_id"], "programme_start": at.map(iso), "stream_type": "mpegts" });
    let v = relay::Viewer { ip: ip.0.to_string(), ua: agent(h), user_id: Some(user.id) };
    relay::serve(state, h, v, "catchup", &format!("{}:{start}", ch.id), content, targets).await
}

pub async fn timeshift_path(State(state): State<AppState>, Extension(ip): Extension<ClientIp>, h: HeaderMap, Path((u, p, dur, start, ch)): Path<(String, String, String, String, String)>) -> Response {
    let Some(user) = authorize_xc(&state, &u, &p).await else { return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response() };
    timeshift(&state, ip, &h, &user, &ch, &start, dur.parse().unwrap_or(60)).await
}
pub async fn timeshift_query(State(state): State<AppState>, Extension(ip): Extension<ClientIp>, h: HeaderMap, q: Qs) -> Response {
    let Some(user) = authorize_xc(&state, q.s("username").unwrap_or(""), q.s("password").unwrap_or("")).await else { return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response() };
    timeshift(&state, ip, &h, &user, q.s("stream").unwrap_or(""), q.s("start").unwrap_or(""), q.int("duration").unwrap_or(60)).await
}
pub async fn catchup_stats(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    admin(&u)?;
    ok(relay::catchup_stats(&state))
}
/// The guide entry each catch-up viewer is watching.
pub async fn catchup_programs(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    admin(&u)?;
    let mut out = Vec::new();
    for s in b.v["sessions"].as_array().ok_or_else(|| ApiErr::bad("sessions must be an array"))?.iter().take(100) {
        let at = parse_time(text(s, "programme_start")).map(db_time);
        let ch = as_int(&s["channel_id"]);
        let p = row(
            &state.db,
            r#"SELECT p.id, p.title, p.sub_title, p.description, p.start_time AS "t:start_time", p.end_time AS "t:end_time" FROM epg_programdata p JOIN v_channel v ON v.e_epg_id=p.epg_id WHERE v.id=? AND p.start_time<=? AND p.end_time>? LIMIT 1"#,
            &[json!(ch), json!(at), json!(at)],
        )
        .await?;
        out.push(json!({ "session_id": s["session_id"], "program": p, "programme": p }));
    }
    ok(json!({ "sessions": out }))
}
pub async fn catchup_stop(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    admin(&u)?;
    let id = [text(&b.v, "client_id"), text(&b.v, "session_id")].into_iter().find(|i| !i.is_empty()).unwrap_or("");
    if relay::stop_client(&state, id) { ok(json!({ "message": "Session stopped", "session_id": id })) } else { Err(ApiErr::not_found("Session not found")) }
}

// --------------------------------------------------------------- websocket

/// WebSocket events require a valid access token (`/ws/?token=<jwt>`, as the web UI sends).
pub async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>, q: Qs) -> Response {
    let user = match q.s("token").and_then(|t| decode_access_token(t, &state.jwt_secret)) {
        Some(uid) => user_by_id(&state, uid).await,
        None => None,
    };
    let Some(user) = user else { return (StatusCode::UNAUTHORIZED, "Authentication required").into_response() };
    ws.on_upgrade(move |socket| handle_socket(socket, state, user.is_admin()))
}

/// Events that name viewers, accounts or errors go to admins only.
fn admin_event(t: &str) -> bool {
    matches!(t, "channel_stats" | "vod_stats" | "timeshift_stats" | "system_notification" | "m3u_refresh" | "epg_refresh" | "epg_fetch_error" | "vod_started" | "vod_stopped")
}

/// The account profile form shows what its pattern does to a sample address.
fn profile_preview(msg: &str) -> Option<Value> {
    let v: Value = serde_json::from_str(msg).ok().filter(|v: &Value| v["type"] == "m3u_profile_test")?;
    let (url, find, rep) = (text(&v, "url"), text(&v, "search"), text(&v, "replace"));
    let url: String = url.chars().take(8192).collect();
    let esc = |s: &str| s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
    let mut marked = esc(&url);
    if let Some((re, _)) = (!find.is_empty()).then(|| super::channels_api::js_regex(find, rep, "").ok()).flatten() {
        marked.clear();
        let mut at = 0;
        for m in re.find_iter(&url).filter(|m| !m.is_empty()) {
            marked += &format!("{}<mark>{}</mark>", esc(&url[at..m.start()]), esc(m.as_str()));
            at = m.end();
        }
        marked += &esc(&url[at..]);
    }
    Some(json!({ "data": { "type": "m3u_profile_test", "search_preview": marked, "result": crate::m3u_refresh::apply_pattern(&url, find, rep) } }))
}

async fn handle_socket(mut socket: WebSocket, state: AppState, is_admin: bool) {
    let mut rx = state.ws_tx.subscribe();
    let hello = json!({ "type": "connection_established", "data": { "success": true, "message": "WebSocket connection established successfully" } });
    if socket.send(Message::Text(hello.to_string().into())).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            m = rx.recv() => match m {
                Ok(msg) => {
                    if !is_admin && msg["data"]["type"].as_str().is_some_and(admin_event) { continue; }
                    if socket.send(Message::Text(msg.to_string().into())).await.is_err() { break; }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            },
            // Reading notices a closed page and answers pings.
            m = socket.recv() => match m {
                Some(Ok(Message::Text(t))) if is_admin => {
                    if let Some(r) = profile_preview(&t) {
                        if socket.send(Message::Text(r.to_string().into())).await.is_err() { break; }
                    }
                }
                Some(Ok(_)) => {}
                _ => break,
            },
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
            "UA 1",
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
        let args = build_profile_args("{channelName}", "u", "a", 1, "-y /data/evil", "");
        assert_eq!(args, vec!["y /data/evil".to_string()]);
        assert_eq!(sanitize_arg_value("--f\nx"), "fx");
    }

    #[test]
    fn preview() {
        let r = profile_preview(r#"{"type":"m3u_profile_test","url":"http://h/u1/p1/<9>","search":"u1/(p1)","replace":"u2/$1"}"#).unwrap();
        assert_eq!(r["data"]["search_preview"], "http://h/<mark>u1/p1</mark>/&lt;9&gt;");
        assert_eq!(r["data"]["result"], "http://h/u2/p1/<9>");
        assert!(profile_preview("{}").is_none());
    }

    #[test]
    fn archive_times() {
        assert_eq!(provider_start("2026-12-25:20-30", Some("Europe/Paris")).unwrap().1, "2026-12-25:21-30");
        assert_eq!(provider_start("2026-12-25 20:30:00", None).unwrap().1, "2026-12-25:20-30");
        assert!(provider_start("x", None).is_none());
        assert_eq!(hide("http://u:p@h.tv:80/live/u/p/1.ts"), "http://h.tv/…");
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
