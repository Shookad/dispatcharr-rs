use axum::{
    body::Body,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, State,
    },
    http::{header, StatusCode},
    response::{IntoResponse, Redirect, Response},
    Json,
};
use futures::StreamExt;
use serde_json::json;
use sqlx::Row;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::auth::{authorize_xc, AuthUser};
use crate::core_logic::normalize_stream_url;
use crate::state::{ActiveViewer, AppState, HlsSession};

pub async fn stream_ts(
    State(state): State<AppState>,
    Path(channel_id): Path<String>,
) -> Response {
    if let Some(id_str) = channel_id.strip_suffix(".m3u8") {
        if let Ok(cid) = id_str.parse::<i64>() {
            return serve_hls_playlist(&state, cid).await;
        }
    }
    proxy_channel_stream(&state, &channel_id).await
}

pub async fn stream_xc(
    State(state): State<AppState>,
    Path((username, password, channel_id)): Path<(String, String, String)>,
) -> Response {
    if authorize_xc(&state, &username, &password).await.is_none() {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    if let Some(id_str) = channel_id.strip_suffix(".m3u8") {
        if let Ok(cid) = id_str.parse::<i64>() {
            return serve_hls_playlist(&state, cid).await;
        }
    }
    let clean_id = channel_id.split('.').next().unwrap_or(&channel_id);
    proxy_channel_stream(&state, clean_id).await
}

async fn resolve_channel_streams(state: &AppState, channel_id: i64) -> Vec<ChannelStreamTarget> {
    let rows = sqlx::query(
        "SELECT s.id AS stream_id, s.url, c.name AS channel_name, c.tvg_id,
                sp.name AS profile_name, sp.command AS profile_cmd, sp.parameters AS profile_params
         FROM channels_stream s
         INNER JOIN channels_channelstream cs ON cs.stream_id = s.id
         INNER JOIN channels_channel c ON c.id = cs.channel_id
         LEFT JOIN core_streamprofile sp ON sp.id = COALESCE(s.stream_profile_id, c.stream_profile_id)
         WHERE cs.channel_id = ?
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
                channel_name: r.get("channel_name"),
                tvg_id: r.get::<Option<String>, _>("tvg_id").unwrap_or_default(),
                profile_name: r.get("profile_name"),
                profile_cmd: r.get::<Option<String>, _>("profile_cmd").unwrap_or_default(),
                profile_params: r.get::<Option<String>, _>("profile_params").unwrap_or_default(),
            })
        })
        .collect()
}

struct ChannelStreamTarget {
    stream_id: i64,
    url: String,
    channel_name: String,
    tvg_id: String,
    profile_name: Option<String>,
    profile_cmd: String,
    profile_params: String,
}

async fn proxy_channel_stream(state: &AppState, channel_id_str: &str) -> Response {
    let channel_id: i64 = match channel_id_str.parse() {
        Ok(id) => id,
        Err(_) => return (StatusCode::BAD_REQUEST, "Invalid channel id").into_response(),
    };

    let targets = resolve_channel_streams(state, channel_id).await;
    if targets.is_empty() {
        return (StatusCode::NOT_FOUND, "No streams configured for channel").into_response();
    }

    for t in targets {
        if t.profile_name.as_deref() == Some("Redirect") {
            return Redirect::temporary(&t.url).into_response();
        }

        // If StreamProfile has a command (e.g. "ffmpeg"), spawn it and pipe stdout!
        if !t.profile_cmd.trim().is_empty() {
            let expanded = t
                .profile_params
                .replace("{userAgent}", "Dispatcharr/0.35.1")
                .replace("{streamUrl}", &t.url)
                .replace("{channelId}", &channel_id.to_string())
                .replace("{channelName}", &t.channel_name)
                .replace("{tvgId}", &t.tvg_id);

            let args: Vec<&str> = expanded.split_whitespace().collect();
            let mut cmd = Command::new(t.profile_cmd.trim());
            cmd.args(&args)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true);

            if let Ok(mut child) = cmd.spawn() {
                if let Some(mut stdout) = child.stdout.take() {
                    let client_id = uuid::Uuid::new_v4().to_string();
                    let bytes_counter = Arc::new(AtomicU64::new(0));
                    register_viewer(state, &client_id, channel_id, t.stream_id, bytes_counter.clone());
                    let st_drop = state.clone();
                    let cid_drop = client_id.clone();

                    let stream = async_stream::stream! {
                        let _keep_child = child;
                        let mut buf = vec![0u8; 32 * 1024];
                        loop {
                            match stdout.read(&mut buf).await {
                                Ok(0) => break,
                                Ok(n) => {
                                    bytes_counter.fetch_add(n as u64, Ordering::Relaxed);
                                    yield Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&buf[..n]));
                                }
                                Err(_) => break,
                            }
                        }
                        st_drop.active_viewers.remove(&cid_drop);
                    };

                    return Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "video/mp2t")
                        .header(header::CACHE_CONTROL, "no-cache, no-store")
                        .body(Body::from_stream(stream))
                        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
                }
            }
            continue;
        }

        // Pure-Rust HTTP stream pass-through proxy
        let resp = match state.http.get(&t.url).send().await {
            Ok(resp) if resp.status().is_success() => resp,
            _ => continue,
        };

        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("video/mp2t")
            .to_string();

        let client_id = uuid::Uuid::new_v4().to_string();
        let bytes_counter = Arc::new(AtomicU64::new(0));
        register_viewer(state, &client_id, channel_id, t.stream_id, bytes_counter.clone());

        let st_drop = state.clone();
        let cid_drop = client_id.clone();
        let mut upstream = resp.bytes_stream();

        let stream = async_stream::stream! {
            while let Some(chunk) = upstream.next().await {
                match chunk {
                    Ok(bytes) => {
                        bytes_counter.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        yield Ok::<_, std::io::Error>(bytes);
                    }
                    Err(e) => {
                        tracing::warn!("Upstream stream error for channel {channel_id}: {e}");
                        break;
                    }
                }
            }
            st_drop.active_viewers.remove(&cid_drop);
        };

        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CACHE_CONTROL, "no-cache, no-store")
            .body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    (StatusCode::BAD_GATEWAY, "All upstream streams failed").into_response()
}

/// Safari / iOS HLS transcode endpoint: spawns FFmpeg to produce H.264/AAC `.m3u8` + `.ts` segments.
pub async fn hls_live_playlist(
    State(state): State<AppState>,
    Path(channel_id): Path<i64>,
) -> Response {
    serve_hls_playlist(&state, channel_id).await
}

pub async fn hls_live_segment(
    State(state): State<AppState>,
    Path((channel_id, seg)): Path<(i64, String)>,
) -> Response {
    if seg.contains('/') || seg.contains('\\') || seg.contains("..") || !seg.ends_with(".ts") {
        return (StatusCode::BAD_REQUEST, "Invalid segment").into_response();
    }
    if let Some(sess) = state.hls_sessions.get(&channel_id) {
        sess.last_access
            .store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        let seg_path = sess.dir.join(&seg);
        if let Ok(bytes) = tokio::fs::read(&seg_path).await {
            return (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "video/mp2t"),
                    (header::CACHE_CONTROL, "no-cache"),
                ],
                bytes,
            )
                .into_response();
        }
    }
    (StatusCode::NOT_FOUND, "Segment not found").into_response()
}

async fn serve_hls_playlist(state: &AppState, channel_id: i64) -> Response {
    let now = chrono::Utc::now().timestamp();
    if let Some(sess) = state.hls_sessions.get(&channel_id) {
        sess.last_access.store(now, Ordering::Relaxed);
        let m3u8_path = sess.dir.join("index.m3u8");
        if let Ok(txt) = tokio::fs::read_to_string(&m3u8_path).await {
            return (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                    (header::CACHE_CONTROL, "no-cache, no-store"),
                ],
                txt,
            )
                .into_response();
        }
    }

    let targets = resolve_channel_streams(state, channel_id).await;
    let first = match targets.into_iter().next() {
        Some(t) => t,
        None => return (StatusCode::NOT_FOUND, "No streams configured for channel").into_response(),
    };

    let hls_dir = PathBuf::from(format!("/tmp/dispatcharr-hls/{channel_id}"));
    let _ = tokio::fs::remove_dir_all(&hls_dir).await;
    if tokio::fs::create_dir_all(&hls_dir).await.is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Failed to create HLS dir").into_response();
    }

    let m3u8_out = hls_dir.join("index.m3u8");
    let seg_pattern = hls_dir.join("seg_%05d.ts");
    let last_access = Arc::new(AtomicI64::new(now));

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "warning",
        "-i",
        &first.url,
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-tune",
        "zerolatency",
        "-c:a",
        "aac",
        "-ac",
        "2",
        "-b:a",
        "128k",
        "-f",
        "hls",
        "-hls_time",
        "3",
        "-hls_list_size",
        "6",
        "-hls_flags",
        "delete_segments+append_list",
        "-hls_segment_filename",
        &seg_pattern.to_string_lossy(),
        &m3u8_out.to_string_lossy(),
    ])
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to start ffmpeg: {e}"),
            )
                .into_response()
        }
    };

    state.hls_sessions.insert(
        channel_id,
        HlsSession {
            dir: hls_dir.clone(),
            last_access: last_access.clone(),
        },
    );

    // Reap idle HLS FFmpeg process after 35s of inactivity
    let st_reap = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            if let Ok(Some(_)) = child.try_wait() {
                break;
            }
            let idle = chrono::Utc::now().timestamp() - last_access.load(Ordering::Relaxed);
            if idle > 35 {
                let _ = child.kill().await;
                break;
            }
        }
        st_reap.hls_sessions.remove(&channel_id);
        let _ = tokio::fs::remove_dir_all(&hls_dir).await;
    });

    // Wait briefly (up to 8s) for FFmpeg to emit the first index.m3u8
    for _ in 0..40 {
        if let Ok(txt) = tokio::fs::read_to_string(&m3u8_out).await {
            if txt.contains(".ts") {
                return (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                        (header::CACHE_CONTROL, "no-cache, no-store"),
                    ],
                    txt,
                )
                    .into_response();
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }

    (StatusCode::GATEWAY_TIMEOUT, "Timed out waiting for HLS playlist").into_response()
}

fn register_viewer(
    state: &AppState,
    client_id: &str,
    channel_id: i64,
    stream_id: i64,
    bytes_sent: Arc<AtomicU64>,
) {
    state.active_viewers.insert(
        client_id.to_string(),
        ActiveViewer {
            client_id: client_id.to_string(),
            channel_id,
            stream_id: Some(stream_id),
            m3u_profile_id: None,
            client_ip: "unknown".to_string(),
            user_agent: "client".to_string(),
            started_at: chrono::Utc::now().timestamp(),
            bytes_sent,
        },
    );
}

pub async fn channel_status(State(state): State<AppState>) -> impl IntoResponse {
    let items: Vec<_> = state
        .active_viewers
        .iter()
        .map(|v| {
            json!({
                "client_id": v.client_id,
                "channel_id": v.channel_id,
                "stream_id": v.stream_id,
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
        "active_hls_sessions": state.hls_sessions.len(),
        "clients": state.active_viewers.iter().map(|v| json!({
            "client_id": v.client_id,
            "channel_id": v.channel_id,
            "bytes_sent": v.bytes_sent.load(Ordering::Relaxed),
        })).collect::<Vec<_>>()
    }))
}

pub async fn stop_channel(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(channel_id): Path<i64>,
) -> impl IntoResponse {
    state.active_viewers.retain(|_, v| v.channel_id != channel_id);
    Json(json!({"status": "stopped", "channel_id": channel_id}))
}

pub async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    let mut rx = state.ws_tx.subscribe();
    while let Ok(msg) = rx.recv().await {
        if let Ok(txt) = serde_json::to_string(&msg) {
            if socket.send(Message::Text(txt.into())).await.is_err() {
                break;
            }
        }
    }
}
