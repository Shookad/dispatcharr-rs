use axum::{extract::State, response::IntoResponse, Json};
use serde_json::{json, Value};
use sqlx::Row;
use std::process::Stdio;
use strsim::jaro_winkler;
use tokio::process::Command;

use crate::auth::AuthUser;
use crate::core_logic::normalize_stream_url;
use crate::state::AppState;

/// Spawn all background workers (replaces Celery workers & Beat).
pub fn spawn_all(state: AppState) {
    let dvr_state = state.clone();
    tokio::spawn(async move {
        dvr_scheduler_loop(dvr_state).await;
    });

    let vod_state = state.clone();
    tokio::spawn(async move {
        // Initial delayed sync check, then every 6 hours
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(6 * 3600));
        loop {
            interval.tick().await;
            let _ = sync_all_xc_vod(&vod_state).await;
        }
    });

    let watch_state = state.clone();
    tokio::spawn(async move {
        // Check upstream Dispatcharr/Dispatcharr releases 30s after startup, then every 24h
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(24 * 3600));
        loop {
            interval.tick().await;
            let _ = check_upstream_release(&watch_state).await;
        }
    });
}

/// Dispatches an event to all active Connect webhook integrations subscribed to `event_type`.
#[allow(dead_code)]
pub async fn dispatch_webhook(state: &AppState, event_type: &str, payload: Value) {
    let rows = sqlx::query(
        "SELECT i.id, i.url, i.secret
         FROM connect_integration i
         INNER JOIN connect_eventsubscription s ON s.integration_id = i.id
         WHERE i.is_active = 1 AND s.is_active = 1 AND s.event_type = ?",
    )
    .bind(event_type)
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let body_str = serde_json::to_string(&json!({
        "event": event_type,
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "data": payload
    }))
    .unwrap_or_else(|_| "{}".to_string());

    for r in rows {
        let integration_id: i64 = r.get("id");
        let url: String = r.get("url");
        let secret: String = r.get("secret");
        let http = state.http.clone();
        let db = state.db.clone();
        let ev = event_type.to_string();
        let body = body_str.clone();

        tokio::spawn(async move {
            let mut req = http
                .post(&url)
                .header("Content-Type", "application/json")
                .body(body.clone());
            if !secret.is_empty() {
                use hmac::{Hmac, Mac};
                use sha2::Sha256;
                if let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) {
                    mac.update(body.as_bytes());
                    let sig = hex::encode(mac.finalize().into_bytes());
                    req = req.header("X-Dispatcharr-Signature", format!("sha256={sig}"));
                }
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status().as_u16() as i64;
                    let ok = if resp.status().is_success() { 1 } else { 0 };
                    let _ = sqlx::query(
                        "INSERT INTO connect_deliverylog (integration_id, event_type, status_code, success, payload) VALUES (?, ?, ?, ?, ?)",
                    )
                    .bind(integration_id).bind(&ev).bind(status).bind(ok).bind(&body)
                    .execute(&db).await;
                }
                Err(e) => {
                    let _ = sqlx::query(
                        "INSERT INTO connect_deliverylog (integration_id, event_type, success, payload, error) VALUES (?, ?, 0, ?, ?)",
                    )
                    .bind(integration_id).bind(&ev).bind(&body).bind(e.to_string())
                    .execute(&db).await;
                }
            }
        });
    }
}

/// Checks for scheduled DVR recordings whose start_time has arrived and records them via FFmpeg.
async fn dvr_scheduler_loop(state: AppState) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
    loop {
        interval.tick().await;
        let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let rows = sqlx::query(
            "SELECT id, channel_id, title, end_time FROM channels_recording
             WHERE status = 'scheduled' AND start_time <= ? AND end_time > ?",
        )
        .bind(&now)
        .bind(&now)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

        for r in rows {
            let rec_id: i64 = r.get("id");
            let channel_id: Option<i64> = r.get("channel_id");
            let title: String = r.get("title");
            let end_time: String = r.get("end_time");

            let Some(cid) = channel_id else {
                let _ = sqlx::query("UPDATE channels_recording SET status = 'failed' WHERE id = ?")
                    .bind(rec_id).execute(&state.db).await;
                continue;
            };

            let stream_row: Option<(Option<String>,)> = sqlx::query_as(
                "SELECT s.url FROM channels_stream s
                 INNER JOIN channels_channelstream cs ON cs.stream_id = s.id
                 WHERE cs.channel_id = ? ORDER BY cs.\"order\", cs.id LIMIT 1",
            )
            .bind(cid)
            .fetch_optional(&state.db)
            .await
            .ok()
            .flatten();

            let Some((Some(raw_url),)) = stream_row else {
                let _ = sqlx::query("UPDATE channels_recording SET status = 'failed' WHERE id = ?")
                    .bind(rec_id).execute(&state.db).await;
                continue;
            };

            let stream_url = normalize_stream_url(&raw_url);
            let rec_dir = state.data_dir.join("recordings").join(format!("rec_{rec_id}"));
            let _ = tokio::fs::create_dir_all(&rec_dir).await;
            let out_file = rec_dir.join("recording.ts");
            let out_path_str = out_file.to_string_lossy().to_string();

            let _ = sqlx::query("UPDATE channels_recording SET status = 'recording', file_path = ? WHERE id = ?")
                .bind(&out_path_str).bind(rec_id).execute(&state.db).await;

            let st = state.clone();
            tokio::spawn(async move {
                let mut child = match Command::new("ffmpeg")
                    .args(["-hide_banner", "-loglevel", "warning", "-i", &stream_url, "-c", "copy", "-f", "mpegts", "-y", &out_path_str])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn()
                {
                    Ok(c) => c,
                    Err(_) => {
                        let _ = sqlx::query("UPDATE channels_recording SET status = 'failed' WHERE id = ?")
                            .bind(rec_id).execute(&st.db).await;
                        return;
                    }
                };

                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    if let Ok(Some(_)) = child.try_wait() {
                        break;
                    }
                    let cur = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
                    if cur >= end_time {
                        let _ = child.kill().await;
                        break;
                    }
                }

                let _ = sqlx::query("UPDATE channels_recording SET status = 'completed' WHERE id = ?")
                    .bind(rec_id).execute(&st.db).await;
                dispatch_webhook(&st, "recording_completed", json!({"recording_id": rec_id, "title": title})).await;
            });
        }
    }
}

/// Sync VOD movies and series from all active Xtream Codes M3U accounts.
pub async fn sync_all_xc_vod(state: &AppState) -> Result<usize, String> {
    let accounts = sqlx::query(
        "SELECT id, server_url, username, password FROM m3u_m3uaccount
         WHERE is_active = 1 AND account_type = 'XC' AND server_url IS NOT NULL AND username IS NOT NULL AND password IS NOT NULL",
    )
    .fetch_all(&state.db)
    .await
    .map_err(|e| e.to_string())?;

    let mut total = 0usize;
    for acc in accounts {
        let acc_id: i64 = acc.get("id");
        let base: String = acc.get("server_url");
        let user: String = acc.get("username");
        let pass: String = acc.get("password");
        let base = base.trim_end_matches('/');

        // Movies
        let movies_url = format!("{base}/player_api.php?username={user}&password={pass}&action=get_vod_streams");
        if let Ok(resp) = state.http.get(&movies_url).send().await {
            if let Ok(list) = resp.json::<Vec<Value>>().await {
                for m in list {
                    let name = m.get("name").and_then(|v| v.as_str()).unwrap_or("Untitled").to_string();
                    let sid = m.get("stream_id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
                    let ext = m.get("container_extension").and_then(|v| v.as_str()).unwrap_or("mp4");
                    let logo = m.get("stream_icon").and_then(|v| v.as_str()).map(str::to_string);
                    let url = format!("{base}/movie/{user}/{pass}/{sid}.{ext}");
                    let _ = sqlx::query(
                        "INSERT INTO vod_movie (name, url, m3u_account_id, stream_id, logo_url) VALUES (?, ?, ?, ?, ?)",
                    )
                    .bind(&name).bind(&url).bind(acc_id).bind(&sid).bind(&logo)
                    .execute(&state.db).await;
                    total += 1;
                }
            }
        }

        // Series
        let series_url = format!("{base}/player_api.php?username={user}&password={pass}&action=get_series");
        if let Ok(resp) = state.http.get(&series_url).send().await {
            if let Ok(list) = resp.json::<Vec<Value>>().await {
                for s in list {
                    let name = s.get("name").and_then(|v| v.as_str()).unwrap_or("Untitled").to_string();
                    let sid = s.get("series_id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
                    let logo = s.get("cover").and_then(|v| v.as_str()).map(str::to_string);
                    let _ = sqlx::query(
                        "INSERT INTO vod_series (name, m3u_account_id, series_id, logo_url) VALUES (?, ?, ?, ?)",
                    )
                    .bind(&name).bind(acc_id).bind(&sid).bind(&logo)
                    .execute(&state.db).await;
                    total += 1;
                }
            }
        }
    }
    Ok(total)
}

/// HTTP handler to trigger manual XC VOD sync.
pub async fn trigger_vod_sync(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let st = state.clone();
    tokio::spawn(async move {
        let _ = sync_all_xc_vod(&st).await;
    });
    Json(json!({"status": "vod_sync_started"}))
}

/// Lightweight CPU-only fuzzy EPG auto-matcher using Jaro-Winkler similarity (replaces PyTorch ML).
pub async fn auto_match_epg(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let channels = sqlx::query("SELECT id, name FROM channels_channel WHERE epg_data_id IS NULL")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let epg_entries = sqlx::query("SELECT id, tvg_id, name FROM epg_epgdata")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

    let epg_vec: Vec<(i64, String, String)> = epg_entries
        .into_iter()
        .map(|r| {
            (
                r.get::<i64, _>("id"),
                r.get::<String, _>("tvg_id"),
                r.get::<String, _>("name").to_lowercase(),
            )
        })
        .collect();

    let mut matched = 0usize;
    for ch in channels {
        let cid: i64 = ch.get("id");
        let cname = ch.get::<String, _>("name").to_lowercase();
        let mut best: Option<(i64, String, f64)> = None;
        for (eid, tid, ename) in &epg_vec {
            let score = jaro_winkler(&cname, ename);
            if score >= 0.88 && best.as_ref().is_none_or(|b| score > b.2) {
                best = Some((*eid, tid.clone(), score));
            }
        }
        if let Some((eid, tid, _)) = best {
            let _ = sqlx::query("UPDATE channels_channel SET epg_data_id = ?, tvg_id = ? WHERE id = ?")
                .bind(eid).bind(&tid).bind(cid).execute(&state.db).await;
            matched += 1;
        }
    }

    Json(json!({"matched": matched}))
}

/// Checks GitHub for newer releases of upstream `Dispatcharr/Dispatcharr`.
pub async fn check_upstream_release(state: &AppState) -> Value {
    let current = env!("CARGO_PKG_VERSION");
    let url = "https://api.github.com/repos/Dispatcharr/Dispatcharr/releases/latest";

    let resp = match state
        .http
        .get(url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            return json!({
                "current": current,
                "update_available": false,
                "error": format!("GitHub API returned {}", r.status())
            });
        }
        Err(e) => {
            return json!({
                "current": current,
                "update_available": false,
                "error": e.to_string()
            });
        }
    };

    let body: Value = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            return json!({
                "current": current,
                "update_available": false,
                "error": e.to_string()
            });
        }
    };

    let raw_tag = body
        .get("tag_name")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let latest = raw_tag.trim_start_matches('v');
    let html_url = body
        .get("html_url")
        .and_then(|v| v.as_str())
        .unwrap_or("https://github.com/Dispatcharr/Dispatcharr/releases");
    let update_available = !latest.is_empty() && latest != current;

    if update_available {
        let title = format!("Upstream Dispatcharr update available: v{latest}");
        let exists: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM core_systemnotification WHERE title = ?",
        )
        .bind(&title)
        .fetch_one(&state.db)
        .await
        .unwrap_or((0,));

        if exists.0 == 0 {
            let msg = format!(
                "Running dispatcharr-rs v{current}. Upstream Dispatcharr v{latest} is out: {html_url}"
            );
            let _ = sqlx::query(
                "INSERT INTO core_systemnotification (title, message, level) VALUES (?, ?, 'info')",
            )
            .bind(&title)
            .bind(&msg)
            .execute(&state.db)
            .await;

            tracing::info!("{title} ({html_url})");
            state.emit_ws_event(
                "upstream_update_available",
                json!({"current": current, "latest": latest, "url": html_url}),
            );
            dispatch_webhook(
                state,
                "upstream_update_available",
                json!({"current": current, "latest": latest, "url": html_url}),
            )
            .await;
        }
    }

    json!({
        "current": current,
        "latest": latest,
        "update_available": update_available,
        "url": html_url
    })
}

/// HTTP endpoint: `GET /api/core/upstream-update/`
pub async fn upstream_update_handler(State(state): State<AppState>) -> impl IntoResponse {
    Json(check_upstream_release(&state).await)
}
