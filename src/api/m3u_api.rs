use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::AuthUser;
use crate::core_logic::{generate_hash_key, parse_m3u_hash_keys, parse_m3u_playlist};
use crate::state::AppState;

pub async fn list_m3u_accounts(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, name, server_url, file_path, server_group_id, max_streams, is_active, created_at, updated_at, status, last_message, user_agent_id, locked, stream_profile_id, account_type, username, custom_properties, refresh_interval, stale_stream_days, priority, active_streams FROM m3u_m3uaccount ORDER BY id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let mut accounts = Vec::with_capacity(rows.len());
    for r in rows {
        let id: i64 = r.get("id");
        let profiles = sqlx::query(
            "SELECT id, name, max_streams, is_active, is_default FROM m3u_m3uaccountprofile WHERE m3u_account_id = ? ORDER BY id",
        )
        .bind(id)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|p| {
            json!({
                "id": p.get::<i64, _>("id"),
                "m3u_account": id,
                "name": p.get::<String, _>("name"),
                "max_streams": p.get::<i64, _>("max_streams"),
                "is_active": p.get::<i64, _>("is_active") != 0,
                "is_default": p.get::<i64, _>("is_default") != 0,
            })
        })
        .collect::<Vec<_>>();

        let custom_raw: String = r.get("custom_properties");
        accounts.push(json!({
            "id": id,
            "name": r.get::<String, _>("name"),
            "server_url": r.get::<Option<String>, _>("server_url"),
            "file_path": r.get::<Option<String>, _>("file_path"),
            "server_group": r.get::<Option<i64>, _>("server_group_id"),
            "max_streams": r.get::<i64, _>("max_streams"),
            "is_active": r.get::<i64, _>("is_active") != 0,
            "created_at": r.get::<String, _>("created_at"),
            "updated_at": r.get::<Option<String>, _>("updated_at"),
            "status": r.get::<String, _>("status"),
            "last_message": r.get::<Option<String>, _>("last_message"),
            "user_agent": r.get::<Option<i64>, _>("user_agent_id"),
            "locked": r.get::<i64, _>("locked") != 0,
            "stream_profile": r.get::<Option<i64>, _>("stream_profile_id"),
            "account_type": r.get::<String, _>("account_type"),
            "username": r.get::<Option<String>, _>("username"),
            "custom_properties": serde_json::from_str::<Value>(&custom_raw).unwrap_or(json!({})),
            "refresh_interval": r.get::<i64, _>("refresh_interval"),
            "stale_stream_days": r.get::<i64, _>("stale_stream_days"),
            "priority": r.get::<i64, _>("priority"),
            "active_streams": r.get::<i64, _>("active_streams"),
            "profiles": profiles,
        }));
    }
    Json(accounts)
}

#[derive(Deserialize)]
pub struct CreateM3UAccount {
    pub name: String,
    pub server_url: Option<String>,
    pub file_path: Option<String>,
    #[serde(default)]
    pub max_streams: i64,
    #[serde(default = "default_true")]
    pub is_active: bool,
    #[serde(default = "default_std")]
    pub account_type: String,
    pub username: Option<String>,
    pub password: Option<String>,
    #[serde(default)]
    pub refresh_interval: i64,
}

fn default_true() -> bool {
    true
}
fn default_std() -> String {
    "STD".to_string()
}

pub async fn create_m3u_account(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(payload): Json<CreateM3UAccount>,
) -> impl IntoResponse {
    match sqlx::query(
        "INSERT INTO m3u_m3uaccount (name, server_url, file_path, max_streams, is_active, account_type, username, password, refresh_interval) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&payload.name)
    .bind(&payload.server_url)
    .bind(&payload.file_path)
    .bind(payload.max_streams)
    .bind(if payload.is_active { 1 } else { 0 })
    .bind(&payload.account_type)
    .bind(&payload.username)
    .bind(&payload.password)
    .bind(payload.refresh_interval)
    .execute(&state.db)
    .await
    {
        Ok(res) => {
            let id = res.last_insert_rowid();
            let _ = sqlx::query(
                "INSERT INTO m3u_m3uaccountprofile (m3u_account_id, name, max_streams, is_active, is_default) VALUES (?, ?, ?, 1, 1)",
            )
            .bind(id)
            .bind(format!("{} Default", payload.name))
            .bind(payload.max_streams)
            .execute(&state.db)
            .await;

            (
                StatusCode::CREATED,
                Json(json!({
                    "id": id,
                    "name": payload.name,
                    "server_url": payload.server_url,
                    "account_type": payload.account_type,
                    "is_active": payload.is_active,
                    "max_streams": payload.max_streams,
                    "status": "idle"
                })),
            )
                .into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct UpdateM3UAccount {
    pub name: Option<String>,
    pub server_url: Option<String>,
    pub file_path: Option<String>,
    pub max_streams: Option<i64>,
    pub is_active: Option<bool>,
    pub account_type: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub refresh_interval: Option<i64>,
}

pub async fn update_m3u_account(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
    Json(p): Json<UpdateM3UAccount>,
) -> impl IntoResponse {
    if let Some(ref name) = p.name {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET name = ? WHERE id = ? AND locked = 0")
            .bind(name).bind(id).execute(&state.db).await;
    }
    if p.server_url.is_some() {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET server_url = ? WHERE id = ?")
            .bind(&p.server_url).bind(id).execute(&state.db).await;
    }
    if p.file_path.is_some() {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET file_path = ? WHERE id = ?")
            .bind(&p.file_path).bind(id).execute(&state.db).await;
    }
    if let Some(ms) = p.max_streams {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET max_streams = ? WHERE id = ?")
            .bind(ms).bind(id).execute(&state.db).await;
    }
    if let Some(active) = p.is_active {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET is_active = ? WHERE id = ?")
            .bind(if active { 1 } else { 0 }).bind(id).execute(&state.db).await;
    }
    if let Some(ref at) = p.account_type {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET account_type = ? WHERE id = ?")
            .bind(at).bind(id).execute(&state.db).await;
    }
    if p.username.is_some() {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET username = ? WHERE id = ?")
            .bind(&p.username).bind(id).execute(&state.db).await;
    }
    if p.password.is_some() {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET password = ? WHERE id = ?")
            .bind(&p.password).bind(id).execute(&state.db).await;
    }
    if let Some(ri) = p.refresh_interval {
        let _ = sqlx::query("UPDATE m3u_m3uaccount SET refresh_interval = ? WHERE id = ?")
            .bind(ri).bind(id).execute(&state.db).await;
    }
    Json(json!({"id": id, "status": "updated"}))
}

pub async fn delete_m3u_account(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let locked: Option<(i64,)> = sqlx::query_as("SELECT locked FROM m3u_m3uaccount WHERE id = ?")
        .bind(id)
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();
    if locked.is_some_and(|x| x.0 != 0) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Cannot modify or delete a locked M3U account"})),
        )
            .into_response();
    }
    let _ = sqlx::query("DELETE FROM m3u_m3uaccount WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn list_server_groups(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name FROM m3u_servergroup ORDER BY id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| json!({"id": r.get::<i64, _>("id"), "name": r.get::<String, _>("name")}))
        .collect();
    Json(items)
}

pub async fn refresh_all_m3u(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let ids: Vec<(i64,)> = sqlx::query_as("SELECT id FROM m3u_m3uaccount WHERE is_active = 1 AND locked = 0")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    for (id,) in ids {
        let st = state.clone();
        tokio::spawn(async move {
            let _ = refresh_single_account_inner(&st, id).await;
        });
    }
    Json(json!({"status": "refresh_started"}))
}

pub async fn refresh_single_m3u(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(account_id): Path<i64>,
) -> impl IntoResponse {
    let st = state.clone();
    tokio::spawn(async move {
        let _ = refresh_single_account_inner(&st, account_id).await;
    });
    Json(json!({"status": "refresh_started", "account_id": account_id}))
}

pub async fn refresh_single_account_inner(state: &AppState, account_id: i64) -> Result<usize, String> {
    let row = sqlx::query(
        "SELECT id, name, server_url, file_path, account_type, username, password, custom_properties FROM m3u_m3uaccount WHERE id = ?",
    )
    .bind(account_id)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| e.to_string())?
    .ok_or_else(|| "Account not found".to_string())?;

    let _ = sqlx::query("UPDATE m3u_m3uaccount SET status = 'fetching' WHERE id = ?")
        .bind(account_id)
        .execute(&state.db)
        .await;

    let account_type: String = row.get("account_type");
    let server_url: Option<String> = row.get("server_url");
    let file_path: Option<String> = row.get("file_path");
    let username: Option<String> = row.get("username");
    let password: Option<String> = row.get("password");

    let playlist_text = if let Some(fp) = file_path.filter(|s| !s.is_empty()) {
        std::fs::read_to_string(&fp).map_err(|e| e.to_string())?
    } else if let Some(url) = server_url.filter(|s| !s.is_empty()) {
        let fetch_url = if account_type == "XC" {
            let base = url.trim_end_matches('/');
            format!(
                "{}/get.php?username={}&password={}&type=m3u_plus&output=ts",
                base,
                username.as_deref().unwrap_or(""),
                password.as_deref().unwrap_or("")
            )
        } else {
            url
        };
        state
            .http
            .get(&fetch_url)
            .send()
            .await
            .map_err(|e| e.to_string())?
            .text()
            .await
            .map_err(|e| e.to_string())?
    } else {
        return Err("No server_url or file_path configured".to_string());
    };

    let _ = sqlx::query("UPDATE m3u_m3uaccount SET status = 'parsing' WHERE id = ?")
        .bind(account_id)
        .execute(&state.db)
        .await;

    let entries = parse_m3u_playlist(&playlist_text);
    let keys = parse_m3u_hash_keys(Some("name,url"), false).unwrap_or_else(|_| vec!["name".into(), "url".into()]);
    let mut imported = 0usize;

    for entry in entries {
        let group_id = if let Some(ref gname) = entry.group {
            let _ = sqlx::query("INSERT OR IGNORE INTO channels_channelgroup (name) VALUES (?)")
                .bind(gname)
                .execute(&state.db)
                .await;
            let g: Option<(i64,)> = sqlx::query_as("SELECT id FROM channels_channelgroup WHERE name = ?")
                .bind(gname)
                .fetch_optional(&state.db)
                .await
                .ok()
                .flatten();
            g.map(|x| x.0)
        } else {
            None
        };

        let hash = generate_hash_key(
            Some(&entry.name),
            Some(&entry.url),
            entry.tvg_id.as_deref(),
            &keys,
            Some(account_id),
            entry.group.as_deref(),
            Some(&account_type),
            None,
        )
        .unwrap_or_else(|_| uuid::Uuid::new_v4().to_string());

        let _ = sqlx::query(
            "INSERT INTO channels_stream (name, url, m3u_account_id, logo_url, tvg_id, channel_group_id, stream_hash, is_catchup, catchup_days)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(stream_hash) DO UPDATE SET name = excluded.name, url = excluded.url, logo_url = excluded.logo_url, tvg_id = excluded.tvg_id, channel_group_id = excluded.channel_group_id, updated_at = datetime('now')",
        )
        .bind(&entry.name)
        .bind(&entry.url)
        .bind(account_id)
        .bind(&entry.logo_url)
        .bind(&entry.tvg_id)
        .bind(group_id)
        .bind(&hash)
        .bind(if entry.is_catchup { 1 } else { 0 })
        .bind(entry.catchup_days.unwrap_or(0))
        .execute(&state.db)
        .await;
        imported += 1;
    }

    let _ = sqlx::query(
        "UPDATE m3u_m3uaccount SET status = 'success', updated_at = datetime('now'), last_message = ? WHERE id = ?",
    )
    .bind(format!("Imported {imported} streams"))
    .bind(account_id)
    .execute(&state.db)
    .await;

    state.emit_ws_event("m3u_refresh_complete", json!({"account_id": account_id, "count": imported}));
    Ok(imported)
}
