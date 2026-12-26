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
use crate::state::AppState;

pub async fn version_handler() -> impl IntoResponse {
    Json(json!({
        "version": "0.35.1",
        "runtime": "rust",
        "timestamp": null
    }))
}

pub async fn environment_handler() -> impl IntoResponse {
    Json(json!({
        "DISPATCHARR_ENV": std::env::var("DISPATCHARR_ENV").unwrap_or_else(|_| "aio".to_string()),
        "DISPATCHARR_PORT": std::env::var("DISPATCHARR_PORT").unwrap_or_else(|_| "9191".to_string()),
        "RUST_REWRITE": true
    }))
}

pub async fn list_settings(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT key, value FROM core_coresettings ORDER BY key")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let k: String = r.get("key");
            let v: String = r.get("value");
            let parsed: Value = serde_json::from_str(&v).unwrap_or(Value::String(v));
            json!({"key": k, "value": parsed})
        })
        .collect();
    Json(items)
}

pub async fn get_setting(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(key): Path<String>,
) -> impl IntoResponse {
    match sqlx::query("SELECT key, value FROM core_coresettings WHERE key = ?")
        .bind(&key)
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten()
    {
        Some(r) => {
            let v: String = r.get("value");
            let parsed: Value = serde_json::from_str(&v).unwrap_or(Value::String(v));
            (StatusCode::OK, Json(json!({"key": key, "value": parsed}))).into_response()
        }
        None => (StatusCode::NOT_FOUND, Json(json!({"detail": "Not found"}))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct SettingUpdate {
    pub value: Value,
}

pub async fn update_setting(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(key): Path<String>,
    Json(payload): Json<SettingUpdate>,
) -> impl IntoResponse {
    let serialized = serde_json::to_string(&payload.value).unwrap_or_else(|_| "null".to_string());
    let _ = sqlx::query(
        "INSERT INTO core_coresettings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(&key)
    .bind(&serialized)
    .execute(&state.db)
    .await;
    if key == "network_access" {
        state.invalidate_network_access();
    }
    Json(json!({"key": key, "value": payload.value}))
}

pub async fn list_stream_profiles(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, name, command, parameters, locked, is_active, user_agent_id FROM core_streamprofile ORDER BY id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "command": r.get::<String, _>("command"),
                "parameters": r.get::<String, _>("parameters"),
                "locked": r.get::<i64, _>("locked") != 0,
                "is_active": r.get::<i64, _>("is_active") != 0,
                "user_agent": r.get::<Option<i64>, _>("user_agent_id"),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateStreamProfile {
    pub name: String,
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub parameters: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
    pub user_agent: Option<i64>,
}

fn default_true() -> bool {
    true
}

pub async fn create_stream_profile(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateStreamProfile>,
) -> impl IntoResponse {
    match sqlx::query(
        "INSERT INTO core_streamprofile (name, command, parameters, locked, is_active, user_agent_id) VALUES (?, ?, ?, 0, ?, ?)",
    )
    .bind(&p.name)
    .bind(&p.command)
    .bind(&p.parameters)
    .bind(if p.is_active { 1 } else { 0 })
    .bind(p.user_agent)
    .execute(&state.db)
    .await
    {
        Ok(r) => (
            StatusCode::CREATED,
            Json(json!({
                "id": r.last_insert_rowid(),
                "name": p.name,
                "command": p.command,
                "parameters": p.parameters,
                "locked": false,
                "is_active": p.is_active,
                "user_agent": p.user_agent
            })),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn update_stream_profile(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
    Json(p): Json<CreateStreamProfile>,
) -> impl IntoResponse {
    let locked: Option<(i64,)> = sqlx::query_as("SELECT locked FROM core_streamprofile WHERE id = ?")
        .bind(id).fetch_optional(&state.db).await.ok().flatten();
    if locked.is_some_and(|x| x.0 != 0) {
        let _ = sqlx::query("UPDATE core_streamprofile SET user_agent_id = ? WHERE id = ?")
            .bind(p.user_agent).bind(id).execute(&state.db).await;
    } else {
        let _ = sqlx::query("UPDATE core_streamprofile SET name = ?, command = ?, parameters = ?, is_active = ?, user_agent_id = ? WHERE id = ?")
            .bind(&p.name).bind(&p.command).bind(&p.parameters).bind(if p.is_active { 1 } else { 0 }).bind(p.user_agent).bind(id)
            .execute(&state.db).await;
    }
    Json(json!({"id": id, "name": p.name, "command": p.command, "parameters": p.parameters, "is_active": p.is_active, "user_agent": p.user_agent}))
}

pub async fn delete_stream_profile(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let locked: Option<(i64,)> = sqlx::query_as("SELECT locked FROM core_streamprofile WHERE id = ?")
        .bind(id).fetch_optional(&state.db).await.ok().flatten();
    if locked.is_some_and(|x| x.0 != 0) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Cannot delete a locked profile"}))).into_response();
    }
    let _ = sqlx::query("DELETE FROM core_streamprofile WHERE id = ?").bind(id).execute(&state.db).await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn list_output_profiles(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, name, command, parameters, content_type, locked, is_active FROM core_outputprofile ORDER BY id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "command": r.get::<String, _>("command"),
                "parameters": r.get::<String, _>("parameters"),
                "content_type": r.get::<String, _>("content_type"),
                "locked": r.get::<i64, _>("locked") != 0,
                "is_active": r.get::<i64, _>("is_active") != 0,
            })
        })
        .collect();
    Json(items)
}

pub async fn list_user_agents(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, name, user_agent, description, is_active FROM core_useragent ORDER BY id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "user_agent": r.get::<String, _>("user_agent"),
                "description": r.get::<String, _>("description"),
                "is_active": r.get::<i64, _>("is_active") != 0,
            })
        })
        .collect();
    Json(items)
}

pub async fn list_notifications(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, title, message, level, dismissed, created_at FROM core_systemnotification WHERE dismissed = 0 ORDER BY id DESC",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "title": r.get::<String, _>("title"),
                "message": r.get::<String, _>("message"),
                "level": r.get::<String, _>("level"),
                "dismissed": r.get::<i64, _>("dismissed") != 0,
                "created_at": r.get::<String, _>("created_at"),
            })
        })
        .collect();
    Json(items)
}

pub async fn dismiss_notification(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("UPDATE core_systemnotification SET dismissed = 1 WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await;
    Json(json!({"id": id, "dismissed": true}))
}

pub async fn list_system_events(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, event_type, message, metadata, created_at FROM core_systemevent ORDER BY id DESC LIMIT 100",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let meta_raw: String = r.get("metadata");
            json!({
                "id": r.get::<i64, _>("id"),
                "event_type": r.get::<String, _>("event_type"),
                "message": r.get::<String, _>("message"),
                "metadata": serde_json::from_str::<Value>(&meta_raw).unwrap_or(json!({})),
                "created_at": r.get::<String, _>("created_at"),
            })
        })
        .collect();
    Json(items)
}

pub async fn list_timezones(_auth: AuthUser) -> impl IntoResponse {
    Json(json!(["UTC", "America/New_York", "America/Detroit", "America/Chicago", "America/Denver", "America/Los_Angeles", "Europe/London", "Europe/Berlin"]))
}

pub async fn list_log_files(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let logs_dir = state.data_dir.join("logs");
    let mut files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&logs_dir) {
        for e in entries.flatten() {
            if let Ok(meta) = e.metadata() {
                if meta.is_file() {
                    files.push(json!({
                        "name": e.file_name().to_string_lossy(),
                        "size": meta.len()
                    }));
                }
            }
        }
    }
    Json(files)
}

pub async fn get_log_file(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(name): Path<String>,
) -> impl IntoResponse {
    // Allow normal log file names (app.log, app.log.1) but nothing that can leave the logs dir.
    if name.is_empty()
        || name.starts_with('.')
        || name.contains("..")
        || !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return (StatusCode::BAD_REQUEST, "Invalid log file name").into_response();
    }
    let path = state.data_dir.join("logs").join(&name);
    match std::fs::read_to_string(path) {
        Ok(content) => (StatusCode::OK, content).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "Log file not found").into_response(),
    }
}

pub async fn rehash_streams(_auth: AuthUser) -> impl IntoResponse {
    Json(json!({"status": "started"}))
}
