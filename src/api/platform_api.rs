use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::AuthUser;
use crate::state::AppState;

// ─── BACKUPS ─────────────────────────────────────────────────────────────────

pub async fn list_backups(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let dir = state.data_dir.join("backups");
    let mut items = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for e in entries.flatten() {
            if let Ok(meta) = e.metadata() {
                if meta.is_file() {
                    items.push(json!({
                        "filename": e.file_name().to_string_lossy(),
                        "size": meta.len(),
                    }));
                }
            }
        }
    }
    Json(items)
}

/// Accept only plain file names inside the backups directory.
pub fn valid_backup_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 200
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

pub async fn create_backup(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let fname = format!("dispatcharr_backup_{ts}.db");
    let dir = state.data_dir.join("backups");
    let _ = std::fs::create_dir_all(&dir);
    let dst = dir.join(&fname);
    // VACUUM INTO writes a transactionally consistent snapshot, including pages
    // still in the WAL file (a plain file copy of the main database misses them).
    match sqlx::query("VACUUM INTO ?")
        .bind(dst.to_string_lossy().to_string())
        .execute(&state.db)
        .await
    {
        Ok(_) => {
            let size = std::fs::metadata(&dst).map(|m| m.len()).unwrap_or(0);
            (StatusCode::CREATED, Json(json!({"filename": fname, "size": size, "status": "completed"}))).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct DownloadQuery {
    pub token: Option<String>,
}

/// Download a backup. Requires the one-time token from `download-token/`
/// (what the web UI uses), or an admin API key / access token.
pub async fn download_backup(
    State(state): State<AppState>,
    Path(filename): Path<String>,
    Query(q): Query<DownloadQuery>,
    headers: axum::http::HeaderMap,
) -> impl IntoResponse {
    if !valid_backup_name(&filename) {
        return (StatusCode::BAD_REQUEST, "Invalid filename").into_response();
    }
    let token_ok = q
        .token
        .as_deref()
        .and_then(|t| state.download_tokens.remove(t))
        .map(|(_, (fname, expires))| fname == filename && std::time::Instant::now() < expires)
        .unwrap_or(false);
    if !token_ok {
        let (mut parts, _) = axum::http::Request::new(()).into_parts();
        parts.headers = headers;
        match crate::auth::authenticate_parts(&parts, &state).await {
            Some(u) if u.is_admin() => {}
            _ => return (StatusCode::UNAUTHORIZED, "Invalid or expired download token").into_response(),
        }
    }
    let path = state.data_dir.join("backups").join(&filename);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{filename}\"")),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "Backup not found").into_response(),
    }
}

pub async fn delete_backup(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(filename): Path<String>,
) -> impl IntoResponse {
    if !valid_backup_name(&filename) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Invalid filename"}))).into_response();
    }
    match std::fs::remove_file(state.data_dir.join("backups").join(&filename)) {
        Ok(_) => (StatusCode::OK, Json(json!({"status": "deleted"}))).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, Json(json!({"error": "Backup not found"}))).into_response(),
    }
}

/// Stage a backup for restore. The swap happens at the next start-up, before
/// the database is opened, so the live connection pool never sees the file change.
pub async fn restore_backup(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(filename): Path<String>,
) -> impl IntoResponse {
    if !valid_backup_name(&filename) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Invalid filename"}))).into_response();
    }
    let src = state.data_dir.join("backups").join(&filename);
    let mut header = [0u8; 16];
    let is_sqlite = std::fs::File::open(&src)
        .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut header))
        .map(|_| &header == b"SQLite format 3\0")
        .unwrap_or(false);
    if !is_sqlite {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Only dispatcharr-rs SQLite backups (.db) can be restored. Upstream .zip backups must be migrated with scripts/migrate_pg_to_sqlite.py."})),
        )
            .into_response();
    }
    let pending = state.data_dir.join(crate::db::PENDING_RESTORE);
    match std::fs::copy(&src, &pending) {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({"status": "staged", "note": "Restart the container to complete the restore. The current database is kept as dispatcharr.db.pre-restore-<time>."})),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn get_backup_schedule(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let row = sqlx::query("SELECT enabled, cron, retain_count FROM backups_schedule WHERE id = 1")
        .fetch_optional(&state.db).await.ok().flatten();
    match row {
        Some(r) => Json(json!({
            "enabled": r.get::<i64, _>("enabled") != 0,
            "cron": r.get::<String, _>("cron"),
            "retain_count": r.get::<i64, _>("retain_count"),
        })),
        None => Json(json!({"enabled": false, "cron": "0 3 * * *", "retain_count": 7})),
    }
}

#[derive(Deserialize)]
pub struct BackupSchedulePayload {
    pub enabled: bool,
    pub cron: String,
    pub retain_count: i64,
}

pub async fn update_backup_schedule(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<BackupSchedulePayload>,
) -> impl IntoResponse {
    let _ = sqlx::query(
        "INSERT INTO backups_schedule (id, enabled, cron, retain_count) VALUES (1, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET enabled = excluded.enabled, cron = excluded.cron, retain_count = excluded.retain_count",
    )
    .bind(if p.enabled { 1 } else { 0 })
    .bind(&p.cron)
    .bind(p.retain_count)
    .execute(&state.db)
    .await;
    Json(json!({"enabled": p.enabled, "cron": p.cron, "retain_count": p.retain_count}))
}

/// Issue a one-time token, valid for 60 seconds, for downloading one backup file.
pub async fn download_token(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(filename): Path<String>,
) -> impl IntoResponse {
    if !valid_backup_name(&filename) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Invalid filename"}))).into_response();
    }
    let now = std::time::Instant::now();
    state.download_tokens.retain(|_, v| v.1 > now);
    let token = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    state.download_tokens.insert(
        token.clone(),
        (filename.clone(), now + std::time::Duration::from_secs(60)),
    );
    Json(json!({"token": token, "filename": filename})).into_response()
}

// ─── CONNECT (WEBHOOKS / INTEGRATIONS) ───────────────────────────────────────

pub async fn list_integrations(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name, integration_type, url, is_active, config FROM connect_integration ORDER BY id")
        .fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| {
        let cfg: String = r.get("config");
        json!({
            "id": r.get::<i64, _>("id"),
            "name": r.get::<String, _>("name"),
            "integration_type": r.get::<String, _>("integration_type"),
            "url": r.get::<String, _>("url"),
            "is_active": r.get::<i64, _>("is_active") != 0,
            "config": serde_json::from_str::<Value>(&cfg).unwrap_or(json!({})),
        })
    }).collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateIntegration {
    pub name: String,
    #[serde(default = "default_webhook")]
    pub integration_type: String,
    pub url: String,
    #[serde(default)]
    pub secret: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
}
fn default_webhook() -> String { "webhook".to_string() }
fn default_true() -> bool { true }

pub async fn create_integration(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateIntegration>,
) -> impl IntoResponse {
    match sqlx::query("INSERT INTO connect_integration (name, integration_type, url, secret, is_active) VALUES (?, ?, ?, ?, ?)")
        .bind(&p.name).bind(&p.integration_type).bind(&p.url).bind(&p.secret).bind(if p.is_active { 1 } else { 0 })
        .execute(&state.db).await
    {
        Ok(res) => (StatusCode::CREATED, Json(json!({"id": res.last_insert_rowid(), "name": p.name, "integration_type": p.integration_type, "url": p.url, "is_active": p.is_active}))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn delete_integration(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM connect_integration WHERE id = ?").bind(id).execute(&state.db).await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn list_subscriptions(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, integration_id, event_type, is_active FROM connect_eventsubscription ORDER BY id")
        .fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| json!({
        "id": r.get::<i64, _>("id"),
        "integration": r.get::<i64, _>("integration_id"),
        "event_type": r.get::<String, _>("event_type"),
        "is_active": r.get::<i64, _>("is_active") != 0,
    })).collect();
    Json(items)
}

pub async fn list_delivery_logs(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, integration_id, event_type, status_code, success, error, created_at FROM connect_deliverylog ORDER BY id DESC LIMIT 100")
        .fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| json!({
        "id": r.get::<i64, _>("id"),
        "integration": r.get::<Option<i64>, _>("integration_id"),
        "event_type": r.get::<String, _>("event_type"),
        "status_code": r.get::<Option<i64>, _>("status_code"),
        "success": r.get::<i64, _>("success") != 0,
        "error": r.get::<Option<String>, _>("error"),
        "created_at": r.get::<String, _>("created_at"),
    })).collect();
    Json(items)
}

// ─── PLUGINS ─────────────────────────────────────────────────────────────────

pub async fn list_plugins(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT key, name, version, description, enabled, settings FROM plugins_plugin ORDER BY key")
        .fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| {
        let s: String = r.get("settings");
        json!({
            "key": r.get::<String, _>("key"),
            "name": r.get::<String, _>("name"),
            "version": r.get::<String, _>("version"),
            "description": r.get::<String, _>("description"),
            "enabled": r.get::<i64, _>("enabled") != 0,
            "settings": serde_json::from_str::<Value>(&s).unwrap_or(json!({})),
        })
    }).collect();
    Json(items)
}

pub async fn list_plugin_repos(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name, url, is_active, last_refreshed FROM plugins_pluginrepo ORDER BY id")
        .fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| json!({
        "id": r.get::<i64, _>("id"),
        "name": r.get::<String, _>("name"),
        "url": r.get::<String, _>("url"),
        "is_active": r.get::<i64, _>("is_active") != 0,
        "last_refreshed": r.get::<Option<String>, _>("last_refreshed"),
    })).collect();
    Json(items)
}

pub async fn available_plugins(_auth: AuthUser) -> impl IntoResponse {
    Json(json!([]))
}

pub async fn plugin_manifest_messages(_auth: AuthUser) -> impl IntoResponse {
    Json(json!([]))
}

// ─── CATCHUP / TIMESHIFT ─────────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct CreateCatchupSession {
    pub channel_id: String,
}

pub async fn create_catchup_session(
    State(state): State<AppState>,
    auth: AuthUser,
    Json(p): Json<CreateCatchupSession>,
) -> impl IntoResponse {
    let sid = uuid::Uuid::new_v4().to_string();
    let _ = sqlx::query("INSERT INTO timeshift_session (session_id, channel_id, user_id) VALUES (?, ?, ?)")
        .bind(&sid).bind(&p.channel_id).bind(auth.id).execute(&state.db).await;
    (StatusCode::CREATED, Json(json!({"session_id": sid, "channel_id": p.channel_id, "position": 0.0})))
}

#[derive(Deserialize)]
pub struct UpdatePosition {
    pub position: f64,
}

pub async fn update_catchup_position(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(session_id): Path<String>,
    Json(p): Json<UpdatePosition>,
) -> impl IntoResponse {
    let _ = sqlx::query("UPDATE timeshift_session SET position = ?, updated_at = datetime('now') WHERE session_id = ?")
        .bind(p.position).bind(&session_id).execute(&state.db).await;
    Json(json!({"session_id": session_id, "position": p.position}))
}

pub async fn delete_catchup_session(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(session_id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM timeshift_session WHERE session_id = ?")
        .bind(&session_id).execute(&state.db).await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn catchup_stats(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM timeshift_session")
        .fetch_one(&state.db).await.unwrap_or((0,));
    Json(json!({"active_sessions": count.0, "sessions": []}))
}

#[cfg(test)]
mod tests {
    use super::valid_backup_name;

    #[test]
    fn backup_names() {
        assert!(valid_backup_name("dispatcharr_backup_20261225_101010.db"));
        assert!(valid_backup_name("dispatcharr-backup-2026.11.04.03.00.00.zip"));
        assert!(!valid_backup_name("../dispatcharr.db"));
        assert!(!valid_backup_name("a/b.db"));
        assert!(!valid_backup_name(".hidden"));
        assert!(!valid_backup_name(""));
        assert!(!valid_backup_name("x%2f..db"));
    }
}
