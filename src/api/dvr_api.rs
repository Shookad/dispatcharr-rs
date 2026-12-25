use axum::{
    extract::{Path, State},
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::AuthUser;
use crate::state::AppState;

pub async fn list_recordings(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, channel_id, title, start_time, end_time, status, file_path, custom_properties FROM channels_recording ORDER BY id DESC",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let cp: String = r.get("custom_properties");
            json!({
                "id": r.get::<i64, _>("id"),
                "channel_id": r.get::<Option<i64>, _>("channel_id"),
                "title": r.get::<String, _>("title"),
                "start_time": r.get::<String, _>("start_time"),
                "end_time": r.get::<String, _>("end_time"),
                "status": r.get::<String, _>("status"),
                "file_path": r.get::<Option<String>, _>("file_path"),
                "custom_properties": serde_json::from_str::<Value>(&cp).unwrap_or(json!({})),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateRecording {
    pub channel_id: Option<i64>,
    #[serde(default)]
    pub title: String,
    pub start_time: String,
    pub end_time: String,
}

pub async fn create_recording(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateRecording>,
) -> impl IntoResponse {
    match sqlx::query(
        "INSERT INTO channels_recording (channel_id, title, start_time, end_time, status) VALUES (?, ?, ?, ?, 'scheduled')",
    )
    .bind(p.channel_id)
    .bind(&p.title)
    .bind(&p.start_time)
    .bind(&p.end_time)
    .execute(&state.db)
    .await
    {
        Ok(res) => (
            StatusCode::CREATED,
            Json(json!({
                "id": res.last_insert_rowid(),
                "channel_id": p.channel_id,
                "title": p.title,
                "start_time": p.start_time,
                "end_time": p.end_time,
                "status": "scheduled"
            })),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn delete_recording(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM channels_recording WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn bulk_delete_upcoming(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM channels_recording WHERE status = 'scheduled'")
        .execute(&state.db)
        .await;
    Json(json!({"status": "deleted"}))
}

pub async fn serve_recording_hls(
    State(state): State<AppState>,
    Path((id, seg_path)): Path<(i64, String)>,
) -> impl IntoResponse {
    if seg_path.contains("..") || seg_path.contains('/') || seg_path.contains('\\') {
        return (StatusCode::BAD_REQUEST, "Invalid path").into_response();
    }
    let full = state.data_dir.join("recordings").join(format!("rec_{id}")).join(&seg_path);
    match tokio::fs::read(&full).await {
        Ok(bytes) => {
            let ct = if seg_path.ends_with(".m3u8") {
                "application/vnd.apple.mpegurl"
            } else {
                "video/mp2t"
            };
            (StatusCode::OK, [(header::CONTENT_TYPE, ct)], bytes).into_response()
        }
        Err(_) => (StatusCode::NOT_FOUND, "Recording segment not found").into_response(),
    }
}

pub async fn list_recurring_rules(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, channel_id, name, start_time, end_time, days_of_week, enabled FROM channels_recurringrecordingrule ORDER BY id DESC",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let dow: String = r.get("days_of_week");
            json!({
                "id": r.get::<i64, _>("id"),
                "channel_id": r.get::<Option<i64>, _>("channel_id"),
                "name": r.get::<String, _>("name"),
                "start_time": r.get::<String, _>("start_time"),
                "end_time": r.get::<String, _>("end_time"),
                "days_of_week": serde_json::from_str::<Value>(&dow).unwrap_or(json!([])),
                "enabled": r.get::<i64, _>("enabled") != 0,
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateRecurringRule {
    pub channel_id: Option<i64>,
    pub name: String,
    #[serde(default)]
    pub start_time: String,
    #[serde(default)]
    pub end_time: String,
    #[serde(default)]
    pub days_of_week: Value,
    #[serde(default = "default_true")]
    pub enabled: bool,
}
fn default_true() -> bool {
    true
}

pub async fn create_recurring_rule(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateRecurringRule>,
) -> impl IntoResponse {
    let dow = serde_json::to_string(&p.days_of_week).unwrap_or_else(|_| "[]".to_string());
    match sqlx::query(
        "INSERT INTO channels_recurringrecordingrule (channel_id, name, start_time, end_time, days_of_week, enabled) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(p.channel_id)
    .bind(&p.name)
    .bind(&p.start_time)
    .bind(&p.end_time)
    .bind(&dow)
    .bind(if p.enabled { 1 } else { 0 })
    .execute(&state.db)
    .await
    {
        Ok(res) => (StatusCode::CREATED, Json(json!({"id": res.last_insert_rowid(), "name": p.name, "enabled": p.enabled}))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn list_series_rules(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, title_pattern, channel_id, enabled, keep_count FROM channels_seriesrule ORDER BY id DESC")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "title_pattern": r.get::<String, _>("title_pattern"),
                "channel_id": r.get::<Option<i64>, _>("channel_id"),
                "enabled": r.get::<i64, _>("enabled") != 0,
                "keep_count": r.get::<i64, _>("keep_count"),
            })
        })
        .collect();
    Json(items)
}

pub async fn series_rules_preview(_auth: AuthUser) -> impl IntoResponse {
    Json(json!({"matches": []}))
}

pub async fn series_rules_evaluate(_auth: AuthUser) -> impl IntoResponse {
    Json(json!({"scheduled": 0}))
}

pub async fn comskip_config(_auth: AuthUser) -> impl IntoResponse {
    Json(json!({"enabled": false, "ini": ""}))
}
