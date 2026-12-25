use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use flate2::read::GzDecoder;
use quick_xml::events::Event;
use quick_xml::Reader;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use std::io::Read;

use crate::auth::AuthUser;
use crate::state::AppState;

pub async fn list_epg_sources(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, name, source_type, url, file_path, is_active, status, last_message, updated_at, refresh_interval, priority FROM epg_epgsource ORDER BY priority DESC, id",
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
                "source_type": r.get::<String, _>("source_type"),
                "url": r.get::<Option<String>, _>("url"),
                "file_path": r.get::<Option<String>, _>("file_path"),
                "is_active": r.get::<i64, _>("is_active") != 0,
                "status": r.get::<String, _>("status"),
                "last_message": r.get::<Option<String>, _>("last_message"),
                "updated_at": r.get::<Option<String>, _>("updated_at"),
                "refresh_interval": r.get::<i64, _>("refresh_interval"),
                "priority": r.get::<i64, _>("priority"),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateEpgSource {
    pub name: String,
    #[serde(default = "default_xmltv")]
    pub source_type: String,
    pub url: Option<String>,
    pub file_path: Option<String>,
    #[serde(default = "default_true")]
    pub is_active: bool,
    #[serde(default)]
    pub refresh_interval: i64,
    #[serde(default)]
    pub priority: i64,
}
fn default_xmltv() -> String {
    "xmltv".to_string()
}
fn default_true() -> bool {
    true
}

pub async fn create_epg_source(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateEpgSource>,
) -> impl IntoResponse {
    match sqlx::query(
        "INSERT INTO epg_epgsource (name, source_type, url, file_path, is_active, refresh_interval, priority) VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&p.name)
    .bind(&p.source_type)
    .bind(&p.url)
    .bind(&p.file_path)
    .bind(if p.is_active { 1 } else { 0 })
    .bind(p.refresh_interval)
    .bind(p.priority)
    .execute(&state.db)
    .await
    {
        Ok(res) => (
            StatusCode::CREATED,
            Json(json!({
                "id": res.last_insert_rowid(),
                "name": p.name,
                "source_type": p.source_type,
                "url": p.url,
                "is_active": p.is_active,
                "status": "idle"
            })),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn delete_epg_source(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM epg_epgsource WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn list_epg_data(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, epg_source_id, tvg_id, name, icon_url FROM epg_epgdata ORDER BY name LIMIT 2000")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "epg_source": r.get::<i64, _>("epg_source_id"),
                "tvg_id": r.get::<String, _>("tvg_id"),
                "name": r.get::<String, _>("name"),
                "icon_url": r.get::<Option<String>, _>("icon_url"),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct EpgQuery {
    pub start: Option<String>,
    pub end: Option<String>,
}

pub async fn epg_grid(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<EpgQuery>,
) -> impl IntoResponse {
    let rows = if let (Some(ref start), Some(ref end)) = (&q.start, &q.end) {
        sqlx::query(
            "SELECT p.id, p.epg_id, p.start_time, p.end_time, p.title, p.sub_title, p.description, p.category
             FROM epg_programdata p
             WHERE p.end_time >= ? AND p.start_time <= ?
             ORDER BY p.start_time LIMIT 2000",
        )
        .bind(start)
        .bind(end)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default()
    } else {
        sqlx::query(
            "SELECT p.id, p.epg_id, p.start_time, p.end_time, p.title, p.sub_title, p.description, p.category
             FROM epg_programdata p
             ORDER BY p.start_time LIMIT 1000",
        )
        .fetch_all(&state.db)
        .await
        .unwrap_or_default()
    };

    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "epg_id": r.get::<i64, _>("epg_id"),
                "start_time": r.get::<String, _>("start_time"),
                "end_time": r.get::<String, _>("end_time"),
                "title": r.get::<String, _>("title"),
                "sub_title": r.get::<String, _>("sub_title"),
                "description": r.get::<String, _>("description"),
                "category": r.get::<String, _>("category"),
            })
        })
        .collect();
    Json(json!({"data": items}))
}

pub async fn current_programs(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let rows = sqlx::query(
        "SELECT id, epg_id, start_time, end_time, title, sub_title, description FROM epg_programdata WHERE start_time <= ? AND end_time >= ? LIMIT 500",
    )
    .bind(&now)
    .bind(&now)
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "epg_id": r.get::<i64, _>("epg_id"),
                "start_time": r.get::<String, _>("start_time"),
                "end_time": r.get::<String, _>("end_time"),
                "title": r.get::<String, _>("title"),
                "sub_title": r.get::<String, _>("sub_title"),
                "description": r.get::<String, _>("description"),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct ImportEpgPayload {
    pub id: Option<i64>,
}

pub async fn import_epg(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(payload): Json<Option<ImportEpgPayload>>,
) -> impl IntoResponse {
    let target_id = payload.and_then(|p| p.id);
    let ids: Vec<(i64,)> = if let Some(id) = target_id {
        vec![(id,)]
    } else {
        sqlx::query_as("SELECT id FROM epg_epgsource WHERE is_active = 1")
            .fetch_all(&state.db)
            .await
            .unwrap_or_default()
    };

    for (id,) in ids {
        let st = state.clone();
        tokio::spawn(async move {
            let _ = import_epg_source(&st, id).await;
        });
    }
    Json(json!({"status": "import_started"}))
}

pub async fn import_epg_source(state: &AppState, source_id: i64) -> Result<usize, String> {
    let row = sqlx::query("SELECT url, file_path FROM epg_epgsource WHERE id = ?")
        .bind(source_id)
        .fetch_optional(&state.db)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "EPG source not found".to_string())?;

    let _ = sqlx::query("UPDATE epg_epgsource SET status = 'fetching' WHERE id = ?")
        .bind(source_id)
        .execute(&state.db)
        .await;

    let url: Option<String> = row.get("url");
    let file_path: Option<String> = row.get("file_path");

    let raw_bytes = if let Some(fp) = file_path.filter(|s| !s.is_empty()) {
        std::fs::read(&fp).map_err(|e| e.to_string())?
    } else if let Some(u) = url.filter(|s| !s.is_empty()) {
        state
            .http
            .get(&u)
            .send()
            .await
            .map_err(|e| e.to_string())?
            .bytes()
            .await
            .map_err(|e| e.to_string())?
            .to_vec()
    } else {
        return Err("No URL or file_path".to_string());
    };

    // Decompress gzip if magic bytes match 0x1f, 0x8b
    let xml_text = if raw_bytes.starts_with(&[0x1f, 0x8b]) {
        let mut dec = GzDecoder::new(&raw_bytes[..]);
        let mut s = String::new();
        dec.read_to_string(&mut s).map_err(|e| e.to_string())?;
        s
    } else {
        String::from_utf8_lossy(&raw_bytes).into_owned()
    };

    let mut reader = Reader::from_str(&xml_text);
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();
    let mut in_channel: Option<String> = None;
    let mut ch_name = String::new();
    let mut ch_icon: Option<String> = None;

    let mut in_prog: Option<(String, String, String)> = None;
    let mut prog_title = String::new();
    let mut prog_desc = String::new();
    let mut current_tag = String::new();
    let mut count = 0usize;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(ref e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                current_tag = name.clone();
                if name == "channel" {
                    let id = attr_val(e, b"id").unwrap_or_default();
                    in_channel = Some(id);
                    ch_name.clear();
                    ch_icon = None;
                } else if name == "programme" {
                    let ch = attr_val(e, b"channel").unwrap_or_default();
                    let start = attr_val(e, b"start").unwrap_or_default();
                    let stop = attr_val(e, b"stop").unwrap_or_default();
                    in_prog = Some((ch, start, stop));
                    prog_title.clear();
                    prog_desc.clear();
                } else if name == "icon" && in_channel.is_some() {
                    ch_icon = attr_val(e, b"src");
                }
            }
            Ok(Event::Empty(ref e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name == "icon" && in_channel.is_some() {
                    ch_icon = attr_val(e, b"src");
                }
            }
            Ok(Event::Text(e)) => {
                let txt = String::from_utf8_lossy(e.as_ref()).into_owned();
                if in_channel.is_some() && current_tag == "display-name" && ch_name.is_empty() {
                    ch_name = txt;
                } else if in_prog.is_some() {
                    if current_tag == "title" && prog_title.is_empty() {
                        prog_title = txt;
                    } else if current_tag == "desc" && prog_desc.is_empty() {
                        prog_desc = txt;
                    }
                }
            }
            Ok(Event::End(ref e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name == "channel" {
                    if let Some(tvg_id) = in_channel.take() {
                        if !tvg_id.is_empty() {
                            let _ = sqlx::query(
                                "INSERT INTO epg_epgdata (epg_source_id, tvg_id, name, icon_url) VALUES (?, ?, ?, ?)
                                 ON CONFLICT(epg_source_id, tvg_id) DO UPDATE SET name = excluded.name, icon_url = COALESCE(excluded.icon_url, epg_epgdata.icon_url)",
                            )
                            .bind(source_id)
                            .bind(&tvg_id)
                            .bind(&ch_name)
                            .bind(&ch_icon)
                            .execute(&state.db)
                            .await;
                        }
                    }
                } else if name == "programme" {
                    if let Some((tvg_id, start, stop)) = in_prog.take() {
                        if let Ok(Some((epg_id,))) = sqlx::query_as::<_, (i64,)>(
                            "SELECT id FROM epg_epgdata WHERE epg_source_id = ? AND tvg_id = ?",
                        )
                        .bind(source_id)
                        .bind(&tvg_id)
                        .fetch_optional(&state.db)
                        .await
                        {
                            let _ = sqlx::query(
                                "INSERT INTO epg_programdata (epg_id, start_time, end_time, title, description) VALUES (?, ?, ?, ?, ?)",
                            )
                            .bind(epg_id)
                            .bind(&start)
                            .bind(&stop)
                            .bind(&prog_title)
                            .bind(&prog_desc)
                            .execute(&state.db)
                            .await;
                            count += 1;
                        }
                    }
                }
                current_tag.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(e.to_string()),
            _ => {}
        }
        buf.clear();
    }

    let _ = sqlx::query(
        "UPDATE epg_epgsource SET status = 'success', updated_at = datetime('now'), last_message = ? WHERE id = ?",
    )
    .bind(format!("Imported {count} programmes"))
    .bind(source_id)
    .execute(&state.db)
    .await;

    Ok(count)
}

fn attr_val(e: &quick_xml::events::BytesStart<'_>, key: &[u8]) -> Option<String> {
    e.attributes()
        .flatten()
        .find(|a| a.key.as_ref() == key)
        .map(|a| String::from_utf8_lossy(&a.value).into_owned())
}
