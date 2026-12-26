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

#[derive(Deserialize)]
pub struct PaginationQuery {
    pub page: Option<i64>,
    pub page_size: Option<i64>,
    pub search: Option<String>,
    pub no_pagination: Option<String>,
    /// Comma-separated group names or IDs (the web UI sends names).
    pub channel_group: Option<String>,
    /// Comma-separated M3U account IDs.
    pub m3u_account: Option<String>,
}

/// Append `WHERE` filters for the stream list (search, group, M3U account).
fn push_stream_filters(qb: &mut sqlx::QueryBuilder<'_, sqlx::Sqlite>, q: &PaginationQuery) {
    qb.push(" WHERE 1=1");
    if let Some(search) = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        qb.push(" AND name LIKE ").push_bind(format!("%{search}%"));
    }
    if let Some(groups) = q.channel_group.as_deref().filter(|s| !s.trim().is_empty()) {
        let items: Vec<&str> = groups.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        let (ids, names): (Vec<&str>, Vec<&str>) = items.iter().partition(|s| s.parse::<i64>().is_ok());
        qb.push(" AND (0");
        if !ids.is_empty() {
            qb.push(" OR channel_group_id IN (");
            let mut sep = qb.separated(", ");
            for id in &ids {
                sep.push_bind(id.parse::<i64>().unwrap_or(-1));
            }
            qb.push(")");
        }
        if !names.is_empty() {
            qb.push(" OR channel_group_id IN (SELECT id FROM channels_channelgroup WHERE name IN (");
            let mut sep = qb.separated(", ");
            for n in &names {
                sep.push_bind(n.to_string());
            }
            qb.push("))");
        }
        qb.push(")");
    }
    if let Some(accts) = q.m3u_account.as_deref() {
        let ids: Vec<i64> = accts.split(',').filter_map(|s| s.trim().parse().ok()).collect();
        if !ids.is_empty() {
            qb.push(" AND m3u_account_id IN (");
            let mut sep = qb.separated(", ");
            for id in ids {
                sep.push_bind(id);
            }
            qb.push(")");
        }
    }
}

fn paginated_response(
    count: i64,
    page: i64,
    page_size: i64,
    results: Vec<Value>,
) -> Value {
    let total_pages = if page_size > 0 {
        (count + page_size - 1) / page_size
    } else {
        1
    };
    let next = if page < total_pages {
        Some(format!("?page={}&page_size={}", page + 1, page_size))
    } else {
        None
    };
    let previous = if page > 1 {
        Some(format!("?page={}&page_size={}", page - 1, page_size))
    } else {
        None
    };
    json!({
        "count": count,
        "next": next,
        "previous": previous,
        "results": results
    })
}

pub async fn list_channels(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<PaginationQuery>,
) -> impl IntoResponse {
    let use_pagination = q.page.is_some() || q.page_size.is_some();
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 10000);
    let offset = (page - 1) * page_size;

    let search_like = q
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    let total: (i64,) = if let Some(ref like) = search_like {
        sqlx::query_as("SELECT COUNT(*) FROM channels_channel WHERE name LIKE ?")
            .bind(like)
            .fetch_one(&state.db)
            .await
            .unwrap_or((0,))
    } else {
        sqlx::query_as("SELECT COUNT(*) FROM channels_channel")
            .fetch_one(&state.db)
            .await
            .unwrap_or((0,))
    };

    let rows = if let Some(ref like) = search_like {
        sqlx::query(
            "SELECT id, uuid, channel_number, name, channel_group_id, logo_id, tvg_id, epg_data_id, stream_profile_id, user_level, auto_created, custom_properties
             FROM channels_channel WHERE name LIKE ? ORDER BY channel_number, id LIMIT ? OFFSET ?",
        )
        .bind(like)
        .bind(if use_pagination { page_size } else { 50000 })
        .bind(if use_pagination { offset } else { 0 })
        .fetch_all(&state.db)
        .await
        .unwrap_or_default()
    } else {
        sqlx::query(
            "SELECT id, uuid, channel_number, name, channel_group_id, logo_id, tvg_id, epg_data_id, stream_profile_id, user_level, auto_created, custom_properties
             FROM channels_channel ORDER BY channel_number, id LIMIT ? OFFSET ?",
        )
        .bind(if use_pagination { page_size } else { 50000 })
        .bind(if use_pagination { offset } else { 0 })
        .fetch_all(&state.db)
        .await
        .unwrap_or_default()
    };

    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let cid: i64 = r.get("id");
        let stream_ids: Vec<(i64,)> = sqlx::query_as(
            "SELECT stream_id FROM channels_channelstream WHERE channel_id = ? ORDER BY \"order\", id",
        )
        .bind(cid)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

        let custom_raw: String = r.get("custom_properties");
        items.push(json!({
            "id": cid,
            "uuid": r.get::<String, _>("uuid"),
            "channel_number": r.get::<Option<f64>, _>("channel_number"),
            "name": r.get::<String, _>("name"),
            "channel_group_id": r.get::<Option<i64>, _>("channel_group_id"),
            "logo_id": r.get::<Option<i64>, _>("logo_id"),
            "tvg_id": r.get::<Option<String>, _>("tvg_id"),
            "epg_data_id": r.get::<Option<i64>, _>("epg_data_id"),
            "stream_profile_id": r.get::<Option<i64>, _>("stream_profile_id"),
            "user_level": r.get::<i64, _>("user_level"),
            "auto_created": r.get::<i64, _>("auto_created") != 0,
            "streams": stream_ids.into_iter().map(|x| x.0).collect::<Vec<_>>(),
            "custom_properties": serde_json::from_str::<Value>(&custom_raw).unwrap_or(json!({})),
        }));
    }

    if use_pagination {
        Json(paginated_response(total.0, page, page_size, items)).into_response()
    } else {
        Json(items).into_response()
    }
}

pub async fn get_channel(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match sqlx::query(
        "SELECT id, uuid, channel_number, name, channel_group_id, logo_id, tvg_id, epg_data_id, stream_profile_id, user_level, auto_created, custom_properties FROM channels_channel WHERE id = ?",
    )
    .bind(id)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten()
    {
        Some(r) => {
            let stream_ids: Vec<(i64,)> = sqlx::query_as(
                "SELECT stream_id FROM channels_channelstream WHERE channel_id = ? ORDER BY \"order\", id",
            )
            .bind(id)
            .fetch_all(&state.db)
            .await
            .unwrap_or_default();
            let custom_raw: String = r.get("custom_properties");
            (
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "uuid": r.get::<String, _>("uuid"),
                    "channel_number": r.get::<Option<f64>, _>("channel_number"),
                    "name": r.get::<String, _>("name"),
                    "channel_group_id": r.get::<Option<i64>, _>("channel_group_id"),
                    "logo_id": r.get::<Option<i64>, _>("logo_id"),
                    "tvg_id": r.get::<Option<String>, _>("tvg_id"),
                    "epg_data_id": r.get::<Option<i64>, _>("epg_data_id"),
                    "stream_profile_id": r.get::<Option<i64>, _>("stream_profile_id"),
                    "user_level": r.get::<i64, _>("user_level"),
                    "auto_created": r.get::<i64, _>("auto_created") != 0,
                    "streams": stream_ids.into_iter().map(|x| x.0).collect::<Vec<_>>(),
                    "custom_properties": serde_json::from_str::<Value>(&custom_raw).unwrap_or(json!({})),
                })),
            )
                .into_response()
        }
        None => (StatusCode::NOT_FOUND, Json(json!({"detail": "Not found."}))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct CreateChannel {
    pub name: String,
    pub channel_number: Option<f64>,
    pub channel_group_id: Option<i64>,
    pub logo_id: Option<i64>,
    pub tvg_id: Option<String>,
    pub epg_data_id: Option<i64>,
    pub stream_profile_id: Option<i64>,
    #[serde(default)]
    pub streams: Vec<i64>,
}

pub async fn create_channel(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateChannel>,
) -> impl IntoResponse {
    let ch_uuid = uuid::Uuid::new_v4().to_string();
    match sqlx::query(
        "INSERT INTO channels_channel (uuid, channel_number, name, channel_group_id, logo_id, tvg_id, epg_data_id, stream_profile_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&ch_uuid)
    .bind(p.channel_number)
    .bind(&p.name)
    .bind(p.channel_group_id)
    .bind(p.logo_id)
    .bind(&p.tvg_id)
    .bind(p.epg_data_id)
    .bind(p.stream_profile_id)
    .execute(&state.db)
    .await
    {
        Ok(res) => {
            let cid = res.last_insert_rowid();
            for (idx, sid) in p.streams.iter().enumerate() {
                let _ = sqlx::query(
                    "INSERT OR IGNORE INTO channels_channelstream (channel_id, stream_id, \"order\") VALUES (?, ?, ?)",
                )
                .bind(cid)
                .bind(sid)
                .bind(idx as i64)
                .execute(&state.db)
                .await;
            }
            (
                StatusCode::CREATED,
                Json(json!({
                    "id": cid,
                    "uuid": ch_uuid,
                    "name": p.name,
                    "channel_number": p.channel_number,
                    "channel_group_id": p.channel_group_id,
                    "logo_id": p.logo_id,
                    "tvg_id": p.tvg_id,
                    "epg_data_id": p.epg_data_id,
                    "stream_profile_id": p.stream_profile_id,
                    "streams": p.streams
                })),
            )
                .into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct UpdateChannel {
    pub name: Option<String>,
    pub channel_number: Option<f64>,
    pub channel_group_id: Option<i64>,
    pub logo_id: Option<i64>,
    pub tvg_id: Option<String>,
    pub epg_data_id: Option<i64>,
    pub stream_profile_id: Option<i64>,
    pub streams: Option<Vec<i64>>,
}

pub async fn update_channel(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(id): Path<i64>,
    Json(p): Json<UpdateChannel>,
) -> impl IntoResponse {
    if let Some(ref name) = p.name {
        let _ = sqlx::query("UPDATE channels_channel SET name = ? WHERE id = ?")
            .bind(name).bind(id).execute(&state.db).await;
    }
    if p.channel_number.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET channel_number = ? WHERE id = ?")
            .bind(p.channel_number).bind(id).execute(&state.db).await;
    }
    if p.channel_group_id.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET channel_group_id = ? WHERE id = ?")
            .bind(p.channel_group_id).bind(id).execute(&state.db).await;
    }
    if p.logo_id.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET logo_id = ? WHERE id = ?")
            .bind(p.logo_id).bind(id).execute(&state.db).await;
    }
    if p.tvg_id.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET tvg_id = ? WHERE id = ?")
            .bind(&p.tvg_id).bind(id).execute(&state.db).await;
    }
    if p.epg_data_id.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET epg_data_id = ? WHERE id = ?")
            .bind(p.epg_data_id).bind(id).execute(&state.db).await;
    }
    if p.stream_profile_id.is_some() {
        let _ = sqlx::query("UPDATE channels_channel SET stream_profile_id = ? WHERE id = ?")
            .bind(p.stream_profile_id).bind(id).execute(&state.db).await;
    }
    if let Some(ref streams) = p.streams {
        let _ = sqlx::query("DELETE FROM channels_channelstream WHERE channel_id = ?")
            .bind(id).execute(&state.db).await;
        for (idx, sid) in streams.iter().enumerate() {
            let _ = sqlx::query(
                "INSERT OR IGNORE INTO channels_channelstream (channel_id, stream_id, \"order\") VALUES (?, ?, ?)",
            )
            .bind(id).bind(sid).bind(idx as i64).execute(&state.db).await;
        }
    }
    get_channel(State(state), auth, Path(id)).await
}

pub async fn delete_channel(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM channels_channel WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn get_channel_streams(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(channel_id): Path<i64>,
) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT s.id, s.name, s.url, s.m3u_account_id, s.logo_url, s.tvg_id, s.current_viewers, s.channel_group_id, s.stream_profile_id, s.is_custom, s.is_catchup, s.catchup_days, s.is_adult
         FROM channels_stream s
         INNER JOIN channels_channelstream cs ON cs.stream_id = s.id
         WHERE cs.channel_id = ?
         ORDER BY cs.\"order\", cs.id",
    )
    .bind(channel_id)
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let items: Vec<Value> = rows.into_iter().map(|r| stream_row_to_json(&r)).collect();
    Json(items)
}

fn stream_row_to_json(r: &sqlx::sqlite::SqliteRow) -> Value {
    json!({
        "id": r.get::<i64, _>("id"),
        "name": r.get::<String, _>("name"),
        "url": r.get::<Option<String>, _>("url"),
        "m3u_account": r.get::<Option<i64>, _>("m3u_account_id"),
        "logo_url": r.get::<Option<String>, _>("logo_url"),
        "tvg_id": r.get::<Option<String>, _>("tvg_id"),
        "current_viewers": r.get::<i64, _>("current_viewers"),
        "channel_group": r.get::<Option<i64>, _>("channel_group_id"),
        "stream_profile_id": r.get::<Option<i64>, _>("stream_profile_id"),
        "is_custom": r.get::<i64, _>("is_custom") != 0,
        "is_catchup": r.get::<i64, _>("is_catchup") != 0,
        "catchup_days": r.get::<i64, _>("catchup_days"),
        "is_adult": r.get::<i64, _>("is_adult") != 0,
    })
}

pub async fn list_streams(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<PaginationQuery>,
) -> impl IntoResponse {
    // StreamPagination always returns {count, next, previous, results} with default page_size=50
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 10000);
    let offset = (page - 1) * page_size;

    let mut count_qb = sqlx::QueryBuilder::new("SELECT COUNT(*) FROM channels_stream");
    push_stream_filters(&mut count_qb, &q);
    let total: (i64,) = count_qb
        .build_query_as()
        .fetch_one(&state.db)
        .await
        .unwrap_or((0,));

    let mut qb = sqlx::QueryBuilder::new(
        "SELECT id, name, url, m3u_account_id, logo_url, tvg_id, current_viewers, channel_group_id, stream_profile_id, is_custom, is_catchup, catchup_days, is_adult FROM channels_stream",
    );
    push_stream_filters(&mut qb, &q);
    qb.push(" ORDER BY id DESC LIMIT ").push_bind(page_size).push(" OFFSET ").push_bind(offset);
    let rows = qb.build().fetch_all(&state.db).await.unwrap_or_default();

    let items: Vec<Value> = rows.into_iter().map(|r| stream_row_to_json(&r)).collect();
    Json(paginated_response(total.0, page, page_size, items))
}

#[derive(Deserialize)]
pub struct CreateGroup {
    pub name: String,
    pub sort_order: Option<i64>,
}

pub async fn list_groups(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name, sort_order FROM channels_channelgroup ORDER BY sort_order, id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "sort_order": r.get::<Option<i64>, _>("sort_order"),
            })
        })
        .collect();
    Json(items)
}

pub async fn create_group(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateGroup>,
) -> impl IntoResponse {
    match sqlx::query("INSERT INTO channels_channelgroup (name, sort_order) VALUES (?, ?)")
        .bind(&p.name)
        .bind(p.sort_order)
        .execute(&state.db)
        .await
    {
        Ok(res) => (
            StatusCode::CREATED,
            Json(json!({"id": res.last_insert_rowid(), "name": p.name, "sort_order": p.sort_order})),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn delete_group(
    State(state): State<AppState>,
    _auth: AuthUser,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM channels_channelgroup WHERE id = ?")
        .bind(id).execute(&state.db).await;
    StatusCode::NO_CONTENT.into_response()
}

pub async fn list_profiles(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name FROM channels_channelprofile ORDER BY id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| json!({"id": r.get::<i64, _>("id"), "name": r.get::<String, _>("name")}))
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct CreateProfile {
    pub name: String,
}

pub async fn create_profile(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<CreateProfile>,
) -> impl IntoResponse {
    match sqlx::query("INSERT INTO channels_channelprofile (name) VALUES (?)")
        .bind(&p.name)
        .execute(&state.db)
        .await
    {
        Ok(res) => (
            StatusCode::CREATED,
            Json(json!({"id": res.last_insert_rowid(), "name": p.name})),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

pub async fn list_logos(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<PaginationQuery>,
) -> impl IntoResponse {
    let no_pag = q.no_pagination.as_deref() == Some("true");
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 1000);
    let offset = (page - 1) * page_size;

    let total: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM channels_logo")
        .fetch_one(&state.db)
        .await
        .unwrap_or((0,));

    let rows = sqlx::query("SELECT id, name, url, cache_url FROM channels_logo ORDER BY id LIMIT ? OFFSET ?")
        .bind(if no_pag { 10000 } else { page_size })
        .bind(if no_pag { 0 } else { offset })
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let id: i64 = r.get("id");
            json!({
                "id": id,
                "name": r.get::<String, _>("name"),
                "url": r.get::<String, _>("url"),
                "cache_url": format!("/api/channels/logos/{id}/cache"),
            })
        })
        .collect();

    if no_pag {
        Json(items).into_response()
    } else {
        Json(paginated_response(total.0, page, page_size, items)).into_response()
    }
}

pub async fn serve_logo_cache(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let row: Option<(String,)> = sqlx::query_as("SELECT url FROM channels_logo WHERE id = ?")
        .bind(id)
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();
    let url = match row {
        Some((u,)) if !u.is_empty() => u,
        _ => return (StatusCode::NOT_FOUND, "Logo not found").into_response(),
    };

    if url.starts_with("/data/") {
        let local_path = state.data_dir.join(url.trim_start_matches("/data/"));
        if let Ok(bytes) = tokio::fs::read(&local_path).await {
            let mime = mime_guess::from_path(&local_path).first_or_octet_stream();
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, mime.as_ref())],
                bytes,
            )
                .into_response();
        }
    }

    if let Ok(resp) = state.http.get(&url).send().await {
        if resp.status().is_success() {
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("image/png")
                .to_string();
            if let Ok(bytes) = resp.bytes().await {
                return (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, ct),
                        (header::CACHE_CONTROL, "public, max-age=14400".to_string()),
                    ],
                    bytes,
                )
                    .into_response();
            }
        }
    }
    (StatusCode::NOT_FOUND, "Logo image unavailable").into_response()
}

pub async fn list_recordings(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, channel_id, title, start_time, end_time, status, file_path FROM channels_recording ORDER BY id DESC")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "channel_id": r.get::<Option<i64>, _>("channel_id"),
                "title": r.get::<String, _>("title"),
                "start_time": r.get::<String, _>("start_time"),
                "end_time": r.get::<String, _>("end_time"),
                "status": r.get::<String, _>("status"),
                "file_path": r.get::<Option<String>, _>("file_path"),
            })
        })
        .collect();
    Json(items)
}

#[derive(Deserialize)]
pub struct BulkIds {
    pub ids: Vec<i64>,
}

pub async fn bulk_delete_channels(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<BulkIds>,
) -> impl IntoResponse {
    for id in p.ids {
        let _ = sqlx::query("DELETE FROM channels_channel WHERE id = ?")
            .bind(id)
            .execute(&state.db)
            .await;
    }
    Json(json!({"status": "deleted"}))
}

pub async fn bulk_delete_streams(
    State(state): State<AppState>,
    _auth: AuthUser,
    Json(p): Json<BulkIds>,
) -> impl IntoResponse {
    for id in p.ids {
        let _ = sqlx::query("DELETE FROM channels_stream WHERE id = ?")
            .bind(id)
            .execute(&state.db)
            .await;
    }
    Json(json!({"status": "deleted"}))
}
