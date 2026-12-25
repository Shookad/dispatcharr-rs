use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Redirect, Response},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::{authorize_xc, AuthUser};
use crate::state::AppState;

#[derive(Deserialize)]
pub struct VodQuery {
    pub page: Option<i64>,
    pub page_size: Option<i64>,
    pub search: Option<String>,
    /// Category ID or exact category name.
    pub category: Option<String>,
}

/// Append search/category filters for `vod_movie` / `vod_series`.
fn push_vod_filters(qb: &mut sqlx::QueryBuilder<'_, sqlx::Sqlite>, q: &VodQuery) {
    qb.push(" WHERE 1=1");
    if let Some(search) = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        qb.push(" AND name LIKE ").push_bind(format!("%{search}%"));
    }
    if let Some(cat) = q.category.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        match cat.parse::<i64>() {
            Ok(id) => {
                qb.push(" AND category_id = ").push_bind(id);
            }
            Err(_) => {
                qb.push(" AND category_id IN (SELECT id FROM vod_vodcategory WHERE name = ")
                    .push_bind(cat.to_string())
                    .push(")");
            }
        }
    }
}

fn paginated(count: i64, page: i64, page_size: i64, results: Vec<Value>) -> Value {
    let total_pages = if page_size > 0 { (count + page_size - 1) / page_size } else { 1 };
    json!({
        "count": count,
        "next": if page < total_pages { Some(format!("?page={}&page_size={}", page + 1, page_size)) } else { None },
        "previous": if page > 1 { Some(format!("?page={}&page_size={}", page - 1, page_size)) } else { None },
        "results": results,
    })
}

pub async fn list_vod_categories(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name, category_type, custom_properties FROM vod_vodcategory ORDER BY id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let cp: String = r.get("custom_properties");
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "category_type": r.get::<String, _>("category_type"),
                "custom_properties": serde_json::from_str::<Value>(&cp).unwrap_or(json!({})),
            })
        })
        .collect();
    Json(items)
}

pub async fn list_movies(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<VodQuery>,
) -> impl IntoResponse {
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 5000);
    let offset = (page - 1) * page_size;
    let mut count_qb = sqlx::QueryBuilder::new("SELECT COUNT(*) FROM vod_movie");
    push_vod_filters(&mut count_qb, &q);
    let total: (i64,) = count_qb.build_query_as().fetch_one(&state.db).await.unwrap_or((0,));
    let mut qb = sqlx::QueryBuilder::new("SELECT id, name, url, category_id, m3u_account_id, stream_id, logo_url, is_adult, custom_properties FROM vod_movie");
    push_vod_filters(&mut qb, &q);
    qb.push(" ORDER BY id DESC LIMIT ").push_bind(page_size).push(" OFFSET ").push_bind(offset);
    let rows = qb.build().fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| {
        let cp: String = r.get("custom_properties");
        json!({
            "id": r.get::<i64, _>("id"),
            "name": r.get::<String, _>("name"),
            "url": r.get::<Option<String>, _>("url"),
            "category": r.get::<Option<i64>, _>("category_id"),
            "m3u_account": r.get::<Option<i64>, _>("m3u_account_id"),
            "stream_id": r.get::<Option<String>, _>("stream_id"),
            "logo_url": r.get::<Option<String>, _>("logo_url"),
            "is_adult": r.get::<i64, _>("is_adult") != 0,
            "custom_properties": serde_json::from_str::<Value>(&cp).unwrap_or(json!({})),
        })
    }).collect();
    Json(paginated(total.0, page, page_size, items))
}

pub async fn list_series(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<VodQuery>,
) -> impl IntoResponse {
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 5000);
    let offset = (page - 1) * page_size;
    let mut count_qb = sqlx::QueryBuilder::new("SELECT COUNT(*) FROM vod_series");
    push_vod_filters(&mut count_qb, &q);
    let total: (i64,) = count_qb.build_query_as().fetch_one(&state.db).await.unwrap_or((0,));
    let mut qb = sqlx::QueryBuilder::new("SELECT id, name, category_id, m3u_account_id, series_id, logo_url, is_adult, custom_properties FROM vod_series");
    push_vod_filters(&mut qb, &q);
    qb.push(" ORDER BY id DESC LIMIT ").push_bind(page_size).push(" OFFSET ").push_bind(offset);
    let rows = qb.build().fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| {
        let cp: String = r.get("custom_properties");
        json!({
            "id": r.get::<i64, _>("id"),
            "name": r.get::<String, _>("name"),
            "category": r.get::<Option<i64>, _>("category_id"),
            "m3u_account": r.get::<Option<i64>, _>("m3u_account_id"),
            "series_id": r.get::<Option<String>, _>("series_id"),
            "logo_url": r.get::<Option<String>, _>("logo_url"),
            "is_adult": r.get::<i64, _>("is_adult") != 0,
            "custom_properties": serde_json::from_str::<Value>(&cp).unwrap_or(json!({})),
        })
    }).collect();
    Json(paginated(total.0, page, page_size, items))
}

pub async fn list_episodes(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<VodQuery>,
) -> impl IntoResponse {
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 5000);
    let offset = (page - 1) * page_size;
    let total: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM vod_episode")
        .fetch_one(&state.db).await.unwrap_or((0,));
    let rows = sqlx::query(
        "SELECT id, series_id, season, episode, name, url, stream_id FROM vod_episode ORDER BY series_id, season, episode LIMIT ? OFFSET ?",
    )
    .bind(page_size).bind(offset).fetch_all(&state.db).await.unwrap_or_default();
    let items: Vec<Value> = rows.into_iter().map(|r| {
        json!({
            "id": r.get::<i64, _>("id"),
            "series": r.get::<i64, _>("series_id"),
            "season": r.get::<i64, _>("season"),
            "episode": r.get::<i64, _>("episode"),
            "name": r.get::<String, _>("name"),
            "url": r.get::<Option<String>, _>("url"),
            "stream_id": r.get::<Option<String>, _>("stream_id"),
        })
    }).collect();
    Json(paginated(total.0, page, page_size, items))
}

pub async fn list_unified_content(
    State(state): State<AppState>,
    _auth: AuthUser,
    Query(q): Query<VodQuery>,
) -> impl IntoResponse {
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(50).clamp(1, 5000);
    let movies = sqlx::query("SELECT id, name, logo_url, 'movie' AS content_type FROM vod_movie ORDER BY id DESC LIMIT 100")
        .fetch_all(&state.db).await.unwrap_or_default();
    let series = sqlx::query("SELECT id, name, logo_url, 'series' AS content_type FROM vod_series ORDER BY id DESC LIMIT 100")
        .fetch_all(&state.db).await.unwrap_or_default();
    let mut items = Vec::new();
    for r in movies.into_iter().chain(series.into_iter()) {
        items.push(json!({
            "id": r.get::<i64, _>("id"),
            "name": r.get::<String, _>("name"),
            "logo_url": r.get::<Option<String>, _>("logo_url"),
            "content_type": r.get::<String, _>("content_type"),
        }));
    }
    let count = items.len() as i64;
    Json(paginated(count, page, page_size, items))
}

/// XC VOD movie streaming endpoint: `/movie/<username>/<password>/<stream_id_and_ext>`
pub async fn stream_xc_movie(
    State(state): State<AppState>,
    Path((username, password, stream_file)): Path<(String, String, String)>,
) -> Response {
    if authorize_xc(&state, &username, &password).await.is_none() {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    let stream_id = stream_file.split('.').next().unwrap_or(&stream_file);
    let row: Option<(Option<String>,)> = sqlx::query_as("SELECT url FROM vod_movie WHERE stream_id = ? OR id = ? LIMIT 1")
        .bind(stream_id)
        .bind(stream_id.parse::<i64>().unwrap_or(-1))
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();
    if let Some((Some(url),)) = row {
        if !url.is_empty() {
            return Redirect::temporary(&url).into_response();
        }
    }
    (StatusCode::NOT_FOUND, "Movie stream not found").into_response()
}

/// XC VOD episode streaming endpoint: `/series/<username>/<password>/<stream_id_and_ext>`
pub async fn stream_xc_episode(
    State(state): State<AppState>,
    Path((username, password, stream_file)): Path<(String, String, String)>,
) -> Response {
    if authorize_xc(&state, &username, &password).await.is_none() {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    let stream_id = stream_file.split('.').next().unwrap_or(&stream_file);
    let row: Option<(Option<String>,)> = sqlx::query_as("SELECT url FROM vod_episode WHERE stream_id = ? OR id = ? LIMIT 1")
        .bind(stream_id)
        .bind(stream_id.parse::<i64>().unwrap_or(-1))
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();
    if let Some((Some(url),)) = row {
        if !url.is_empty() {
            return Redirect::temporary(&url).into_response();
        }
    }
    (StatusCode::NOT_FOUND, "Episode stream not found").into_response()
}
