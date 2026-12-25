use axum::{extract::State, response::IntoResponse, Json};
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::AuthUser;
use crate::state::AppState;

pub async fn list_vod_categories(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, name, category_type FROM vod_vodcategory ORDER BY id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "name": r.get::<String, _>("name"),
                "category_type": r.get::<String, _>("category_type"),
            })
        })
        .collect();
    Json(items)
}

pub async fn empty_list(_auth: AuthUser) -> impl IntoResponse {
    Json(json!([]))
}

pub async fn empty_object(_auth: AuthUser) -> impl IntoResponse {
    Json(json!({}))
}
