use axum::{
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rust_embed::RustEmbed;

#[derive(RustEmbed)]
#[folder = "static/"]
pub struct StaticAssets;

pub async fn serve_static_or_spa(uri: Uri) -> Response {
    let raw_path = uri.path().trim_start_matches('/');
    let rel_path = raw_path.strip_prefix("static/").unwrap_or(raw_path);

    if !rel_path.is_empty() {
        if let Some(content) = StaticAssets::get(rel_path) {
            let mime = mime_guess::from_path(rel_path).first_or_octet_stream();
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, mime.as_ref())],
                content.data,
            )
                .into_response();
        }
    }

    // SPA fallback to index.html for React Router routes
    match StaticAssets::get("index.html") {
        Some(index) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            index.data,
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "index.html not embedded").into_response(),
    }
}
