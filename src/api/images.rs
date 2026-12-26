//! Artwork proxy with a small disk cache.

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use sha2::{Digest, Sha256};
use std::time::Duration;

use crate::state::AppState;

const MAX: usize = 10 << 20;
const FRESH: Duration = Duration::from_secs(7 * 86400);

fn mime(b: &[u8]) -> Option<&'static str> {
    Some(match b {
        [0x89, b'P', b'N', b'G', ..] => "image/png",
        [0xff, 0xd8, 0xff, ..] => "image/jpeg",
        [b'G', b'I', b'F', b'8', ..] => "image/gif",
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => "image/webp",
        [_, _, _, _, b'f', b't', b'y', b'p', b'a', b'v', b'i', b'f', ..] => "image/avif",
        [0, 0, 1, 0, ..] => "image/x-icon",
        _ => {
            let head = String::from_utf8_lossy(&b[..b.len().min(1024)]).to_ascii_lowercase();
            return head.contains("<svg").then_some("image/svg+xml");
        }
    })
}

pub fn respond(b: Vec<u8>) -> Response {
    let Some(m) = mime(&b) else {
        return (StatusCode::NOT_FOUND, "Not an image").into_response();
    };
    (
        [
            (header::CONTENT_TYPE, m),
            (header::CACHE_CONTROL, "public, max-age=14400"),
            // Remote SVGs must not run scripts on our origin.
            (header::CONTENT_SECURITY_POLICY, "default-src 'none'; style-src 'unsafe-inline'; sandbox"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        b,
    )
        .into_response()
}

pub async fn proxied(state: &AppState, url: &str) -> Response {
    let gone = || (StatusCode::NOT_FOUND, "Image unavailable").into_response();
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return gone();
    }
    let dir = state.data_dir.join("cache/images");
    let path = dir.join(hex::encode(Sha256::digest(url.as_bytes())));
    let cached = tokio::fs::metadata(&path).await.ok();
    let fresh = cached.as_ref().and_then(|m| m.modified().ok()).and_then(|t| t.elapsed().ok()).is_some_and(|a| a < FRESH);
    if !fresh {
        let got = async {
            let r = state.http.get(url).timeout(Duration::from_secs(10)).send().await.ok()?;
            if !r.status().is_success() || r.content_length().is_some_and(|n| n as usize > MAX) {
                return None;
            }
            let b = r.bytes().await.ok()?;
            (b.len() <= MAX && mime(&b).is_some()).then_some(b)
        }
        .await;
        if let Some(b) = got {
            let _ = tokio::fs::create_dir_all(&dir).await;
            let _ = tokio::fs::write(&path, &b).await;
            return respond(b.to_vec());
        }
        if cached.is_none() {
            return gone();
        }
    }
    match tokio::fs::read(&path).await {
        Ok(b) => respond(b),
        Err(_) => gone(),
    }
}
