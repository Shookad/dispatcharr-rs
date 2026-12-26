//! Request gatekeeper: resolves the client IP, enforces the `network_access`
//! allowlists, and applies authentication/authorization rules to `/api/`.

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use std::net::{IpAddr, SocketAddr};

use crate::auth::{authenticate_parts, unauthorized};
use crate::net::{client_ip, ip_in, policy_for, AccessCategory};
use crate::state::AppState;

/// The resolved client address, available to handlers as an extension.
#[derive(Clone, Copy, Debug)]
pub struct ClientIp(pub IpAddr);

#[derive(Debug, PartialEq, Eq)]
pub enum ApiAccess {
    Public,
    Authenticated,
    Admin,
}

pub fn classify(path: &str) -> AccessCategory {
    if path.starts_with("/output") || path == "/hdhr" || path.starts_with("/hdhr/") {
        AccessCategory::M3uEpg
    } else if path.starts_with("/proxy/")
        || (path.starts_with("/api/channels/recordings/") && (path.contains("/hls/") || path.ends_with("/file/")))
    {
        AccessCategory::Streams
    } else if matches!(path, "/get.php" | "/xmltv.php" | "/player_api.php" | "/panel_api.php")
        || path.starts_with("/live/")
        || path.starts_with("/timeshift/")
        || path == "/streaming/timeshift.php"
        || path.starts_with("/movie/")
        || path.starts_with("/series/")
    {
        AccessCategory::XcApi
    } else {
        AccessCategory::Ui
    }
}

/// Who may call an `/api/` route. Writes are admin-only unless listed here.
pub fn api_access(method: &Method, path: &str) -> ApiAccess {
    let p = path.trim_end_matches('/');
    let is_read = matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);

    // Unauthenticated: login, token refresh, first-run setup, version, and
    // routes that carry their own credential (one-time backup token) or serve logos.
    // Recording playback is not listed: IDs are sequential, and the UI's HLS player
    // already sends its bearer token.
    if matches!(
        p,
        "/api/accounts/auth/login"
            | "/api/accounts/token"
            | "/api/accounts/token/refresh"
            | "/api/accounts/initialize-superuser"
            | "/api/accounts/auth/proxy-login"
            | "/api/core/version"
    ) || (p.starts_with("/api/backups/status/") && is_read)
        // Checks `?token=` itself, because a <video> element sends no headers.
        || (p.starts_with("/api/channels/recordings/") && p.ends_with("/file") && is_read)
        || (p.starts_with("/api/vod/vodlogos/") && p.ends_with("/cache") && is_read)
        || (p.starts_with("/api/backups/") && p.ends_with("/download") && is_read)
        || (p.starts_with("/api/channels/logos/") && p.ends_with("/cache") && is_read)
    {
        return ApiAccess::Public;
    }

    // Any signed-in user: their own profile data, API key, catch-up sessions.
    if p == "/api/accounts/auth/logout"
        || p.starts_with("/api/accounts/users/me")
        || p.starts_with("/api/accounts/api-keys")
        || p.starts_with("/api/catchup/")
    {
        return ApiAccess::Authenticated;
    }

    // Lookups that are sent as POST only because of their long lists.
    if matches!(p, "/api/epg/current-programs" | "/api/channels/channels/by-uuids" | "/api/channels/streams/by-ids")
        || (p.starts_with("/api/core/notifications/") && (p.ends_with("/dismiss") || p.ends_with("/dismiss-all")))
    {
        return ApiAccess::Authenticated;
    }

    if !is_read {
        return ApiAccess::Admin;
    }

    // Reads that expose secrets (user list, provider credentials, logs, backups, webhooks).
    const ADMIN_READS: &[&str] = &[
        "/api/accounts/users",
        "/api/core/logs",
        "/api/core/settings/env",
        "/api/backups",
        "/api/connect",
        "/api/plugins",
        "/api/m3u/accounts",
        "/api/epg/sources",
    ];
    if ADMIN_READS.iter().any(|pre| p == *pre || p.starts_with(&format!("{pre}/"))) {
        return ApiAccess::Admin;
    }
    ApiAccess::Authenticated
}

fn forbidden(detail: &str) -> Response {
    (StatusCode::FORBIDDEN, Json(serde_json::json!({ "detail": detail }))).into_response()
}

pub async fn gatekeeper(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let ip = client_ip(peer.ip(), req.headers(), &state.trusted_proxies);
    let path = req.uri().path().to_string();

    let setting = state.network_access_setting().await;
    let category = classify(&path);
    // Loopback is always allowed: the HLS transcoder reads our own stream URL.
    if !ip.is_loopback() && !ip_in(ip, &policy_for(setting.as_ref(), category)) {
        tracing::warn!("network_access: denied {ip} for {} ({path})", category.key());
        return forbidden("Access from your network is not allowed");
    }

    let (mut parts, body) = req.into_parts();
    parts.extensions.insert(ClientIp(ip));

    if path.starts_with("/api/") {
        match api_access(&parts.method, &path) {
            ApiAccess::Public => {}
            access => match authenticate_parts(&parts, &state).await {
                None => return unauthorized(),
                Some(user) => {
                    if access == ApiAccess::Admin && !user.is_admin() {
                        return forbidden("You do not have permission to perform this action.");
                    }
                    parts.extensions.insert(user);
                }
            },
        }
    }

    next.run(Request::from_parts(parts, body)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn categories() {
        assert_eq!(classify("/output/m3u"), AccessCategory::M3uEpg);
        assert_eq!(classify("/hdhr/lineup.json"), AccessCategory::M3uEpg);
        assert_eq!(classify("/proxy/ts/stream/abc"), AccessCategory::Streams);
        assert_eq!(classify("/api/channels/recordings/3/hls/index.m3u8"), AccessCategory::Streams);
        assert_eq!(classify("/player_api.php"), AccessCategory::XcApi);
        assert_eq!(classify("/live/u/p/1.ts"), AccessCategory::XcApi);
        assert_eq!(classify("/api/channels/channels/"), AccessCategory::Ui);
    }

    #[test]
    fn backups_are_admin_only_except_token_download() {
        assert_eq!(api_access(&Method::GET, "/api/backups/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::POST, "/api/backups/x.db/restore/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::GET, "/api/backups/x.db/download-token/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::GET, "/api/backups/x.db/download/"), ApiAccess::Public);
        assert_eq!(api_access(&Method::DELETE, "/api/backups/x.db/download/"), ApiAccess::Admin);
    }

    #[test]
    fn writes_need_admin_but_own_data_does_not() {
        assert_eq!(api_access(&Method::POST, "/api/m3u/accounts/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::PUT, "/api/core/settings/network_access/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::PUT, "/api/accounts/users/me/app-data/k/"), ApiAccess::Authenticated);
        assert_eq!(api_access(&Method::POST, "/api/accounts/api-keys/generate/"), ApiAccess::Authenticated);
        assert_eq!(api_access(&Method::POST, "/api/accounts/token/"), ApiAccess::Public);
    }

    #[test]
    fn secret_reads_need_admin() {
        assert_eq!(api_access(&Method::GET, "/api/accounts/users/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::GET, "/api/accounts/users/me/"), ApiAccess::Authenticated);
        assert_eq!(api_access(&Method::GET, "/api/m3u/accounts/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::GET, "/api/core/logs/app.log/"), ApiAccess::Admin);
        assert_eq!(api_access(&Method::GET, "/api/channels/channels/"), ApiAccess::Authenticated);
        assert_eq!(api_access(&Method::GET, "/api/core/settings/"), ApiAccess::Authenticated);
        assert_eq!(
            api_access(&Method::GET, "/api/channels/recordings/4/hls/index.m3u8"),
            ApiAccess::Authenticated
        );
        assert_eq!(api_access(&Method::GET, "/api/channels/logos/4/cache/"), ApiAccess::Public);
    }
}
