use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;

use crate::auth::authorize_xc;
use crate::core_logic::format_channel_number;
use crate::state::AppState;

fn host_from_headers(headers: &HeaderMap) -> String {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|h| h.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']')))
        .unwrap_or("localhost:9191")
        .to_string()
}

/// `https` when a reverse proxy says the client connected over TLS.
pub fn scheme_from_headers(headers: &HeaderMap) -> &'static str {
    match headers.get("x-forwarded-proto").and_then(|v| v.to_str().ok()) {
        Some(p) if p.eq_ignore_ascii_case("https") => "https",
        _ => "http",
    }
}

/// Base URL (`scheme://host`) for links in generated playlists.
pub fn base_url(headers: &HeaderMap) -> String {
    format!("{}://{}", scheme_from_headers(headers), host_from_headers(headers))
}

/// How channel URLs in a generated playlist are written.
enum StreamLinks<'a> {
    /// `/proxy/ts/stream/<uuid>`: unguessable, needs no credentials.
    Uuid,
    /// `/live/<user>/<pass>/<id>.ts`: what XC clients expect from get.php.
    Xc { username: &'a str, password: &'a str },
}

pub async fn m3u_output_bare(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    build_m3u_response(&state, &base_url(&headers), None, StreamLinks::Uuid).await
}

pub async fn m3u_output_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(profile_name): Path<String>,
) -> impl IntoResponse {
    build_m3u_response(&state, &base_url(&headers), Some(profile_name), StreamLinks::Uuid).await
}

async fn build_m3u_response(
    state: &AppState,
    base: &str,
    _profile_name: Option<String>,
    links: StreamLinks<'_>,
) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT c.id, c.uuid, c.channel_number, c.name, c.tvg_id, g.name AS group_name, l.url AS logo_url
         FROM channels_channel c
         LEFT JOIN channels_channelgroup g ON g.id = c.channel_group_id
         LEFT JOIN channels_logo l ON l.id = c.logo_id
         ORDER BY c.channel_number, c.id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let epg_url = match &links {
        StreamLinks::Uuid => format!("{base}/output/epg"),
        StreamLinks::Xc { username, password } => format!(
            "{base}/xmltv.php?username={}&password={}",
            urlencode(username),
            urlencode(password)
        ),
    };
    let mut out = format!("#EXTM3U url-tvg=\"{epg_url}\"\n");
    for r in rows {
        let id: i64 = r.get("id");
        let uuid: String = r.get("uuid");
        let name: String = r.get::<String, _>("name").replace(['\n', '\r'], " ");
        let chno = format_channel_number(r.get::<Option<f64>, _>("channel_number"), "");
        let tvg_id: Option<String> = r.get("tvg_id");
        let group_name: Option<String> = r.get("group_name");
        let logo_url: Option<String> = r.get("logo_url");

        out.push_str("#EXTINF:-1");
        if let Some(ref tid) = tvg_id.filter(|s| !s.is_empty()) {
            out.push_str(&format!(" tvg-id=\"{tid}\""));
        }
        if !chno.is_empty() {
            out.push_str(&format!(" tvg-chno=\"{chno}\""));
        }
        if let Some(ref logo) = logo_url.filter(|s| !s.is_empty()) {
            out.push_str(&format!(" tvg-logo=\"{logo}\""));
        }
        if let Some(ref grp) = group_name.filter(|s| !s.is_empty()) {
            out.push_str(&format!(" group-title=\"{grp}\""));
        }
        let url = match &links {
            StreamLinks::Uuid => format!("{base}/proxy/ts/stream/{uuid}"),
            StreamLinks::Xc { username, password } => format!(
                "{base}/live/{}/{}/{id}.ts",
                urlencode(username),
                urlencode(password)
            ),
        };
        out.push_str(&format!(",{name}\n{url}\n"));
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-mpegurl; charset=utf-8")],
        out,
    )
}

pub async fn epg_output_bare(State(state): State<AppState>) -> impl IntoResponse {
    build_epg_response(&state).await
}

pub async fn epg_output_profile(
    State(state): State<AppState>,
    Path(_profile): Path<String>,
) -> impl IntoResponse {
    build_epg_response(&state).await
}

async fn build_epg_response(state: &AppState) -> impl IntoResponse {
    let channels = sqlx::query("SELECT id, name, tvg_id FROM channels_channel ORDER BY channel_number, id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<tv generator-info-name=\"Dispatcharr-Rust\">\n");
    for c in &channels {
        let name: String = c.get("name");
        let tid: String = c
            .get::<Option<String>, _>("tvg_id")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| c.get::<i64, _>("id").to_string());
        xml.push_str(&format!(
            "  <channel id=\"{}\"><display-name>{}</display-name></channel>\n",
            xml_escape(&tid),
            xml_escape(&name)
        ));
    }

    let progs = sqlx::query(
        "SELECT e.tvg_id, p.start_time, p.end_time, p.title, p.description
         FROM epg_programdata p
         INNER JOIN epg_epgdata e ON e.id = p.epg_id
         ORDER BY p.start_time LIMIT 5000",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    for p in progs {
        let tid: String = p.get("tvg_id");
        let start: String = p.get("start_time");
        let stop: String = p.get("end_time");
        let title: String = p.get("title");
        let desc: String = p.get("description");
        xml.push_str(&format!(
            "  <programme start=\"{}\" stop=\"{}\" channel=\"{}\"><title>{}</title><desc>{}</desc></programme>\n",
            xml_escape(&start),
            xml_escape(&stop),
            xml_escape(&tid),
            xml_escape(&title),
            xml_escape(&desc)
        ));
    }
    xml.push_str("</tv>\n");

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
        xml,
    )
}

#[derive(Deserialize)]
pub struct XcQuery {
    pub username: Option<String>,
    pub password: Option<String>,
    pub action: Option<String>,
}

pub async fn xc_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<XcQuery>,
) -> impl IntoResponse {
    let (u, p) = match (q.username.as_deref(), q.password.as_deref()) {
        (Some(u), Some(p)) => (u, p),
        _ => return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response(),
    };
    if authorize_xc(&state, u, p).await.is_none() {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    build_m3u_response(&state, &base_url(&headers), None, StreamLinks::Xc { username: u, password: p })
        .await
        .into_response()
}

pub async fn xc_xmltv(State(state): State<AppState>, Query(q): Query<XcQuery>) -> impl IntoResponse {
    let (u, p) = match (q.username.as_deref(), q.password.as_deref()) {
        (Some(u), Some(p)) => (u, p),
        _ => return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response(),
    };
    if authorize_xc(&state, u, p).await.is_none() {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    build_epg_response(&state).await.into_response()
}

pub async fn xc_player_api(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<XcQuery>,
) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    let (u, p) = match (q.username.as_deref(), q.password.as_deref()) {
        (Some(u), Some(p)) => (u, p),
        _ => return (StatusCode::UNAUTHORIZED, Json(json!({"user_info": {"auth": 0}}))).into_response(),
    };
    let user = match authorize_xc(&state, u, p).await {
        Some(usr) => usr,
        None => return (StatusCode::UNAUTHORIZED, Json(json!({"user_info": {"auth": 0}}))).into_response(),
    };

    match q.action.as_deref() {
        Some("get_live_categories") => {
            let rows = sqlx::query("SELECT id, name FROM channels_channelgroup ORDER BY sort_order, id")
                .fetch_all(&state.db)
                .await
                .unwrap_or_default();
            let cats: Vec<_> = rows
                .into_iter()
                .map(|r| {
                    json!({
                        "category_id": r.get::<i64, _>("id").to_string(),
                        "category_name": r.get::<String, _>("name"),
                        "parent_id": 0
                    })
                })
                .collect();
            Json(cats).into_response()
        }
        Some("get_live_streams") => {
            let rows = sqlx::query(
                "SELECT id, channel_number, name, channel_group_id, tvg_id FROM channels_channel ORDER BY channel_number, id",
            )
            .fetch_all(&state.db)
            .await
            .unwrap_or_default();
            let streams: Vec<_> = rows
                .into_iter()
                .map(|r| {
                    let id: i64 = r.get("id");
                    json!({
                        "num": r.get::<Option<f64>, _>("channel_number").unwrap_or(id as f64),
                        "name": r.get::<String, _>("name"),
                        "stream_type": "live",
                        "stream_id": id,
                        "stream_icon": "",
                        "epg_channel_id": r.get::<Option<String>, _>("tvg_id").unwrap_or_default(),
                        "category_id": r.get::<Option<i64>, _>("channel_group_id").map(|g| g.to_string()).unwrap_or_else(|| "0".to_string()),
                    })
                })
                .collect();
            Json(streams).into_response()
        }
        _ => {
            let https = scheme_from_headers(&headers) == "https";
            let default_port = if https { "443" } else { "80" };
            let (server_host, port) = host.split_once(':').unwrap_or((&host, default_port));
            Json(json!({
                "user_info": {
                    "username": user.username,
                    "password": p,
                    "auth": 1,
                    "status": "Active",
                    "exp_date": "1893456000",
                    "is_trial": "0",
                    "active_cons": state.active_viewers.len().to_string(),
                    "max_connections": if user.stream_limit <= 0 { "100".to_string() } else { user.stream_limit.to_string() },
                    "allowed_output_formats": ["m3u8", "ts"]
                },
                "server_info": {
                    "url": server_host,
                    "port": port,
                    "https_port": "443",
                    "server_protocol": if https { "https" } else { "http" },
                    "rtmp_port": "1935",
                    "timezone": "UTC",
                    "timestamp_now": chrono::Utc::now().timestamp()
                }
            }))
            .into_response()
        }
    }
}

fn urlencode(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
