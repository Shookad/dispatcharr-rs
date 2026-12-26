use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde_json::{json, Value};
use sqlx::Row;

use crate::auth::AuthUser;
use crate::core_logic::format_channel_number;
use crate::state::AppState;

pub async fn list_devices(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query("SELECT id, friendly_name, device_id, tuner_count FROM hdhr_hdhrdevice ORDER BY id")
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<i64, _>("id"),
                "friendly_name": r.get::<String, _>("friendly_name"),
                "device_id": r.get::<String, _>("device_id"),
                "tuner_count": r.get::<i64, _>("tuner_count"),
            })
        })
        .collect();
    Json(items)
}

fn host_from_headers(headers: &HeaderMap) -> String {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost:9191")
        .to_string()
}

pub async fn discover_bare(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    discover_inner(&state, &host, None, None).await
}

pub async fn discover_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(channel_profile): Path<String>,
) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    discover_inner(&state, &host, Some(channel_profile), None).await
}

pub async fn discover_profile_output(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((channel_profile, output_profile_id)): Path<(String, i64)>,
) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    discover_inner(&state, &host, Some(channel_profile), Some(output_profile_id)).await
}

async fn discover_inner(
    state: &AppState,
    host: &str,
    channel_profile: Option<String>,
    output_profile_id: Option<i64>,
) -> impl IntoResponse {
    let mut uri_parts = vec!["hdhr".to_string()];
    let mut slug_parts = Vec::new();
    if let Some(ref cp) = channel_profile {
        uri_parts.push(cp.clone());
        slug_parts.push(cp.clone());
    }
    if let Some(op) = output_profile_id {
        uri_parts.push("output_profile".to_string());
        uri_parts.push(op.to_string());
        slug_parts.push(op.to_string());
    }

    let base_url = format!("http://{}/{}", host, uri_parts.join("/"));
    let device = sqlx::query("SELECT friendly_name, device_id, tuner_count FROM hdhr_hdhrdevice LIMIT 1")
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();

    let (friendly_name, device_id, tuner_count) = match device {
        Some(r) => (
            r.get::<String, _>("friendly_name"),
            r.get::<String, _>("device_id"),
            r.get::<i64, _>("tuner_count"),
        ),
        None => {
            let dev_id = if slug_parts.is_empty() {
                "12345678".to_string()
            } else {
                format!("dispatcharr-hdhr-{}", slug_parts.join("-"))
            };
            let fname = if slug_parts.is_empty() {
                "Dispatcharr HDHomeRun".to_string()
            } else {
                format!("Dispatcharr HDHomeRun - {}", slug_parts.join(" / "))
            };
            (fname, dev_id, 10)
        }
    };

    Json(json!({
        "FriendlyName": friendly_name,
        "ModelNumber": "HDTC-2US",
        "FirmwareName": "hdhomerun3_atsc",
        "FirmwareVersion": "20200101",
        "DeviceID": device_id,
        "DeviceAuth": "test_auth_token",
        "BaseURL": base_url,
        "LineupURL": format!("{}/lineup.json", base_url),
        "TunerCount": tuner_count
    }))
}

pub async fn lineup_bare(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    lineup_inner(&state, &host, None).await
}

pub async fn lineup_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(channel_profile): Path<String>,
) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    lineup_inner(&state, &host, Some(channel_profile)).await
}

async fn lineup_inner(
    state: &AppState,
    host: &str,
    _channel_profile: Option<String>,
) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, uuid, channel_number, name FROM channels_channel ORDER BY channel_number, id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let lineup: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let id: i64 = r.get("id");
            let num: Option<f64> = r.get("channel_number");
            let guide_num = format_channel_number(num, &id.to_string());
            let name: String = r.get("name");
            json!({
                "GuideNumber": guide_num,
                "GuideName": name,
                "URL": format!("http://{}/proxy/ts/stream/{}", host, r.get::<String, _>("uuid"))
            })
        })
        .collect();
    Json(lineup)
}

pub async fn lineup_status() -> impl IntoResponse {
    Json(json!({
        "ScanInProgress": 0,
        "ScanPossible": 1,
        "Source": "Cable",
        "SourceList": ["Antenna", "Cable"]
    }))
}

pub async fn device_xml(headers: HeaderMap) -> impl IntoResponse {
    let host = host_from_headers(&headers);
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <URLBase>http://{host}</URLBase>
  <device>
    <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>
    <friendlyName>Dispatcharr HDHomeRun</friendlyName>
    <manufacturer>Silicondust</manufacturer>
    <modelName>HDTC-2US</modelName>
    <modelNumber>HDTC-2US</modelNumber>
    <serialNumber>12345678</serialNumber>
    <UDN>uuid:12345678-0000-0000-0000-000000000000</UDN>
  </device>
</root>"#
    );
    (StatusCode::OK, [(header::CONTENT_TYPE, "application/xml")], xml)
}
