//! HDHomeRun emulation, so that Plex, Jellyfin and Emby see a tuner.
//! Paths: /hdhr[/<channel profile>][/output_profile/<id>]/<file>

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

use super::input::Input;
use super::output_api::{base_url, channels};
use crate::auth::AuthUser;
use crate::core_logic::format_channel_number;
use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;

const DEVICE: &str = "SELECT id, friendly_name, device_id, tuner_count FROM hdhr_hdhrdevice";
const FIELDS: &[(&str, &str)] = &[("friendly_name", "friendly_name"), ("device_id", "device_id"), ("tuner_count", "tuner_count")];

pub async fn list_devices(State(s): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(rows(&s.db, &format!("{DEVICE} ORDER BY id"), &[]).await?))
}
pub async fn create_device(State(s): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let id = insert(&s.db, "hdhr_hdhrdevice", &b.v, FIELDS).await?;
    created(row(&s.db, &format!("{DEVICE} WHERE id=?"), &[json!(id)]).await?.unwrap_or(Value::Null))
}
pub async fn edit_device(State(s): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    update(&s.db, "hdhr_hdhrdevice", id, &b.v, FIELDS).await?;
    ok(row(&s.db, &format!("{DEVICE} WHERE id=?"), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Device not found"))?)
}
pub async fn delete_device(State(s): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    exec(&s.db, "DELETE FROM hdhr_hdhrdevice WHERE id=?", &[json!(id)]).await?;
    no_content()
}

/// The setting, or the sum of the provider limits.
async fn tuners(state: &AppState, set: &Value) -> i64 {
    if let Some(n) = as_int(&set["hdhr_tuner_count"]).filter(|n| *n > 0) {
        return n;
    }
    let l = rows(
        &state.db,
        "SELECT CASE WHEN p.is_default=1 THEN a.max_streams ELSE p.max_streams END AS n FROM m3u_m3uaccountprofile p JOIN m3u_m3uaccount a ON a.id=p.m3u_account_id WHERE a.is_active=1 AND a.locked=0 AND p.is_active=1",
        &[],
    )
    .await
    .unwrap_or_default();
    if l.is_empty() || l.iter().any(|r| r["n"].as_i64().unwrap_or(0) <= 0) { 10 } else { l.iter().filter_map(|r| r["n"].as_i64()).sum::<i64>().max(1) }
}

struct Spec { profile: Option<String>, output: Option<i64>, file: String }

fn parse(path: &str) -> Option<Spec> {
    let mut p: Vec<&str> = path.split('/').filter(|x| !x.is_empty()).collect();
    let file = match p.last() {
        Some(l) if matches!(*l, "discover.json" | "lineup.json" | "lineup_status.json" | "lineup.post" | "device.xml") => p.pop()?.to_string(),
        _ => "device.xml".into(),
    };
    let mut output = None;
    if p.len() >= 2 && p[p.len() - 2] == "output_profile" {
        output = Some(p.pop()?.parse().ok()?);
        p.pop();
    }
    (p.len() <= 1).then(|| Spec { profile: p.pop().map(str::to_string), output, file })
}

pub async fn root(state: State<AppState>, h: HeaderMap) -> Result<Response, ApiErr> {
    serve(state, h, Path(String::new())).await
}
pub async fn serve(State(state): State<AppState>, h: HeaderMap, Path(path): Path<String>) -> Result<Response, ApiErr> {
    let s = parse(&path).ok_or_else(|| ApiErr::not_found("Not found"))?;
    let host = base_url(&h);
    let set = settings::group(&state, "stream_settings").await;
    let mut base = format!("{host}/hdhr");
    let mut tag = String::new();
    if let Some(p) = &s.profile {
        base += &format!("/{}", url::form_urlencoded::byte_serialize(p.as_bytes()).collect::<String>().replace('+', "%20"));
        tag += &format!("-{p}");
    }
    if let Some(o) = s.output {
        base += &format!("/output_profile/{o}");
        tag += &format!("-{o}");
    }
    let dev = row(&state.db, &format!("{DEVICE} ORDER BY id LIMIT 1"), &[]).await?;
    let own = dev.filter(|_| tag.is_empty());
    let id = own.as_ref().map(|d| text(d, "device_id").to_string()).unwrap_or_else(|| if tag.is_empty() { "12345678".into() } else { format!("dispatcharr-hdhr{tag}") });
    let name = own.as_ref().map(|d| text(d, "friendly_name").to_string()).unwrap_or_else(|| if tag.is_empty() { "Dispatcharr HDHomeRun".into() } else { format!("Dispatcharr HDHomeRun - {}", tag.trim_start_matches('-')) });
    let v = match s.file.as_str() {
        "discover.json" => json!({
            "FriendlyName": name, "ModelNumber": "HDTC-2US", "FirmwareName": "hdhomerun3_atsc", "FirmwareVersion": "20200101", "DeviceID": id, "DeviceAuth": "test_auth_token",
            "BaseURL": base, "LineupURL": format!("{base}/lineup.json"), "TunerCount": tuners(&state, &set).await
        }),
        "lineup_status.json" | "lineup.post" => json!({ "ScanInProgress": 0, "ScanPossible": 0, "Source": "Cable", "SourceList": ["Cable"] }),
        "lineup.json" => {
            let mut q = Vec::new();
            if let Some(o) = s.output.or(as_int(&set["hdhr_output_profile_id"])) { q.push(format!("output_profile={o}")); }
            if set["hdhr_output_format"] == "fmp4" { q.push("output_format=fmp4".into()); }
            let q = if q.is_empty() { String::new() } else { format!("?{}", q.join("&")) };
            json!(channels(&state, s.profile.as_deref(), None).await?.iter().map(|c| json!({
                "GuideNumber": format_channel_number(as_float(&c["number"]), &c["id"].to_string()), "GuideName": c["name"], "URL": format!("{host}/proxy/ts/stream/{}{q}", text(c, "uuid"))
            })).collect::<Vec<_>>())
        }
        _ => {
            let e = |s: &str| s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
            let x = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<root xmlns=\"urn:schemas-upnp-org:device-1-0\">\n  <specVersion><major>1</major><minor>0</minor></specVersion>\n  <URLBase>{}</URLBase>\n  <device>\n    <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>\n    <friendlyName>{}</friendlyName>\n    <manufacturer>Silicondust</manufacturer>\n    <modelName>HDTC-2US</modelName>\n    <modelNumber>HDTC-2US</modelNumber>\n    <serialNumber>{1}</serialNumber>\n    <UDN>uuid:{}</UDN>\n  </device>\n</root>\n",
                e(&base), e(&name), e(&id)
            );
            return Ok((StatusCode::OK, [(header::CONTENT_TYPE, "application/xml")], x).into_response());
        }
    };
    Ok(Json(v).into_response())
}

#[cfg(test)]
mod tests {
    use super::parse;
    #[test]
    fn paths() {
        let s = parse("My TV/output_profile/3/lineup.json").unwrap();
        assert_eq!((s.profile.as_deref(), s.output, s.file.as_str()), (Some("My TV"), Some(3), "lineup.json"));
        assert_eq!(parse("discover.json").unwrap().profile, None);
        assert_eq!(parse("Kids").unwrap().file, "device.xml");
        assert_eq!(parse("output_profile/2/discover.json").unwrap().output, Some(2));
        assert!(parse("a/b/lineup.json").is_none());
    }
}
