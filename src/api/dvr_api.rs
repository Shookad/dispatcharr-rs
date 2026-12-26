//! Recordings, recurring rules and series rules.

use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use std::path::PathBuf;

use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::sqlj::*;
use crate::state::AppState;
use crate::{dvr, settings};

const DONE: &[&str] = &["completed", "stopped", "interrupted", "failed"];

async fn fetch(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    let mut out = rows(
        &state.db,
        &format!(
            r#"SELECT r.id, r.channel_id AS channel, r.start_time AS "t:start_time", r.end_time AS "t:end_time", NULL AS task_id, r.status, r.file_path, r.custom_properties AS "j:custom_properties"
             FROM channels_recording r WHERE {cond} ORDER BY r.start_time"#
        ),
        &[],
    )
    .await?;
    for r in &mut out {
        let status = r["status"].take();
        let path = r["file_path"].take();
        let id = r["id"].as_i64().unwrap_or(0);
        if !r["custom_properties"].is_object() {
            r["custom_properties"] = json!({});
        }
        let cp = &mut r["custom_properties"];
        if status == "recording" && dvr::work_dir(state, id).join("index.m3u8").exists() {
            cp["file_url"] = json!(format!("/api/channels/recordings/{id}/hls/index.m3u8"));
        } else if path.as_str().is_some_and(|p| !p.is_empty()) {
            cp["file_url"] = json!(format!("/api/channels/recordings/{id}/file/"));
            cp["file_path"] = path;
        }
        // The UI treats a missing status as "scheduled".
        if status != "scheduled" {
            cp["status"] = status;
        } else if let Some(o) = cp.as_object_mut() {
            o.remove("status");
        }
        if let Some(o) = r.as_object_mut() {
            o.remove("status");
            o.remove("file_path");
        }
    }
    Ok(out)
}
async fn one(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch(state, &format!("r.id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Recording not found"))
}
/// Status as the UI sees it; empty for a scheduled recording.
fn status_of(r: &Value) -> &str {
    text(&r["custom_properties"], "status")
}

fn scope(u: &AuthUser) -> String {
    if u.is_admin() { "1".into() } else { format!("r.channel_id IN (SELECT v.id FROM v_channel v WHERE {})", super::channels_api::user_scope(u)) }
}

pub async fn list(State(state): State<AppState>, u: AuthUser, q: Qs) -> ApiResult {
    let guide = if q.flag("for_guide") { format!(" AND r.status IN ('scheduled','recording') AND r.end_time>'{}'", now_db()) } else { String::new() };
    ok(json!(fetch(&state, &format!("{}{guide}", scope(&u))).await?))
}
pub async fn get(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(fetch(&state, &format!("r.id={id} AND {}", scope(&u))).await?.pop().ok_or_else(|| ApiErr::not_found("Recording not found"))?)
}

fn time_of(v: &Value, k: &str) -> Result<Option<chrono::DateTime<Utc>>, ApiErr> {
    match v.get(k).and_then(Value::as_str) {
        None => Ok(None),
        Some(s) => parse_time(s).map(Some).ok_or_else(|| ApiErr::bad(format!("{k} is not a valid time"))),
    }
}

pub async fn create(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let ch = b.v.get("channel").or(b.v.get("channel_id")).and_then(as_int).ok_or_else(|| ApiErr::bad("channel is required"))?;
    let (Some(s), Some(e)) = (time_of(&b.v, "start_time")?, time_of(&b.v, "end_time")?) else {
        return Err(ApiErr::bad("start_time and end_time are required"));
    };
    let now = Utc::now();
    if e <= s || e <= now {
        return Err(ApiErr::bad("The end time must be after the start time and in the future"));
    }
    let mut cp = b.v.get("custom_properties").filter(|c| c.is_object()).cloned().unwrap_or(json!({}));
    if let Some(o) = cp.as_object_mut() {
        for k in ["status", "file_url", "file_path", "output_file_url"] {
            o.remove(k);
        }
    }
    let id = dvr::add(&state, ch, s, e, cp).await?;
    created(one(&state, id).await?)
}

pub async fn edit(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let old = one(&state, id).await?;
    if DONE.contains(&status_of(&old)) && (b.v.get("start_time").is_some() || b.v.get("end_time").is_some()) {
        return Err(ApiErr::bad("This recording has already ended"));
    }
    let s = time_of(&b.v, "start_time")?.or(parse_time(text(&old, "start_time")));
    let e = time_of(&b.v, "end_time")?.or(parse_time(text(&old, "end_time")));
    if let (Some(s), Some(e)) = (s, e) {
        if e <= s {
            return Err(ApiErr::bad("The end time must be after the start time"));
        }
        let ch = b.v.get("channel").and_then(as_int).map(|c| json!(c)).unwrap_or(old["channel"].clone());
        exec(&state.db, "UPDATE channels_recording SET start_time=?, end_time=?, channel_id=? WHERE id=?", &[json!(db_time(s)), json!(db_time(e)), ch, json!(id)]).await?;
    }
    if let Some(cp) = b.v.get("custom_properties").and_then(Value::as_object) {
        let mut cp = cp.clone();
        for k in ["status", "file_url", "file_path", "output_file_url"] {
            cp.remove(k);
        }
        exec(&state.db, "UPDATE channels_recording SET custom_properties=json_patch(custom_properties,?) WHERE id=?", &[Value::Object(cp), json!(id)]).await?;
    }
    state.emit_ws_event("recording_updated", json!({ "recording_id": id }));
    ok(one(&state, id).await?)
}

pub async fn delete(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let r = one(&state, id).await?;
    exec(&state.db, "DELETE FROM channels_recording WHERE id=?", &[json!(id)]).await?;
    // A running recorder notices the missing row, stops and cleans up its parts.
    let root = state.data_dir.join("recordings");
    let file = PathBuf::from(text(&r["custom_properties"], "file_path"));
    if file.starts_with(&root) && !file.components().any(|c| c.as_os_str() == "..") {
        let _ = tokio::fs::remove_file(&file).await;
        let mut dir = file.parent();
        // Remove folders that became empty, up to the recordings folder.
        while let Some(d) = dir.filter(|d| *d != root && d.starts_with(&root)) {
            if tokio::fs::remove_dir(d).await.is_err() {
                break;
            }
            dir = d.parent();
        }
    }
    state.emit_ws_event("recording_cancelled", json!({ "recording_id": id, "was_in_progress": status_of(&r) == "recording" }));
    no_content()
}

pub async fn stop(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let r = one(&state, id).await?;
    if DONE.contains(&status_of(&r)) {
        return Err(ApiErr(StatusCode::CONFLICT, json!({ "success": false, "error": format!("Recording is already {}", status_of(&r)) })));
    }
    exec(&state.db, "UPDATE channels_recording SET status='stopped' WHERE id=?", &[json!(id)]).await?;
    state.emit_ws_event("recording_stopped", json!({ "recording_id": id }));
    ok(json!({ "success": true, "status": "stopped" }))
}

pub async fn extend(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let r = one(&state, id).await?;
    let m = b.v.get("extra_minutes").and_then(as_int).filter(|m| (1..=1440).contains(m)).ok_or_else(|| ApiErr::bad("extra_minutes must be between 1 and 1440"))?;
    if DONE.contains(&status_of(&r)) {
        return Err(ApiErr::bad("This recording has already ended"));
    }
    let end = parse_time(text(&r, "end_time")).unwrap_or_else(Utc::now) + Duration::minutes(m);
    exec(&state.db, "UPDATE channels_recording SET end_time=? WHERE id=?", &[json!(db_time(end)), json!(id)]).await?;
    state.emit_ws_event("recording_extended", json!({ "recording_id": id, "new_end_time": iso(end) }));
    ok(json!({ "success": true, "new_end_time": iso(end) }))
}

pub async fn update_metadata(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let r = one(&state, id).await?;
    let mut p = if r["custom_properties"]["program"].is_object() { r["custom_properties"]["program"].clone() } else { json!({}) };
    for k in ["title", "description"] {
        if let Some(v) = b.v.get(k).and_then(Value::as_str) {
            p[k] = json!(v.trim());
        }
    }
    p["user_edited"] = json!(true);
    exec(&state.db, "UPDATE channels_recording SET title=?, custom_properties=json_set(custom_properties,'$.program',json(?)) WHERE id=?", &[p["title"].clone().as_str().map(|t| json!(t)).unwrap_or(json!("")), p, json!(id)]).await?;
    state.emit_ws_event("recording_updated", json!({ "recording_id": id }));
    ok(json!({ "success": true }))
}

/// Take the poster from the guide entry or the channel logo.
pub async fn refresh_artwork(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let r = one(&state, id).await?;
    let cp = &r["custom_properties"];
    let icon = cp["program"]["custom_properties"]["icon"].as_str().or(cp["poster_url"].as_str()).map(str::to_string);
    let logo = row(&state.db, "SELECT e_logo_id AS id FROM v_channel WHERE id=?", &[r["channel"].clone()]).await?.map(|l| l["id"].clone()).unwrap_or(Value::Null);
    exec(&state.db, "UPDATE channels_recording SET custom_properties=json_patch(custom_properties,?) WHERE id=?", &[json!({ "poster_url": icon, "poster_logo_id": logo }), json!(id)]).await?;
    state.emit_ws_event("recording_updated", json!({ "recording_id": id }));
    ok(json!({ "success": true }))
}

const NO_COMSKIP: &str = "Commercial removal is not available: the comskip program is not part of this server.";
pub async fn comskip(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    one(&state, id).await?;
    Err(ApiErr::unsupported(NO_COMSKIP))
}
pub async fn comskip_config(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let p = state.data_dir.join("comskip/comskip.ini");
    ok(json!({ "path": p.to_string_lossy(), "exists": p.exists() }))
}
pub async fn upload_comskip(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (name, data) = b.file.ok_or_else(|| ApiErr::bad("No file provided"))?;
    if !name.to_lowercase().ends_with(".ini") || data.len() > 1 << 20 {
        return Err(ApiErr::bad("Upload a .ini file of at most 1 MB"));
    }
    let p = state.data_dir.join("comskip/comskip.ini");
    let e = |e: std::io::Error| ApiErr::bad(format!("Could not save the file: {e}"));
    tokio::fs::create_dir_all(state.data_dir.join("comskip")).await.map_err(e)?;
    tokio::fs::write(&p, &data).await.map_err(e)?;
    settings::set_field(&state, "dvr_settings", "comskip_custom_path", json!(p.to_string_lossy())).await?;
    ok(json!({ "success": true, "path": p.to_string_lossy() }))
}

pub async fn bulk_delete_upcoming(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let n = exec(&state.db, "DELETE FROM channels_recording WHERE status='scheduled'", &[]).await?.0;
    state.emit_ws_event("recordings_refreshed", json!({ "removed": n }));
    ok(json!({ "success": true, "removed": n }))
}

// ----------------------------------------------------------------- playback

/// `<video>` elements cannot send headers, so `?token=` is accepted here.
async fn viewer(state: &AppState, headers: &HeaderMap, q: &Qs) -> Option<AuthUser> {
    if let Some(id) = q.s("token").and_then(|t| crate::auth::decode_access_token(t, &state.jwt_secret)) {
        return crate::auth::user_by_id(state, id).await;
    }
    let (mut parts, _) = axum::http::Request::new(()).into_parts();
    parts.headers = headers.clone();
    crate::auth::authenticate_parts(&parts, state).await
}

pub async fn file(State(state): State<AppState>, headers: HeaderMap, Path(id): Path<i64>, q: Qs) -> Response {
    let Some(u) = viewer(&state, &headers, &q).await else { return crate::auth::unauthorized() };
    let r = match fetch(&state, &format!("r.id={id} AND {}", scope(&u))).await {
        Ok(mut v) if !v.is_empty() => v.remove(0),
        _ => return ApiErr::not_found("Recording not found").into_response(),
    };
    let p = PathBuf::from(text(&r["custom_properties"], "file_path"));
    let real = tokio::fs::canonicalize(&p).await.unwrap_or_default();
    let root = tokio::fs::canonicalize(state.data_dir.join("recordings")).await.unwrap_or(state.data_dir.join("recordings"));
    if !real.starts_with(&root) {
        return ApiErr::not_found("The recording file is missing").into_response();
    }
    serve_file(&real, &headers).await
}

/// Send a file, honouring a single byte range so players can seek.
pub async fn serve_file(path: &std::path::Path, headers: &HeaderMap) -> Response {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let Ok(mut f) = tokio::fs::File::open(path).await else { return ApiErr::not_found("File not found").into_response() };
    let size = f.metadata().await.map(|m| m.len()).unwrap_or(0);
    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok()).and_then(|r| byte_range(r, size));
    let (from, to, code) = match range {
        Some(Ok((a, b))) => (a, b, StatusCode::PARTIAL_CONTENT),
        Some(Err(())) => return (StatusCode::RANGE_NOT_SATISFIABLE, [(header::CONTENT_RANGE, format!("bytes */{size}"))]).into_response(),
        None => (0, size.saturating_sub(1), StatusCode::OK),
    };
    let len = if size == 0 { 0 } else { to - from + 1 };
    if f.seek(std::io::SeekFrom::Start(from)).await.is_err() {
        return ApiErr::not_found("File not readable").into_response();
    }
    let mut left = f.take(len);
    let body = async_stream::stream! {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match left.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => yield Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&buf[..n])),
                Err(e) => { yield Err(e); break; }
            }
        }
    };
    let mime = match path.extension().and_then(|e| e.to_str()) { Some("mkv") => "video/x-matroska", Some("mp4") => "video/mp4", Some("ts") => "video/mp2t", _ => "application/octet-stream" };
    let mut r = Response::builder().status(code).header(header::CONTENT_TYPE, mime).header(header::ACCEPT_RANGES, "bytes").header(header::CONTENT_LENGTH, len);
    if code == StatusCode::PARTIAL_CONTENT {
        r = r.header(header::CONTENT_RANGE, format!("bytes {from}-{to}/{size}"));
    }
    r.body(Body::from_stream(body)).unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `None`: ignore the header. `Err`: outside the file.
fn byte_range(h: &str, size: u64) -> Option<Result<(u64, u64), ()>> {
    let (a, b) = h.strip_prefix("bytes=")?.split_once('-')?;
    if b.contains(',') {
        return None;
    }
    if a.is_empty() {
        let n: u64 = b.trim().parse().ok()?;
        return Some(if n == 0 || size == 0 { Err(()) } else { Ok((size.saturating_sub(n), size - 1)) });
    }
    let from: u64 = a.trim().parse().ok()?;
    let to = if b.trim().is_empty() { size.saturating_sub(1) } else { b.trim().parse::<u64>().ok()?.min(size.saturating_sub(1)) };
    Some(if from >= size || to < from { Err(()) } else { Ok((from, to)) })
}

pub async fn hls(State(state): State<AppState>, u: AuthUser, Path((id, seg)): Path<(i64, String)>) -> Response {
    let ok_name = seg == "index.m3u8" || (seg.starts_with("seg_") && seg.ends_with(".ts") && seg[4..seg.len() - 3].bytes().all(|b| b.is_ascii_digit()));
    if !ok_name || !fetch(&state, &format!("r.id={id} AND {}", scope(&u))).await.is_ok_and(|v| !v.is_empty()) {
        return ApiErr::not_found("Recording segment not found").into_response();
    }
    match tokio::fs::read(dvr::work_dir(&state, id).join(&seg)).await {
        Ok(b) => ([(header::CONTENT_TYPE, if seg.ends_with(".m3u8") { "application/vnd.apple.mpegurl" } else { "video/mp2t" }), (header::CACHE_CONTROL, "no-store")], b).into_response(),
        Err(_) => ApiErr::not_found("Recording segment not found").into_response(),
    }
}

// ---------------------------------------------------------- recurring rules

const RULE: &str = r#"SELECT id, channel_id AS channel, days_of_week AS "j:days_of_week", start_time, end_time, enabled AS "b:enabled", name, start_date, end_date,
  created_at AS "t:created_at", updated_at AS "t:updated_at" FROM channels_recurringrecordingrule"#;
const RULE_FIELDS: &[(&str, &str)] = &[
    ("channel", "channel_id"), ("days_of_week", "days_of_week"), ("start_time", "start_time"), ("end_time", "end_time"), ("enabled", "enabled"), ("name", "name"),
    ("start_date", "start_date"), ("end_date", "end_date"), ("now", "updated_at"),
];
async fn rule(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    row(&state.db, &format!("{RULE} WHERE id=?"), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Rule not found"))
}
fn clean_rule(v: &Value, old: &Value) -> Result<Value, ApiErr> {
    let mut b = old.as_object().cloned().unwrap_or_default();
    b.extend(v.as_object().cloned().unwrap_or_default());
    let mut b = Value::Object(b);
    let mut days = int_list(b.get("days_of_week"));
    days.sort();
    days.dedup();
    if days.is_empty() || days.iter().any(|d| !(0..=6).contains(d)) {
        return Err(ApiErr::bad("Select at least one day of the week"));
    }
    b["days_of_week"] = json!(days);
    let (a, z) = dvr::times(&b).ok_or_else(|| ApiErr::bad("start_time and end_time must look like 20:30"))?;
    if a == z {
        return Err(ApiErr::bad("The end time must differ from the start time"));
    }
    if b.get("channel").and_then(as_int).is_none() {
        return Err(ApiErr::bad("channel is required"));
    }
    for k in ["start_date", "end_date"] {
        b[k] = b[k].as_str().and_then(|s| s.get(..10)).map(|s| json!(s)).unwrap_or(Value::Null);
    }
    if let (Some(a), Some(z)) = (b["start_date"].as_str(), b["end_date"].as_str()) {
        if z < a {
            return Err(ApiErr::bad("The end date must not be before the start date"));
        }
    }
    b["name"] = json!(text(&b, "name").trim());
    b["enabled"] = json!(b.get("enabled").is_none_or(truthy));
    b["now"] = json!(now_db());
    Ok(b)
}
pub async fn list_rules(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(rows(&state.db, &format!("{RULE} ORDER BY id"), &[]).await?))
}
pub async fn create_rule(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let id = insert(&state.db, "channels_recurringrecordingrule", &clean_rule(&b.v, &json!({}))?, RULE_FIELDS).await?;
    dvr::sync_rule(&state, id, true).await?;
    created(rule(&state, id).await?)
}
pub async fn edit_rule(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let old = rule(&state, id).await?;
    update(&state.db, "channels_recurringrecordingrule", id, &clean_rule(&b.v, &old)?, RULE_FIELDS).await?;
    dvr::sync_rule(&state, id, true).await?;
    ok(rule(&state, id).await?)
}
pub async fn delete_rule(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    exec(&state.db, "DELETE FROM channels_recurringrecordingrule WHERE id=?", &[json!(id)]).await?;
    dvr::sync_rule(&state, id, true).await?;
    no_content()
}

// ------------------------------------------------------------- series rules

fn source(v: &Value) -> Option<i64> {
    v.get("epg_source_id").and_then(as_int)
}
fn clean_series(v: &Value) -> Result<Value, ApiErr> {
    let mode = |k: &str, d: &str, allowed: &[&str]| -> Result<String, ApiErr> {
        let m = Some(text(v, k).to_lowercase()).filter(|m| !m.is_empty()).unwrap_or(d.into());
        if allowed.contains(&m.as_str()) { Ok(m) } else { Err(ApiErr::bad(format!("{k} must be one of {}", allowed.join(", ")))) }
    };
    if text(v, "title").trim().is_empty() && text(v, "description").trim().is_empty() {
        return Err(ApiErr::bad("A title or description is required"));
    }
    let mut r = json!({
        "tvg_id": text(v, "tvg_id").trim(), "mode": mode("mode", "all", &["all", "new"])?, "title": text(v, "title"),
        "title_mode": mode("title_mode", "exact", &["exact", "contains", "search", "regex"])?, "description": text(v, "description"),
        "description_mode": mode("description_mode", "contains", &["contains", "search", "regex"])?,
    });
    if r["mode"] == "new" && v.get("untagged_is_new").is_some_and(truthy) {
        r["untagged_is_new"] = json!(true);
    }
    if let Some(c) = v.get("channel_id").and_then(as_int) {
        r["channel_id"] = json!(c);
    }
    if let Some(s) = source(v) {
        r["epg_source_id"] = json!(s);
    }
    Ok(r)
}
async fn save_rules(state: &AppState, r: &[Value]) -> Result<(), ApiErr> {
    Ok(settings::set_field(state, "dvr_settings", "series_rules", json!(r)).await?)
}
pub async fn list_series(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!({ "rules": dvr::rules(&state).await }))
}
pub async fn create_series(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let new = clean_series(&b.v)?;
    dvr::matches(&state, &new, 1).await?; // Rejects patterns that do not compile.
    let mut all = dvr::rules(&state).await;
    let same = |r: &Value, s: Option<i64>| r["tvg_id"] == new["tvg_id"] && r["title"] == new["title"] && source(r) == s;
    let at = all.iter().position(|r| same(r, source(&new))).or_else(|| all.iter().position(|r| same(r, None)));
    match at {
        Some(i) => all[i] = new,
        None => all.push(new),
    }
    save_rules(&state, &all).await?;
    ok(json!({ "success": true, "rules": all }))
}

async fn drop_future(state: &AppState, tvg: &str, title: &str, src: Option<i64>) -> Result<u64, ApiErr> {
    let (mut w, mut p) = ("status='scheduled' AND json_extract(custom_properties,'$.program') IS NOT NULL".to_string(), vec![]);
    if !tvg.is_empty() {
        w += " AND json_extract(custom_properties,'$.program.tvg_id')=?";
        p.push(json!(tvg));
    }
    if !title.is_empty() {
        w += " AND (json_extract(custom_properties,'$.program.title')=? COLLATE NOCASE OR json_extract(custom_properties,'$.rule.title')=?)";
        p.extend([json!(title), json!(title)]);
    }
    if let Some(s) = src {
        w += &format!(" AND COALESCE(json_extract(custom_properties,'$.program.epg_source_id'),{s})={s}");
    }
    let n = exec(&state.db, &format!("DELETE FROM channels_recording WHERE {w}"), &p).await?.0;
    state.emit_ws_event("recordings_refreshed", json!({ "removed": n }));
    Ok(n)
}
pub async fn delete_series(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (tvg, title, src) = (q.s("tvg_id").unwrap_or(""), q.get("title").cloned(), q.int("epg_source_id"));
    let (gone, keep): (Vec<Value>, Vec<Value>) = dvr::rules(&state).await.into_iter().partition(|r| {
        text(r, "tvg_id") == tvg && title.as_ref().is_none_or(|t| text(r, "title") == t) && (src.is_none() || source(r).is_none() || source(r) == src)
    });
    save_rules(&state, &keep).await?;
    let mut n = 0;
    for r in &gone {
        // Only recordings this rule created, unless it names a series.
        if !text(r, "tvg_id").is_empty() || !text(r, "title").is_empty() {
            n += drop_future(&state, text(r, "tvg_id"), text(r, "title"), src).await?;
        }
    }
    ok(json!({ "success": true, "rules": keep, "removed": n }))
}
pub async fn preview(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let r = clean_series(&b.v)?;
    let limit = b.v.get("limit").and_then(as_int).unwrap_or(25).clamp(1, 100) as usize;
    let tvg = text(&r, "tvg_id");
    if !tvg.is_empty() && int(&state.db, "SELECT COUNT(*) FROM epg_epgdata WHERE tvg_id=?", &[json!(tvg)]).await? == 0 {
        return ok(json!({ "matches": [], "total": 0, "limit": limit, "epg_found": false, "status": "no_epg_match" }));
    }
    let mut m = dvr::matches(&state, &r, limit).await?;
    let total = m.len();
    m.truncate(limit);
    for x in &mut m {
        if let Some(o) = x.as_object_mut() {
            o.remove("cp");
            o.remove("epg_id");
        }
    }
    ok(json!({ "matches": m, "total": total, "limit": limit, "epg_found": true, "warn": total > 50 }))
}
pub async fn evaluate(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = dvr::evaluate(&state, Some(text(&b.v, "tvg_id")).filter(|t| !t.is_empty())).await?;
    ok(json!({ "success": true, "scheduled": n, "details": [] }))
}
pub async fn bulk_remove(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (tvg, title) = (text(&b.v, "tvg_id").trim(), text(&b.v, "title"));
    if tvg.is_empty() && title.is_empty() {
        return Err(ApiErr::bad("tvg_id or title is required"));
    }
    let title = if matches!(text(&b.v, "scope"), "" | "title") { title } else { "" };
    if tvg.is_empty() && title.is_empty() {
        return Err(ApiErr::bad("tvg_id is required for this scope"));
    }
    let n = drop_future(&state, tvg, title, source(&b.v)).await?;
    ok(json!({ "success": true, "removed": n }))
}

#[cfg(test)]
mod tests {
    use super::byte_range;
    #[test]
    fn ranges() {
        assert_eq!(byte_range("bytes=0-", 100), Some(Ok((0, 99))));
        assert_eq!(byte_range("bytes=10-19", 100), Some(Ok((10, 19))));
        assert_eq!(byte_range("bytes=-5", 100), Some(Ok((95, 99))));
        assert_eq!(byte_range("bytes=100-", 100), Some(Err(())));
        assert_eq!(byte_range("items=1-2", 100), None);
    }
}
