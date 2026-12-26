//! Playlists, XMLTV and the Xtream Codes API for players.

use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

use super::channels_api::user_scope;
use super::epg_api::filler;
use super::input::Qs;
use super::vod_api;
use crate::auth::{authorize_xc, AuthUser};
use crate::core_logic::format_channel_number;
use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;
use crate::vod_sync;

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

fn enc(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}
fn xml(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 8);
    for c in s.chars() {
        match c {
            '&' => o += "&amp;",
            '<' => o += "&lt;",
            '>' => o += "&gt;",
            '"' => o += "&quot;",
            '\'' => o += "&apos;",
            // Not allowed in XML 1.0, even escaped.
            c if (c as u32) < 32 && !matches!(c, '\n' | '\r' | '\t') || matches!(c, '\u{fffe}' | '\u{ffff}') => {}
            c => o.push(c),
        }
    }
    o
}
/// Attribute text in a playlist: no quotes and no line breaks.
fn attr(s: &str) -> String {
    s.replace('"', "'").replace(['\n', '\r'], " ")
}

/// Visible channels for a player: a channel profile by name and/or a user.
pub async fn channels(state: &AppState, profile: Option<&str>, user: Option<&AuthUser>) -> Result<Vec<Value>, ApiErr> {
    let mut w = vec!["v.hidden_from_output=0".to_string()];
    let mut p = vec![];
    if let Some(n) = profile {
        let id = ids(&state.db, "SELECT id FROM channels_channelprofile WHERE name=? COLLATE NOCASE", &[json!(n)]).await?.pop().ok_or_else(|| ApiErr::not_found("Channel profile not found"))?;
        w.push("EXISTS (SELECT 1 FROM channels_channelprofile_membership m WHERE m.channel_id=v.id AND m.channel_profile_id=? AND m.enabled=1)".into());
        p.push(json!(id));
    }
    if let Some(u) = user {
        w.push(user_scope(u));
    }
    Ok(rows(
        &state.db,
        &format!(
            r#"SELECT v.id, v.uuid, v.e_number AS number, v.e_name AS name, v.e_tvg_id AS tvg_id, v.e_tvc AS tvc, v.e_epg_id AS epg_id, v.e_logo_id AS logo_id, l.url AS logo_url, v.e_group_id AS group_id, g.name AS group_name,
             v.is_adult AS "b:is_adult", v.e_is_radio AS "b:is_radio", v.is_catchup AS "b:is_catchup", v.catchup_days, s.source_type, s.custom_properties AS "j:epg_props", d.icon_url AS epg_icon
             FROM v_channel v LEFT JOIN channels_channelgroup g ON g.id=v.e_group_id LEFT JOIN channels_logo l ON l.id=v.e_logo_id
             LEFT JOIN epg_epgdata d ON d.id=v.e_epg_id LEFT JOIN epg_epgsource s ON s.id=d.epg_source_id WHERE {} ORDER BY v.e_number IS NULL, v.e_number, v.id"#,
            w.join(" AND ")
        ),
        &p,
    )
    .await?)
}

/// The id that links playlist entries to guide channels.
fn guide_id(c: &Value, source: &str) -> String {
    let own = match source { "tvg_id" => text(c, "tvg_id"), "gracenote" => text(c, "tvc"), _ => "" };
    if !own.is_empty() {
        return own.to_string();
    }
    format_channel_number(as_float(&c["number"]), &c["id"].to_string())
}
fn logo(base: &str, c: &Value, cached: bool) -> String {
    let u = text(c, "logo_url");
    match c["logo_id"].as_i64() {
        Some(id) if cached || !u.starts_with("http") => format!("{base}/api/channels/logos/{id}/cache/"),
        _ => u.to_string(),
    }
}

// ---------------------------------------------------------------- playlist

async fn playlist(state: &AppState, headers: &HeaderMap, q: &Qs, profile: Option<&str>, xc: Option<(&AuthUser, &str, &str)>) -> Result<Response, ApiErr> {
    let base = base_url(headers);
    let list = channels(state, profile, xc.map(|x| x.0)).await?;
    let source = q.s("tvg_id_source").unwrap_or("channel_number").to_lowercase();
    let cached = q.s("cachedlogos").is_none_or(|v| !v.eq_ignore_ascii_case("false"));
    let direct: HashMap<i64, String> = if q.flag("direct") && xc.is_none() {
        rows(
            &state.db,
            "SELECT cs.channel_id AS c, s.url FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id LEFT JOIN m3u_m3uaccount a ON a.id=s.m3u_account_id
             WHERE s.url<>'' AND (a.id IS NULL OR a.is_active=1) ORDER BY cs.\"order\" DESC, cs.id DESC",
            &[],
        )
        .await?
        .into_iter()
        .filter_map(|r| Some((r["c"].as_i64()?, r["url"].as_str()?.to_string())))
        .collect()
    } else {
        HashMap::new()
    };
    let mut tail = Vec::new();
    for k in ["output_format", "output_profile"] {
        if let Some(v) = q.s(k) { tail.push(format!("{k}={}", enc(v))); }
    }
    let tail = if tail.is_empty() { String::new() } else { format!("?{}", tail.join("&")) };
    let mut guide_q: Vec<String> = ["tvg_id_source", "cachedlogos", "days", "prev_days"].iter().filter_map(|k| q.s(k).map(|v| format!("{k}={}", enc(v)))).collect();
    let guide = match xc {
        Some((_, u, p)) => {
            guide_q.splice(0..0, [format!("username={}", enc(u)), format!("password={}", enc(p))]);
            format!("{base}/xmltv.php?{}", guide_q.join("&"))
        }
        None => {
            let p = profile.map(|p| format!("/{}", enc(p).replace('+', "%20"))).unwrap_or_default();
            format!("{base}/output/epg{p}{}{}", if guide_q.is_empty() { "" } else { "?" }, guide_q.join("&"))
        }
    };
    let archive = xc.is_some() && truthy(&settings::group(state, "system_settings").await["catchup_enabled"]);
    let mut o = format!("#EXTM3U x-tvg-url=\"{guide}\" url-tvg=\"{guide}\"{}\n", if archive { " catchup-timezone=\"UTC\"" } else { "" });
    for c in &list {
        let name = text(c, "name").replace(['\n', '\r'], " ");
        o += &format!("#EXTINF:-1 tvg-id=\"{}\" tvg-name=\"{}\"", attr(&guide_id(c, &source)), attr(&name));
        let n = format_channel_number(as_float(&c["number"]), "");
        if !n.is_empty() { o += &format!(" tvg-chno=\"{n}\""); }
        let l = logo(&base, c, cached);
        if !l.is_empty() { o += &format!(" tvg-logo=\"{}\"", attr(&l)); }
        if !text(c, "tvc").is_empty() { o += &format!(" tvc-guide-stationid=\"{}\"", attr(text(c, "tvc"))); }
        if truthy(&c["is_radio"]) { o += " radio=\"true\""; }
        let id = c["id"].as_i64().unwrap_or(0);
        if let (true, true, Some((_, u, p))) = (archive, truthy(&c["is_catchup"]), xc) {
            o += &format!(
                " catchup=\"default\" catchup-days=\"{}\" catchup-source=\"{base}/streaming/timeshift.php?username={}&password={}&stream={id}&start={{Y}}-{{m}}-{{d}}:{{H}}-{{M}}&duration={{duration:60}}\"",
                c["catchup_days"], enc(u), enc(p)
            );
        }
        o += &format!(" group-title=\"{}\"", attr(c["group_name"].as_str().unwrap_or("Default")));
        let url = match (xc, direct.get(&id)) {
            (Some((_, u, p)), _) => format!("{base}/live/{}/{}/{id}.ts{tail}", enc(u), enc(p)),
            (_, Some(d)) => d.clone(),
            _ => format!("{base}/proxy/ts/stream/{}{tail}", text(c, "uuid")),
        };
        o += &format!(",{name}\n{url}\n");
    }
    Ok(([(header::CONTENT_TYPE, "audio/x-mpegurl; charset=utf-8"), (header::CONTENT_DISPOSITION, "attachment; filename=\"channels.m3u\"")], o).into_response())
}
pub async fn m3u(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Result<Response, ApiErr> {
    playlist(&s, &h, &q, None, None).await
}
pub async fn m3u_profile(State(s): State<AppState>, h: HeaderMap, Path(p): Path<String>, q: Qs) -> Result<Response, ApiErr> {
    playlist(&s, &h, &q, Some(&p), None).await
}

// ------------------------------------------------------------------- guide

fn stamp(t: DateTime<Utc>) -> String {
    t.format("%Y%m%d%H%M%S +0000").to_string()
}

fn programme(id: &str, s: DateTime<Utc>, e: DateTime<Utc>, p: &Value) -> String {
    let cp = &p["cp"];
    let mut o = format!("  <programme start=\"{}\" stop=\"{}\" channel=\"{}\">\n    <title>{}</title>\n", stamp(s), stamp(e), xml(id), xml(text(p, "title")));
    let mut tag = |t: &str, v: &str| if !v.is_empty() { o += &format!("    <{t}>{}</{t}>\n", xml(v)) };
    tag("sub-title", text(p, "sub_title"));
    tag("desc", text(p, "description"));
    let strs = |v: &Value| v.as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_string).collect::<Vec<_>>();
    let c = &cp["credits"];
    if c.is_object() {
        o += "    <credits>\n";
        for k in ["director", "actor", "writer", "adapter", "producer", "composer", "editor", "presenter", "commentator", "guest"] {
            for x in c[k].as_array().into_iter().flatten() {
                match x {
                    Value::String(n) => o += &format!("      <{k}>{}</{k}>\n", xml(n)),
                    x => {
                        let role = x["role"].as_str().map(|r| format!(" role=\"{}\"", xml(r))).unwrap_or_default();
                        o += &format!("      <{k}{role}>{}</{k}>\n", xml(text(x, "name")));
                    }
                }
            }
        }
        o += "    </credits>\n";
    }
    let mut tag = |t: &str, v: &str| if !v.is_empty() { o += &format!("    <{t}>{}</{t}>\n", xml(v)) };
    tag("date", text(cp, "date"));
    for x in strs(&cp["categories"]) { tag("category", &x); }
    for x in strs(&cp["keywords"]) { tag("keyword", &x); }
    tag("language", text(cp, "language"));
    let icon = p["icon"].as_str().or(cp["icon"].as_str()).unwrap_or("");
    if !icon.is_empty() { o += &format!("    <icon src=\"{}\"/>\n", xml(icon)); }
    if !text(cp, "country").is_empty() { o += &format!("    <country>{}</country>\n", xml(text(cp, "country"))); }
    let (sn, en) = (as_int(&cp["season"]), as_int(&cp["episode"]));
    if sn.is_some() || en.is_some() {
        let z = |n: Option<i64>| n.map(|n| (n - 1).max(0).to_string()).unwrap_or_default();
        o += &format!("    <episode-num system=\"xmltv_ns\">{}.{}.</episode-num>\n", z(sn), z(en));
    }
    let on = Some(text(cp, "onscreen_episode").to_string()).filter(|x| !x.is_empty()).or_else(|| Some(format!("S{:02}E{:02}", sn?, en?)));
    if let Some(x) = on { o += &format!("    <episode-num system=\"onscreen\">{}</episode-num>\n", xml(&x)); }
    if !text(cp, "dd_progid").is_empty() { o += &format!("    <episode-num system=\"dd_progid\">{}</episode-num>\n", xml(text(cp, "dd_progid"))); }
    if let Some(q) = cp["video"]["quality"].as_str() { o += &format!("    <video><quality>{}</quality></video>\n", xml(q)); }
    if truthy(&cp["previously_shown"]) { o += "    <previously-shown/>\n"; }
    if truthy(&cp["premiere"]) { o += &format!("    <premiere>{}</premiere>\n", xml(text(cp, "premiere_text"))); }
    if truthy(&cp["new"]) { o += "    <new/>\n"; }
    if truthy(&cp["live"]) { o += "    <live/>\n"; }
    if let Some(r) = cp["rating"].as_str() {
        o += &format!("    <rating{}><value>{}</value></rating>\n", cp["rating_system"].as_str().map(|s| format!(" system=\"{}\"", xml(s))).unwrap_or_default(), xml(r));
    }
    for s in cp["star_ratings"].as_array().into_iter().flatten() {
        o += &format!("    <star-rating><value>{}</value></star-rating>\n", xml(text(s, "value")));
    }
    o + "  </programme>\n"
}

struct Window { from: DateTime<Utc>, to: Option<DateTime<Utc>>, filler_to: DateTime<Utc> }

async fn window(state: &AppState, q: &Qs, user: Option<&AuthUser>) -> Window {
    let s = settings::group(state, "epg_settings").await;
    let cp = match user {
        Some(u) => row(&state.db, r#"SELECT custom_properties AS "j:cp" FROM accounts_user WHERE id=?"#, &[json!(u.id)]).await.ok().flatten().map(|r| r["cp"].clone()).unwrap_or(Value::Null),
        None => Value::Null,
    };
    let pick = |k: &str, own: &str, d: &str| q.int(k).or(as_int(&cp[own])).or(as_int(&s[d])).unwrap_or(0);
    let days = pick("days", "epg_days", "epg_default_days").clamp(0, 30);
    let prev = pick("prev_days", "epg_prev_days", "epg_default_prev_days").clamp(0, 30);
    let now = Utc::now();
    Window { from: now - Duration::days(prev), to: (days > 0).then(|| now + Duration::days(days)), filler_to: now + Duration::days(if days > 0 { days } else { 3 }) }
}

const PROGRAMMES: &str = r#"SELECT id, title, sub_title, description, icon_url AS icon, start_time AS s, end_time AS e, custom_properties AS "j:cp" FROM epg_programdata WHERE epg_id=? AND end_time>? AND start_time<? ORDER BY start_time"#;

/// A channel's programmes in a time window; placeholders if it has no guide.
async fn schedule(state: &AppState, c: &Value, w: &Window) -> Vec<(DateTime<Utc>, DateTime<Utc>, Value)> {
    if c["epg_id"].is_null() || c["source_type"] == "dummy" {
        let props = (c["source_type"] == "dummy").then_some(&c["epg_props"]);
        return filler(text(c, "name"), props, w.from, w.filler_to).into_iter().map(|f| (f.start, f.end, json!({ "id": f.start.timestamp(), "title": f.title, "description": f.description }))).collect();
    }
    let to = w.to.map(db_time).unwrap_or_else(|| "9999".into());
    rows(&state.db, PROGRAMMES, &[c["epg_id"].clone(), json!(db_time(w.from)), json!(to)]).await.unwrap_or_default().into_iter().filter_map(|p| Some((parse_time(text(&p, "s"))?, parse_time(text(&p, "e"))?, p))).collect()
}

/// Written while it is sent, so a large guide needs little memory.
async fn guide(state: &AppState, headers: &HeaderMap, q: &Qs, profile: Option<&str>, user: Option<&AuthUser>) -> Result<Response, ApiErr> {
    let mut list = channels(state, profile, user).await?;
    let source = q.s("tvg_id_source").unwrap_or("channel_number").to_lowercase();
    let cached = q.s("cachedlogos").is_none_or(|v| !v.eq_ignore_ascii_case("false"));
    let (base, w, state) = (base_url(headers), window(state, q, user).await, state.clone());
    let mut seen = HashSet::new();
    list.retain(|c| seen.insert(guide_id(c, &source)));
    let stream = async_stream::stream! {
        let mut o = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<tv generator-info-name=\"Dispatcharr\" generator-info-url=\"https://github.com/Dispatcharr/Dispatcharr\">\n");
        for c in &list {
            o += &format!("  <channel id=\"{}\">\n    <display-name>{}</display-name>\n", xml(&guide_id(c, &source)), xml(text(c, "name")));
            let l = logo(&base, c, cached);
            if !l.is_empty() { o += &format!("    <icon src=\"{}\"/>\n", xml(&l)); }
            o += "  </channel>\n";
        }
        for c in &list {
            let id = guide_id(c, &source);
            for (s, e, p) in schedule(&state, c, &w).await { o += &programme(&id, s, e, &p); }
            if o.len() > 64 * 1024 { yield Ok::<_, std::io::Error>(std::mem::take(&mut o)); }
        }
        yield Ok(o + "</tv>\n");
    };
    Ok(([(header::CONTENT_TYPE, "application/xml; charset=utf-8"), (header::CONTENT_DISPOSITION, "attachment; filename=\"Dispatcharr.xml\"")], Body::from_stream(stream)).into_response())
}
pub async fn epg(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Result<Response, ApiErr> {
    guide(&s, &h, &q, None, None).await
}
pub async fn epg_profile(State(s): State<AppState>, h: HeaderMap, Path(p): Path<String>, q: Qs) -> Result<Response, ApiErr> {
    guide(&s, &h, &q, Some(&p), None).await
}

// ------------------------------------------------------------ Xtream Codes

async fn xc_user(state: &AppState, q: &Qs) -> Option<AuthUser> {
    authorize_xc(state, q.s("username")?, q.s("password")?).await
}
fn denied() -> Response {
    (StatusCode::UNAUTHORIZED, Json(json!({ "user_info": { "auth": 0 }, "error": "Unauthorized" }))).into_response()
}
pub async fn xc_get(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Response {
    let Some(u) = xc_user(&s, &q).await else { return denied() };
    playlist(&s, &h, &q, None, Some((&u, q.s("username").unwrap_or(""), q.s("password").unwrap_or("")))).await.into_response()
}
pub async fn xc_xmltv(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Response {
    let Some(u) = xc_user(&s, &q).await else { return denied() };
    guide(&s, &h, &q, None, Some(&u)).await.into_response()
}

/// Whole channel numbers for players, unique within the list.
fn whole_numbers(list: &[Value]) -> HashMap<i64, i64> {
    let (mut out, mut used) = (HashMap::new(), HashSet::new());
    for whole in [true, false] {
        for c in list {
            let n = as_float(&c["number"]);
            if n.is_some_and(|n| n.fract() == 0.0) != whole { continue; }
            let mut n = n.map(|n| n as i64).unwrap_or(1);
            while !used.insert(n) { n += 1; }
            out.insert(c["id"].as_i64().unwrap_or(0), n);
        }
    }
    out
}
fn unix(v: &Value) -> String {
    v.as_str().and_then(parse_time).map(|t| t.timestamp()).unwrap_or(0).to_string()
}
fn five(v: &Value) -> f64 {
    (as_float(v).unwrap_or(0.0) * 50.0).round() / 100.0
}

async fn live_categories(state: &AppState, u: &AuthUser) -> ApiResultV {
    let g = rows(&state.db, &format!("SELECT id, name FROM channels_channelgroup g WHERE id IN (SELECT v.e_group_id FROM v_channel v WHERE v.hidden_from_output=0 AND {}) ORDER BY sort_order IS NULL, sort_order, name COLLATE NOCASE", user_scope(u)), &[]).await?;
    let mut l: Vec<Value> = g.iter().map(|g| json!({ "category_id": g["id"].to_string(), "category_name": g["name"], "parent_id": 0 })).collect();
    if int(&state.db, &format!("SELECT COUNT(*) FROM v_channel v WHERE v.hidden_from_output=0 AND v.e_group_id IS NULL AND {}", user_scope(u)), &[]).await? > 0 {
        l.push(json!({ "category_id": "0", "category_name": "Default Group", "parent_id": 0 }));
    }
    Ok(json!(l))
}
type ApiResultV = Result<Value, ApiErr>;

async fn live_streams(state: &AppState, h: &HeaderMap, u: &AuthUser, cat: Option<i64>) -> ApiResultV {
    let base = base_url(h);
    let archive = truthy(&settings::group(state, "system_settings").await["catchup_enabled"]);
    let list = channels(state, None, Some(u)).await?;
    let nums = whole_numbers(&list);
    Ok(json!(list
        .iter()
        .filter(|c| cat.is_none_or(|k| c["group_id"].as_i64().unwrap_or(0) == k))
        .map(|c| {
            let id = c["id"].as_i64().unwrap_or(0);
            let g = c["group_id"].as_i64().unwrap_or(0);
            let l = logo(&base, c, true);
            let a = archive && truthy(&c["is_catchup"]);
            json!({
                "num": nums.get(&id), "name": c["name"], "stream_type": if truthy(&c["is_radio"]) { "radio_streams" } else { "live" }, "stream_id": id, "stream_icon": l,
                "epg_channel_id": guide_id(c, "channel_number"), "added": "0", "is_adult": truthy(&c["is_adult"]) as i64, "category_id": g.to_string(), "category_ids": [g], "custom_sid": "",
                "tv_archive": a as i64, "direct_source": "", "tv_archive_duration": if a { c["catchup_days"].clone() } else { json!(0) }
            })
        })
        .collect::<Vec<_>>()))
}

async fn short_epg(state: &AppState, q: &Qs, u: &AuthUser, short: bool) -> ApiResultV {
    let id = q.int("stream_id").ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let c = channels(state, None, Some(u)).await?.into_iter().find(|c| c["id"] == id).ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let now = Utc::now();
    let archive = truthy(&c["is_catchup"]) && truthy(&settings::group(state, "system_settings").await["catchup_enabled"]);
    let days = c["catchup_days"].as_i64().unwrap_or(0);
    let mut w = window(state, q, Some(u)).await;
    if short { w.from = now; } else if archive { w.from = w.from.min(now - Duration::days(days)); }
    let mut l = schedule(state, &c, &w).await;
    if short { l.truncate(q.int("limit").unwrap_or(4).clamp(1, 100) as usize); }
    let b64 = |v: &Value| base64::engine::general_purpose::STANDARD.encode(v.as_str().unwrap_or(""));
    let gid = guide_id(&c, "channel_number");
    Ok(json!({ "epg_listings": l.iter().map(|(s, e, p)| {
        let mut o = json!({
            "id": p["id"].to_string(), "epg_id": c["epg_id"].to_string(), "title": b64(&p["title"]), "lang": "", "start": s.format("%Y-%m-%d %H:%M:%S").to_string(), "end": e.format("%Y-%m-%d %H:%M:%S").to_string(),
            "description": b64(&p["description"]), "channel_id": gid, "start_timestamp": s.timestamp().to_string(), "stop_timestamp": e.timestamp().to_string(), "stream_id": id.to_string()
        });
        if !short {
            o["now_playing"] = json!((*s <= now && *e > now) as i64);
            o["has_archive"] = json!((archive && *e < now && *s > now - Duration::days(days)) as i64);
        }
        o
    }).collect::<Vec<_>>() }))
}

async fn vod_categories(state: &AppState, u: &AuthUser, kind: &str) -> ApiResultV {
    let t = if kind == "movie" { "vod_movie" } else { "vod_series" };
    let sc = vod_api::scope(state, u, t).await;
    let l = rows(&state.db, &format!("SELECT id, name FROM vod_vodcategory WHERE category_type=? AND id IN (SELECT category_id FROM {t} x WHERE {sc}) ORDER BY name COLLATE NOCASE"), &[json!(kind)]).await?;
    Ok(json!(l.iter().map(|c| json!({ "category_id": c["id"].to_string(), "category_name": c["name"], "parent_id": 0 })).collect::<Vec<_>>()))
}
fn art(base: &str, v: &Value, odd: i64) -> Value {
    if text(v, "logo_url").is_empty() { json!("") } else { json!(format!("{base}/api/vod/vodlogos/{}/cache/", v["id"].as_i64().unwrap_or(0) * 2 + odd)) }
}
fn or(v: &Value, d: Value) -> Value {
    if v.is_null() { d } else { v.clone() }
}
async fn vod_list(state: &AppState, h: &HeaderMap, u: &AuthUser, q: &Qs, movie: bool) -> ApiResultV {
    let t = if movie { "vod_movie" } else { "vod_series" };
    let cat = q.int("category_id").map(|c| format!(" AND x.category_id={c}")).unwrap_or_default();
    let ext = if movie { "x.container_extension" } else { "NULL AS container_extension" };
    let l = rows(
        &state.db,
        &format!(
            r#"SELECT x.id, x.name, x.logo_url, x.rating, x.created_at AS c, x.updated_at AS u, x.is_adult, x.tmdb_id, x.imdb_id, x.description, x.genre, x.year, x.category_id, x.custom_properties AS "j:cp", {ext} FROM {t} x WHERE {}{cat} ORDER BY x.name COLLATE NOCASE"#,
            vod_api::scope(state, u, t).await
        ),
        &[],
    )
    .await?;
    let base = base_url(h);
    let e = || json!("");
    Ok(json!(l.iter().enumerate().map(|(i, v)| {
        let cp = &v["cp"];
        let c = v["category_id"].as_i64().unwrap_or(0);
        let mut o = json!({
            "num": i + 1, "name": v["name"], "rating": or(&v["rating"], json!("0")), "rating_5based": five(&v["rating"]), "is_adult": v["is_adult"], "plot": or(&v["description"], e()), "genre": or(&v["genre"], e()),
            "year": or(&v["year"], e()), "director": or(&cp["director"], e()), "cast": or(&cp["actors"], e()), "release_date": or(&cp["release_date"], e()), "category_id": c.to_string(), "category_ids": [c]
        });
        let more = if movie {
            json!({ "stream_type": "movie", "stream_id": v["id"], "stream_icon": art(&base, v, 0), "added": unix(&v["c"]), "tmdb_id": or(&v["tmdb_id"], e()), "imdb_id": or(&v["imdb_id"], e()), "trailer": or(&cp["youtube_trailer"], e()),
                    "container_extension": or(&v["container_extension"], json!("mp4")), "custom_sid": null, "direct_source": "" })
        } else {
            json!({ "series_id": v["id"], "cover": art(&base, v, 1), "releaseDate": or(&cp["release_date"], e()), "last_modified": unix(&v["u"]), "backdrop_path": or(&cp["backdrop_path"], json!([])), "youtube_trailer": or(&cp["youtube_trailer"], e()),
                    "episode_run_time": or(&cp["episode_run_time"], e()), "tmdb": or(&v["tmdb_id"], e()), "imdb": or(&v["imdb_id"], e()) })
        };
        if let (Some(o), Value::Object(m)) = (o.as_object_mut(), more) { o.extend(m); }
        o
    }).collect::<Vec<_>>()))
}

async fn vod_info(state: &AppState, h: &HeaderMap, u: &AuthUser, id: i64) -> ApiResultV {
    let m = vod_api::movie_full(state, u, id).await?;
    let cp = &m["custom_properties"];
    let img = art(&base_url(h), &m, 0);
    let e = || json!("");
    let c = m["category_id"].as_i64().unwrap_or(0);
    let secs = m["duration_secs"].as_i64().unwrap_or(0);
    Ok(json!({
        "info": {
            "name": m["name"], "o_name": or(&cp["o_name"], m["name"].clone()), "cover_big": img, "movie_image": img, "cover": img, "description": or(&m["description"], e()), "plot": or(&m["description"], e()), "year": or(&m["year"], e()),
            "release_date": or(&cp["release_date"], e()), "releasedate": or(&cp["release_date"], e()), "genre": or(&m["genre"], e()), "director": or(&cp["director"], e()), "actors": or(&cp["actors"], e()), "cast": or(&cp["actors"], e()),
            "country": or(&cp["country"], e()), "rating": or(&m["rating"], json!(0)), "imdb_id": or(&m["imdb_id"], e()), "tmdb_id": or(&m["tmdb_id"], e()), "youtube_trailer": or(&cp["youtube_trailer"], e()),
            "backdrop_path": or(&cp["backdrop_path"], json!([])), "duration_secs": secs, "duration": format!("{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60), "bitrate": or(&cp["bitrate"], json!(0)),
            "video": or(&cp["video"], json!({})), "audio": or(&cp["audio"], json!({}))
        },
        "movie_data": { "stream_id": id, "name": m["name"], "added": unix(&m["created_at"]), "category_id": c.to_string(), "category_ids": [c], "container_extension": or(&m["container_extension"], json!("mp4")), "custom_sid": null, "direct_source": "" }
    }))
}

async fn series_info(state: &AppState, h: &HeaderMap, u: &AuthUser, id: i64) -> ApiResultV {
    let mut m = vod_api::raw(state, u, "vod_series", id).await?;
    let _ = vod_sync::series_detail(state, &m, false).await;
    m = vod_api::raw(state, u, "vod_series", id).await?;
    let cp = &m["custom_properties"];
    let cover = art(&base_url(h), &m, 1);
    let e = || json!("");
    let (mut seasons, mut names): (serde_json::Map<String, Value>, Vec<i64>) = Default::default();
    for x in vod_api::episodes_of(state, id).await? {
        let s = x["season_number"].as_i64().unwrap_or(1);
        if !names.contains(&s) { names.push(s); }
        let secs = x["duration_secs"].as_i64().unwrap_or(0);
        let ep = json!({
            "id": x["id"].to_string(), "season": s, "episode_num": x["episode_number"], "title": x["title"], "container_extension": or(&x["container_extension"], json!("mp4")), "added": unix(&m["created_at"]), "custom_sid": null, "direct_source": "",
            "info": { "plot": or(&x["plot"], e()), "releasedate": or(&x["air_date"], e()), "rating": or(&x["rating"], json!("0")), "movie_image": or(&x["movie_image"], cover.clone()), "duration_secs": secs,
                      "duration": format!("{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60) }
        });
        if let Some(l) = seasons.entry(s.to_string()).or_insert(json!([])).as_array_mut() { l.push(ep); }
    }
    let c = m["category_id"].as_i64().unwrap_or(0);
    let rel = or(&cp["release_date"], m["year"].as_i64().map(|y| json!(y.to_string())).unwrap_or(e()));
    Ok(json!({
        "seasons": names.iter().map(|s| json!({ "id": s, "season_number": s, "name": format!("Season {s}"), "episode_count": seasons[&s.to_string()].as_array().map(Vec::len), "cover": cover, "cover_big": cover, "air_date": "", "overview": "" })).collect::<Vec<_>>(),
        "info": {
            "name": m["name"], "cover": cover, "plot": or(&m["description"], e()), "cast": or(&cp["cast"], or(&cp["actors"], e())), "director": or(&cp["director"], e()), "genre": or(&m["genre"], e()), "release_date": rel, "releaseDate": rel,
            "added": unix(&m["created_at"]), "last_modified": unix(&m["updated_at"]), "rating": or(&m["rating"], json!("0")), "rating_5based": five(&m["rating"]).to_string(), "backdrop_path": or(&cp["backdrop_path"], json!([])),
            "youtube_trailer": or(&cp["youtube_trailer"], e()), "imdb": or(&m["imdb_id"], e()), "tmdb": or(&m["tmdb_id"], e()), "episode_run_time": or(&cp["episode_run_time"], e()), "category_id": c.to_string(), "category_ids": [c]
        },
        "episodes": seasons
    }))
}

fn login_info(state: &AppState, h: &HeaderMap, q: &Qs, user: &AuthUser) -> Value {
    let https = scheme_from_headers(h) == "https";
    let host = host_from_headers(h);
    let (name, port) = host.rsplit_once(':').filter(|(_, p)| p.parse::<u16>().is_ok()).unwrap_or((&host, if https { "443" } else { "80" }));
    let limit = user.stream_limit;
    let active = state.active_viewers.iter().filter(|v| limit <= 0 || v.user_id == Some(user.id)).count();
    let now = Utc::now();
    json!({
        "user_info": {
            "username": q.s("username"), "password": q.s("password"), "message": "Dispatcharr XC API", "auth": 1, "status": "Active", "exp_date": (now.timestamp() + 90 * 86400).to_string(), "is_trial": "0",
            "active_cons": active.to_string(), "created_at": "0", "max_connections": if limit > 0 { limit.to_string() } else { "50".into() }, "allowed_output_formats": ["ts", "m3u8"]
        },
        "server_info": {
            "url": name, "server_protocol": if https { "https" } else { "http" }, "port": port, "https_port": if https { port } else { "443" }, "rtmp_port": "8880", "timezone": "UTC", "timestamp_now": now.timestamp(),
            "time_now": now.format("%Y-%m-%d %H:%M:%S").to_string(), "process": true
        }
    })
}

async fn answer(state: &AppState, h: &HeaderMap, q: &Qs, u: &AuthUser, full: bool) -> ApiResultV {
    let need = |k: &str| q.int(k).ok_or_else(|| ApiErr::not_found("Not found"));
    match q.s("action").unwrap_or("") {
        "get_live_categories" => live_categories(state, u).await,
        "get_live_streams" => live_streams(state, h, u, q.int("category_id")).await,
        "get_short_epg" => short_epg(state, q, u, true).await,
        "get_simple_data_table" | "get_simple_date_table" => short_epg(state, q, u, false).await,
        "get_vod_categories" => vod_categories(state, u, "movie").await,
        "get_series_categories" => vod_categories(state, u, "series").await,
        "get_vod_streams" => vod_list(state, h, u, q, true).await,
        "get_series" => vod_list(state, h, u, q, false).await,
        "get_vod_info" => vod_info(state, h, u, need("vod_id")?).await,
        "get_series_info" => series_info(state, h, u, need("series_id")?).await,
        _ => {
            let mut i = login_info(state, h, q, u);
            if full {
                i["categories"] = json!({ "series": vod_categories(state, u, "series").await?, "movie": vod_categories(state, u, "movie").await?, "live": live_categories(state, u).await? });
                let l = live_streams(state, h, u, q.int("category_id")).await?;
                i["available_channels"] = l.as_array().into_iter().flatten().map(|c| (c["stream_id"].to_string(), c.clone())).collect::<serde_json::Map<_, _>>().into();
            }
            Ok(i)
        }
    }
}
pub async fn player_api(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Response {
    let Some(u) = xc_user(&s, &q).await else { return denied() };
    answer(&s, &h, &q, &u, false).await.map(Json).into_response()
}
pub async fn panel_api(State(s): State<AppState>, h: HeaderMap, q: Qs) -> Response {
    let Some(u) = xc_user(&s, &q).await else { return denied() };
    answer(&s, &h, &q, &u, true).await.map(Json).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbering() {
        let l = [json!({"id":1,"number":5.0}), json!({"id":2,"number":5.1}), json!({"id":3,"number":6.0}), json!({"id":4,"number":null})];
        let n = whole_numbers(&l);
        assert_eq!((n[&1], n[&2], n[&3], n[&4]), (5, 7, 6, 1));
        assert_eq!(guide_id(&l[1], "tvg_id"), "5.1");
        assert_eq!(guide_id(&l[3], "channel_number"), "4");
    }
    #[test]
    fn guide_entries() {
        let t = parse_time("2026-12-25T10:00:00Z").unwrap();
        let x = programme("1", t, t + Duration::hours(1), &json!({"title":"A & B\u{1}","cp":{"season":2,"episode":3,"new":true,"credits":{"actor":[{"name":"X","role":"Y\""}]}}}));
        assert!(x.contains("start=\"20261225100000 +0000\"") && x.contains("<title>A &amp; B</title>") && x.contains(">1.2.</episode-num>") && x.contains("S02E03") && x.contains("role=\"Y&quot;\""));
        let mut n = 0;
        crate::xmltv::read(format!("<tv>{x}</tv>").as_bytes(), Some(&|_: &str| true), |_| { n += 1; true }).unwrap();
        assert_eq!(n, 1);
    }
}
