//! Guide sources, programme grid and programme search.

use axum::extract::{Path, State};
use chrono::{DateTime, Duration, Timelike, Utc};
use serde_json::{json, Value};

use super::channels_api::user_scope;
use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::epg_import;
use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;

const SD: &str = "Schedules Direct is not supported by this server. Use an XMLTV source instead.";

const PROGRAM: &str = r#"p.id, p.start_time AS "t:start_time", p.end_time AS "t:end_time", p.title, p.sub_title, p.description, d.tvg_id,
  json_extract(p.custom_properties,'$.season') AS season, json_extract(p.custom_properties,'$.episode') AS episode,
  json_extract(p.custom_properties,'$.new') AS "b:is_new", json_extract(p.custom_properties,'$.live') AS "b:is_live",
  json_extract(p.custom_properties,'$.premiere') AS "b:is_premiere",
  COALESCE(json_extract(p.custom_properties,'$.premiere_text') LIKE '%finale%',0) AS "b:is_finale""#;
const FROM: &str = "FROM epg_programdata p JOIN epg_epgdata d ON d.id=p.epg_id";

// ------------------------------------------------------------------ sources

async fn sources(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(
        &state.db,
        &format!(
            r#"SELECT s.id, s.name, s.source_type, s.url, s.username, s.is_active AS "b:is_active", s.file_path, s.refresh_interval, s.cron_expression, s.priority,
             s.status, s.last_message, s.created_at AS "t:created_at", s.updated_at AS "t:updated_at", s.custom_properties AS "j:custom_properties",
             (SELECT COUNT(*) FROM epg_epgdata WHERE epg_source_id=s.id) AS epg_data_count,
             EXISTS (SELECT 1 FROM epg_epgdata d JOIN v_channel v ON v.e_epg_id=d.id WHERE d.epg_source_id=s.id) AS "b:has_channels"
             FROM epg_epgsource s WHERE {cond} ORDER BY s.id"#
        ),
        &[],
    )
    .await?)
}
async fn source(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    sources(state, &format!("s.id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("EPG source not found"))
}
pub async fn list_sources(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(sources(&state, "1").await?))
}
pub async fn get_source(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(source(&state, id).await?)
}

const FIELDS: &[(&str, &str)] = &[
    ("name", "name"), ("source_type", "source_type"), ("url", "url"), ("username", "username"), ("password", "password"), ("is_active", "is_active"),
    ("refresh_interval", "refresh_interval"), ("cron_expression", "cron_expression"), ("priority", "priority"), ("custom_properties", "custom_properties"),
    ("status", "status"), ("file_path", "file_path"), ("created", "created_at"),
];

fn clean(v: &Value) -> Result<Value, ApiErr> {
    let mut b = v.as_object().cloned().ok_or_else(|| ApiErr::bad("Expected an object"))?;
    for k in ["status", "file_path", "created"] {
        b.remove(k);
    }
    match b.get("source_type").and_then(Value::as_str) {
        None | Some("xmltv" | "dummy") => {}
        Some("schedules_direct") => return Err(ApiErr::unsupported(SD)),
        Some(_) => return Err(ApiErr::bad("Unknown source type")),
    }
    if b.get("name").is_some_and(|n| n.as_str().is_none_or(|s| s.trim().is_empty())) {
        return Err(ApiErr::bad("name may not be blank."));
    }
    if let Some(u) = b.get("url").and_then(Value::as_str).filter(|u| !u.is_empty()) {
        if !(u.starts_with("http://") || u.starts_with("https://")) {
            return Err(ApiErr::bad("The guide URL must start with http:// or https://"));
        }
    }
    for k in ["refresh_interval", "priority"] {
        if let Some(x) = b.get_mut(k) {
            *x = json!(as_int(x).unwrap_or(0));
        }
    }
    if let Some(c) = b.get_mut("cron_expression") {
        let t = c.as_str().unwrap_or("").trim().to_string();
        if !t.is_empty() && !crate::schedule::valid_cron(&t) {
            return Err(ApiErr::bad("Invalid cron expression"));
        }
        *c = json!(t);
    }
    if b.get("password").is_some_and(|p| p.as_str().is_none_or(str::is_empty)) {
        b.remove("password");
    }
    if let Some(a) = b.get_mut("is_active") {
        *a = json!(truthy(a));
        let s = if *a == json!(true) { "idle" } else { "disabled" };
        b.insert("status".into(), json!(s));
    }
    if b.get("custom_properties").is_some_and(|c| !c.is_object()) {
        b.insert("custom_properties".into(), json!({}));
    }
    Ok(Value::Object(b))
}

fn import_later(state: &AppState, id: i64) {
    let s = state.clone();
    tokio::spawn(async move {
        let _ = epg_import::import(&s, id).await;
    });
}

async fn add(state: &AppState, mut b: Value) -> ApiResult {
    b["created"] = json!(now_db());
    let id = insert(&state.db, "epg_epgsource", &b, FIELDS).await?;
    let s = source(state, id).await?;
    if s["source_type"] == "dummy" {
        exec(&state.db, "INSERT INTO epg_epgdata (epg_source_id, tvg_id, name) VALUES (?,?,?)", &[json!(id), json!(format!("dummy-{id}")), s["name"].clone()]).await?;
    } else if truthy(&s["is_active"]) {
        import_later(state, id);
    }
    created(source(state, id).await?)
}

pub async fn create_source(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let b = clean(&body.v)?;
    if text(&b, "name").is_empty() {
        return Err(ApiErr::bad("name is required."));
    }
    if text(&b, "source_type") != "dummy" && text(&b, "url").is_empty() {
        return Err(ApiErr::bad("url is required."));
    }
    add(&state, b).await
}

pub async fn upload_source(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let (name, data) = body.file.ok_or_else(|| ApiErr::bad("No file uploaded"))?;
    let dir = state.data_dir.join("uploads/epgs");
    let path = dir.join(format!("{}.xmltv", uuid::Uuid::new_v4().simple()));
    let e = |e: std::io::Error| ApiErr::bad(format!("Could not save the file: {e}"));
    tokio::fs::create_dir_all(&dir).await.map_err(e)?;
    tokio::fs::write(&path, &data).await.map_err(e)?;
    let mut b = clean(&body.v)?;
    if text(&b, "name").is_empty() {
        b["name"] = json!(name);
    }
    b["file_path"] = json!(path.to_string_lossy());
    add(&state, b).await
}

pub async fn edit_source(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    let old = source(&state, id).await?;
    let b = clean(&body.v)?;
    update(&state.db, "epg_epgsource", id, &b, FIELDS).await?;
    let new = source(&state, id).await?;
    if new["source_type"] == "dummy" {
        exec(&state.db, "UPDATE epg_epgdata SET name=? WHERE epg_source_id=?", &[new["name"].clone(), json!(id)]).await?;
    } else if truthy(&new["is_active"]) && (old["url"] != new["url"] || !truthy(&old["is_active"])) {
        import_later(&state, id);
    }
    ok(new)
}

pub async fn delete_source(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let s = source(&state, id).await?;
    exec(&state.db, "DELETE FROM epg_epgsource WHERE id=?", &[json!(id)]).await?;
    epg_import::forget(&state, id).await;
    let f = std::path::PathBuf::from(text(&s, "file_path"));
    if f.starts_with(state.data_dir.join("uploads")) {
        let _ = tokio::fs::remove_file(f).await;
    }
    no_content()
}

pub async fn sd_unsupported(_u: AuthUser) -> ApiResult {
    Err(ApiErr::unsupported(SD))
}

pub async fn import(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let id = body.v.get("id").and_then(as_int).ok_or_else(|| ApiErr::bad("id is required"))?;
    let s = source(&state, id).await?;
    if s["source_type"] == "dummy" {
        return Err(ApiErr::bad("Dummy EPG sources do not require refreshing."));
    }
    if !truthy(&s["is_active"]) {
        return Err(ApiErr::bad("This source is disabled"));
    }
    import_later(&state, id);
    accepted(json!({ "success": true, "message": "EPG data import initiated." }))
}

pub async fn list_data(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(rows(&state.db, "SELECT id, tvg_id, name, icon_url, epg_source_id AS epg_source FROM epg_epgdata ORDER BY id", &[]).await?))
}
pub async fn get_data(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(row(&state.db, "SELECT id, tvg_id, name, icon_url, epg_source_id AS epg_source FROM epg_epgdata WHERE id=?", &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("EPG data not found"))?)
}

// ------------------------------------------------------- made-up programmes

pub struct Filler {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub title: String,
    pub description: String,
}

/// `{name}` placeholders from the named groups of the title pattern.
fn fill(t: &str, vars: &[(String, String)]) -> String {
    let mut out = t.to_string();
    for (k, v) in vars {
        out = out.replace(&format!("{{{k}}}"), v);
    }
    out
}

/// Placeholder programmes for a channel without a guide. `props` are the
/// options of a "dummy" source: title pattern, templates and duration.
pub fn filler(name: &str, props: Option<&Value>, from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<Filler> {
    let empty = json!({});
    let p = props.unwrap_or(&empty);
    let mut vars = vec![("channel".to_string(), name.to_string())];
    let mut matched = false;
    if let Some(re) = p["title_pattern"].as_str().filter(|s| !s.is_empty()).and_then(|s| regex::Regex::new(s).ok()) {
        if let Some(c) = re.captures(name) {
            matched = true;
            for k in re.capture_names().flatten() {
                vars.push((k.to_string(), c.name(k).map(|m| m.as_str().trim().to_string()).unwrap_or_default()));
            }
        }
    }
    let pick = |a: &str, b: &str| p[if matched { a } else { b }].as_str().filter(|s| !s.trim().is_empty()).map(|t| fill(t, &vars));
    let title = pick("title_template", "fallback_title_template").unwrap_or_else(|| name.to_string());
    let description = pick("description_template", "fallback_description_template").unwrap_or_else(|| format!("No guide information is available for {name}"));
    let minutes = if props.is_some() && matched { as_int(&p["program_duration"]).unwrap_or(180).clamp(15, 1440) } else { 240 };
    // Blocks start at fixed points of the day, so separately loaded parts line up.
    let len = minutes * 60;
    let mut t = from.timestamp().div_euclid(len) * len;
    let mut out = Vec::new();
    while t < to.timestamp() {
        if let (Some(start), Some(end)) = (DateTime::from_timestamp(t, 0), DateTime::from_timestamp(t + len, 0)) {
            out.push(Filler { start, end, title: title.clone(), description: description.clone() });
        }
        t += len;
    }
    out
}

// --------------------------------------------------------------------- grid

pub async fn grid(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let now = Utc::now();
    let back = settings::group(&state, "epg_settings").await["epg_history_max_days"].as_i64().unwrap_or(7).clamp(0, 60);
    let t = |k: &str| q.s(k).map(|s| parse_time(s).ok_or_else(|| ApiErr::bad(format!("Invalid datetime for {k}: {s}. Use ISO 8601 (e.g. 2026-02-14T18:00:00Z).")))).transpose();
    let (from, to) = if q.s("start").is_some() || q.s("end").is_some() {
        let a = t("start")?.unwrap_or(now - Duration::hours(1));
        (a, t("end")?.unwrap_or(a + Duration::hours(24)))
    } else {
        let a = q.int("prev_days").map(|d| now - Duration::days(d.clamp(0, back))).unwrap_or(now - Duration::hours(1));
        (a, q.int("days").map(|d| now + Duration::days(d.clamp(1, 30))).unwrap_or(now + Duration::hours(24)))
    };
    if to <= from {
        return Err(ApiErr::bad("end must be after start."));
    }
    if to - from > Duration::days(30 + back) {
        return Err(ApiErr::bad(format!("Window is too large. Maximum span is {} days.", 30 + back)));
    }
    let mut w = format!("v.hidden_from_output=0 AND {}", user_scope(&user));
    if let Some(p) = q.int("channel_profile_id") {
        w += &format!(" AND EXISTS (SELECT 1 FROM channels_channelprofile_membership m WHERE m.channel_id=v.id AND m.channel_profile_id={p} AND m.enabled=1)");
    }
    let mut out = rows(
        &state.db,
        &format!("SELECT {PROGRAM} {FROM} WHERE p.epg_id IN (SELECT v.e_epg_id FROM v_channel v WHERE {w} AND v.e_epg_id IS NOT NULL) AND p.end_time>? AND p.start_time<? ORDER BY p.start_time"),
        &[json!(db_time(from)), json!(db_time(to))],
    )
    .await?;
    let bare = rows(
        &state.db,
        &format!(
            r#"SELECT v.id, v.uuid, v.e_name AS name, s.custom_properties AS "j:props" FROM v_channel v LEFT JOIN epg_epgdata d ON d.id=v.e_epg_id LEFT JOIN epg_epgsource s ON s.id=d.epg_source_id
             WHERE {w} AND (v.e_epg_id IS NULL OR s.source_type='dummy')"#
        ),
        &[],
    )
    .await?;
    for c in &bare {
        let kind = if c["props"].is_null() { "standard" } else { "custom" };
        for f in filler(text(c, "name"), c["props"].as_object().map(|_| &c["props"]), from, to) {
            out.push(json!({
                "id": format!("dummy-{kind}-{}-{}", c["id"], f.start.format("%Y%m%dT%H%M%S")), "start_time": iso(f.start), "end_time": iso(f.end), "title": f.title, "sub_title": null,
                "description": f.description, "tvg_id": c["uuid"], "season": null, "episode": null, "is_new": false, "is_live": false, "is_premiere": false, "is_finale": false, "custom_properties": null
            }));
        }
    }
    ok(json!({ "data": out }))
}

pub async fn current(State(state): State<AppState>, user: AuthUser, body: Input) -> ApiResult {
    let now = json!(db_time(Utc::now().with_nanosecond(0).unwrap_or_else(Utc::now)));
    if let Some(l) = body.v.get("epg_data_ids").filter(|l| l.is_array()) {
        let list = int_list(Some(l));
        if list.len() > 50 {
            return Err(ApiErr::bad("At most 50 epg_data_ids are allowed"));
        }
        let sql = format!("SELECT {PROGRAM}, d.id AS epg_data_id {FROM} WHERE p.epg_id IN ({}) AND p.start_time<=? AND p.end_time>?", in_list(&list));
        return ok(json!(rows(&state.db, &sql, &[now.clone(), now]).await?));
    }
    let uuids = body.v.get("channel_uuids").filter(|l| l.is_array()).cloned();
    let (w, mut p) = match uuids {
        Some(u) => ("v.uuid IN (SELECT value FROM json_each(?))", vec![u]),
        None => ("1", vec![]),
    };
    p.extend([now.clone(), now]);
    let sql = format!("SELECT {PROGRAM}, v.uuid AS channel_uuid {FROM} JOIN v_channel v ON v.e_epg_id=d.id WHERE {w} AND {} AND p.start_time<=? AND p.end_time>?", user_scope(&user));
    ok(json!(rows(&state.db, &sql, &p).await?))
}

pub async fn program(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let mut v = row(&state.db, &format!(r#"SELECT {PROGRAM}, p.custom_properties AS "j:cp" {FROM} WHERE p.id=?"#), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Program not found"))?;
    let cp = v["cp"].take();
    let list = |x: &Value| if x.is_array() { x.clone() } else { json!([]) };
    let c = &cp["credits"];
    let more = json!({
        "categories": list(&cp["categories"]), "rating": cp["rating"], "rating_system": cp["rating_system"], "star_ratings": list(&cp["star_ratings"]),
        "credits": { "actors": list(&c["actor"]), "directors": list(&c["director"]), "writers": list(&c["writer"]), "producers": list(&c["producer"]), "presenters": list(&c["presenter"]) },
        "video_quality": cp["video"]["quality"], "aspect_ratio": cp["video"]["aspect"], "stereo": cp["audio"]["stereo"], "is_previously_shown": truthy(&cp["previously_shown"]),
        "country": cp["country"], "language": cp["language"], "production_date": cp["date"], "original_air_date": cp["previously_shown_details"]["start"],
        "content_advisory": [], "content_ratings": [], "event_details": null, "runtime": cp["length"]["value"], "runtime_units": cp["length"]["units"],
        "imdb_id": cp["imdb.com_id"], "tmdb_id": cp["themoviedb.org_id"], "tvdb_id": cp["thetvdb.com_id"], "icon": cp["icon"], "images": list(&cp["images"]), "poster_url": null
    });
    if let (Some(o), Some(m)) = (v.as_object_mut(), more.as_object()) {
        o.remove("cp");
        o.extend(m.clone());
    }
    ok(v)
}

// ------------------------------------------------------------------- search

/// Turn a text query into SQL. Supports AND, OR, quotes and parentheses;
/// neighbouring words form one phrase.
pub fn text_query(col: &str, q: &str, regex: bool, words: bool) -> Result<(String, Vec<Value>), String> {
    if q.len() > 1000 {
        return Err("the query is too long".into());
    }
    let term = |t: &str| -> (String, Value) {
        if words {
            (format!("{col} REGEXP ?"), json!(format!(r"(?i)\b{}\b", regex::escape(t))))
        } else {
            (format!("{col} LIKE ? ESCAPE '\\'"), like(t))
        }
    };
    if regex {
        regex::RegexBuilder::new(q).size_limit(1 << 20).build().map_err(|e| e.to_string())?;
        return Ok((format!("{col} REGEXP ?"), vec![json!(format!("(?i){q}"))]));
    }
    #[derive(PartialEq, Clone, Debug)]
    enum T { Open, Close, And, Or, Word(String) }
    let mut toks: Vec<T> = Vec::new();
    let mut it = q.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            c if c.is_whitespace() => {}
            '(' => toks.push(T::Open),
            ')' => toks.push(T::Close),
            '"' => toks.push(T::Word(it.by_ref().take_while(|c| *c != '"').collect())),
            _ => {
                let mut w = c.to_string();
                while let Some(c) = it.next_if(|c| !c.is_whitespace() && !matches!(c, '(' | ')' | '"')) {
                    w.push(c);
                }
                match w.as_str() {
                    "AND" => toks.push(T::And),
                    "OR" => toks.push(T::Or),
                    _ => match toks.last_mut() {
                        Some(T::Word(p)) => { p.push(' '); p.push_str(&w); }
                        _ => toks.push(T::Word(w)),
                    },
                }
            }
        }
    }
    let (mut sql, mut params, mut depth, mut want) = (String::new(), Vec::new(), 0, true);
    for t in toks {
        match t {
            T::Open if want => { depth += 1; sql += "("; }
            T::Word(w) if want => { let (s, v) = term(&w); sql += &s; params.push(v); want = false; }
            T::Close if !want && depth > 0 => { depth -= 1; sql += ")"; }
            T::And if !want => { sql += " AND "; want = true; }
            T::Or if !want => { sql += " OR "; want = true; }
            _ => return Err("the query has misplaced operators or parentheses".into()),
        }
    }
    if want || depth != 0 {
        return Err("the query is incomplete".into());
    }
    Ok((format!("({sql})"), params))
}

pub async fn search(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let (mut w, mut p): (Vec<String>, Vec<Value>) = (vec!["1".into()], vec![]);
    for (k, col) in [("title", "p.title"), ("description", "p.description")] {
        if let Some(v) = q.s(k) {
            let (s, x) = text_query(col, v, q.flag(&format!("{k}_regex")), q.flag(&format!("{k}_whole_words"))).map_err(|e| ApiErr::bad(format!("Invalid {k} query: {e}")))?;
            w.push(s);
            p.extend(x);
        }
    }
    for (k, c) in [("start_after", "p.start_time>=?"), ("start_before", "p.start_time<=?"), ("end_after", "p.end_time>=?"), ("end_before", "p.end_time<=?"), ("airing_at", "p.start_time<=? AND p.end_time>?")] {
        let Some(v) = q.s(k) else { continue };
        let t = json!(db_time(parse_time(v).ok_or_else(|| ApiErr::bad(format!("Invalid datetime for {k}")))?));
        w.push(c.into());
        if k == "airing_at" {
            p.push(t.clone());
        }
        p.push(t);
    }
    let scope = user_scope(&user);
    let chan = |c: &str| format!("EXISTS (SELECT 1 FROM v_channel v WHERE v.e_epg_id=d.id AND {scope} AND {c})");
    if let Some(v) = q.s("channel") {
        w.push(chan("v.e_name LIKE ? ESCAPE '\\'"));
        p.push(like(v));
    }
    if let Some(v) = q.int("channel_id") {
        w.push(chan(&format!("v.id={v}")));
    }
    if let Some(v) = q.s("group") {
        w.push(chan("v.e_group_id IN (SELECT id FROM channels_channelgroup WHERE name LIKE ? ESCAPE '\\')"));
        p.push(like(v));
    }
    if let Some(v) = q.s("stream") {
        w.push(chan("EXISTS (SELECT 1 FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id=v.id AND s.name LIKE ? ESCAPE '\\')"));
        p.push(like(v));
    }
    if let Some(v) = q.s("tvg_id") {
        w.push("d.tvg_id=?".into());
        p.push(json!(v));
    }
    if let Some(v) = q.int("epg_source") {
        w.push(format!("d.epg_source_id={v}"));
    }
    let w = w.join(" AND ");
    let (page, size) = page_of(&q, 50, 500);
    let n = int(&state.db, &format!("SELECT COUNT(*) {FROM} WHERE {w}"), &p).await?;
    let mut out = rows(
        &state.db,
        &format!(
            r#"SELECT {PROGRAM}, p.custom_properties AS "j:custom_properties", (SELECT name FROM epg_epgsource WHERE id=d.epg_source_id) AS epg_source, d.name AS epg_name, d.icon_url AS epg_icon_url, d.id AS eid
             {FROM} WHERE {w} ORDER BY p.start_time, p.id LIMIT {size} OFFSET {}"#,
            (page - 1) * size
        ),
        &p,
    )
    .await?;
    let eids: Vec<i64> = out.iter().filter_map(|r| r["eid"].as_i64()).collect();
    let chans = rows(
        &state.db,
        &format!(
            "SELECT v.e_epg_id AS eid, v.id, v.e_name AS name, v.e_number AS channel_number, (SELECT name FROM channels_channelgroup WHERE id=v.e_group_id) AS channel_group, v.e_tvg_id AS tvg_id
             FROM v_channel v WHERE v.e_epg_id IN ({}) AND {scope}",
            in_list(&eids)
        ),
        &[],
    )
    .await?;
    let cids: Vec<i64> = chans.iter().filter_map(|c| c["id"].as_i64()).collect();
    let streams = rows(
        &state.db,
        &format!(
            "SELECT cs.channel_id AS cid, s.id, s.name, (SELECT name FROM channels_channelgroup WHERE id=s.channel_group_id) AS channel_group, s.tvg_id, (SELECT name FROM m3u_m3uaccount WHERE id=s.m3u_account_id) AS m3u_account
             FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id IN ({})",
            in_list(&cids)
        ),
        &[],
    )
    .await?;
    let strip = |v: &Value, k: &str| { let mut v = v.clone(); if let Some(o) = v.as_object_mut() { o.remove(k); } v };
    let fields: Vec<String> = q.s("fields").map(|f| f.split(',').map(|x| x.trim().to_string()).collect()).unwrap_or_default();
    for r in &mut out {
        let mine: Vec<&Value> = chans.iter().filter(|c| c["eid"] == r["eid"]).collect();
        r["streams"] = json!(streams.iter().filter(|s| mine.iter().any(|c| c["id"] == s["cid"])).map(|s| strip(s, "cid")).collect::<Vec<_>>());
        r["channels"] = json!(mine.iter().map(|c| strip(c, "eid")).collect::<Vec<_>>());
        if let Some(o) = r.as_object_mut() {
            o.remove("eid");
            if !fields.is_empty() {
                o.retain(|k, _| fields.contains(k));
            }
        }
    }
    ok(paginated(n, page, size, out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries() {
        let (s, p) = text_query("t", r#"(big news OR "late show") AND live"#, false, false).unwrap();
        assert_eq!(s, r"((t LIKE ? ESCAPE '\' OR t LIKE ? ESCAPE '\') AND t LIKE ? ESCAPE '\')");
        assert_eq!(p, [json!("%big news%"), json!("%late show%"), json!("%live%")]);
        for bad in ["AND x", "x OR", "(x", "x)", "", "()"] {
            assert!(text_query("t", bad, false, false).is_err(), "{bad}");
        }
        assert!(text_query("t", "(", true, false).is_err());
    }

    #[test]
    fn placeholder_programmes() {
        let a = parse_time("2026-12-25T01:30:00Z").unwrap();
        let v = filler("News", None, a, a + Duration::hours(8));
        assert_eq!(v.len(), 3);
        assert_eq!(iso(v[0].start), "2026-12-25T00:00:00Z");
        let p = json!({ "title_pattern": r"(?<home>\w+) vs (?<away>\w+)", "title_template": "{home} - {away}", "program_duration": 60 });
        assert_eq!(filler("A vs B", Some(&p), a, a + Duration::hours(1))[0].title, "A - B");
        assert_eq!(filler("Other", Some(&p), a, a + Duration::hours(1))[0].title, "Other");
    }
}
