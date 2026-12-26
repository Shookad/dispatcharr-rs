//! Provider and custom streams.

use axum::extract::{Path, State};
use serde_json::{json, Value};

use super::channels_api::js_regex;
use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::core_logic::{generate_hash_key, parse_m3u_hash_keys};
use crate::sqlj::*;
use crate::state::AppState;

const STREAM: &str = r#"SELECT s.id, s.name, s.url, s.m3u_account_id AS m3u_account, s.logo_url, s.tvg_id, NULL AS local_file,
  s.current_viewers, s.updated_at AS "t:updated_at", s.last_seen AS "t:last_seen", s.is_stale AS "b:is_stale", s.is_adult AS "b:is_adult",
  s.stream_profile_id, s.is_custom AS "b:is_custom", s.channel_group_id AS channel_group, s.stream_hash, s.stream_stats AS "j:stream_stats",
  s.stream_stats_updated_at AS "t:stream_stats_updated_at", s.stream_id, s.stream_chno, s.is_catchup AS "b:is_catchup", s.catchup_days,
  s.is_radio AS "b:is_radio" FROM channels_stream s"#;

const FIELDS: &[(&str, &str)] = &[
    ("name", "name"), ("url", "url"), ("logo_url", "logo_url"), ("tvg_id", "tvg_id"),
    ("channel_group", "channel_group_id"), ("stream_profile_id", "stream_profile_id"),
    ("is_adult", "is_adult"), ("is_radio", "is_radio"),
];

/// Streams by condition. Only admins see provider URLs, which hold credentials.
pub async fn fetch(state: &AppState, cond: &str, p: &[Value], tail: &str, user: &AuthUser) -> Result<Vec<Value>, ApiErr> {
    let mut out = rows(&state.db, &format!("{STREAM} WHERE {cond} ORDER BY {tail}"), p).await?;
    if !user.is_admin() {
        for s in &mut out {
            if let Some(o) = s.as_object_mut() {
                o.remove("url");
            }
        }
    }
    Ok(out)
}

fn filters(q: &Qs) -> (String, Vec<Value>) {
    let mut w = vec!["(s.m3u_account_id IS NULL OR s.m3u_account_id IN (SELECT id FROM m3u_m3uaccount WHERE is_active=1))".to_string()];
    let mut p = Vec::new();
    for (k, col) in [("name", "s.name"), ("tvg_id", "s.tvg_id")] {
        if let Some(v) = q.s(k) {
            w.push(format!("{col} LIKE ? ESCAPE '\\'"));
            p.push(like(v));
        }
    }
    for t in q.s("search").unwrap_or("").split_whitespace() {
        w.push("(s.name LIKE ? ESCAPE '\\' OR (SELECT name FROM channels_channelgroup WHERE id=s.channel_group_id) LIKE ? ESCAPE '\\')".into());
        p.extend([like(t), like(t)]);
    }
    let ids = q.ints("ids");
    if q.contains_key("ids") {
        w.push(format!("s.id IN ({})", in_list(&ids)));
    }
    let acc = q.ints("m3u_account");
    if !acc.is_empty() {
        w.push(format!("s.m3u_account_id IN ({})", in_list(&acc)));
    }
    if let Some(v) = q.s("m3u_account_name") {
        w.push("s.m3u_account_id IN (SELECT id FROM m3u_m3uaccount WHERE name LIKE ? ESCAPE '\\')".into());
        p.push(like(v));
    }
    for k in ["channel_group", "channel_group_name"] {
        if let Some(v) = q.s(k) {
            w.push("s.channel_group_id IN (SELECT id FROM channels_channelgroup WHERE name IN (SELECT value FROM json_each(?)))".into());
            p.push(json!(v.split(',').map(str::trim).collect::<Vec<_>>()));
        }
    }
    if let Some(c) = q.int("assigned") {
        w.push(format!("s.id IN (SELECT stream_id FROM channels_channelstream WHERE channel_id={c})"));
    }
    if q.flag("unassigned") {
        w.push("NOT EXISTS (SELECT 1 FROM channels_channelstream WHERE stream_id=s.id)".into());
    }
    for (k, c) in [("hide_stale", "s.is_stale=0"), ("is_catchup", "s.is_catchup=1"), ("is_radio", "s.is_radio=1")] {
        if q.flag(k) {
            w.push(c.into());
        }
    }
    (w.join(" AND "), p)
}

fn order_by(q: &Qs) -> String {
    let o = q.s("ordering").unwrap_or("-name");
    let d = if o.starts_with('-') && q.s("ordering").is_some() { "DESC" } else { "ASC" };
    let col = match o.trim_start_matches('-') {
        "channel_group__name" => "(SELECT name FROM channels_channelgroup WHERE id=s.channel_group_id) COLLATE NOCASE",
        "m3u_account__name" => "(SELECT name FROM m3u_m3uaccount WHERE id=s.m3u_account_id) COLLATE NOCASE",
        "tvg_id" => "s.tvg_id COLLATE NOCASE",
        "updated_at" => "s.updated_at",
        "id" => "s.id",
        _ => "s.name COLLATE NOCASE",
    };
    format!("{col} {d} NULLS LAST, s.id")
}

pub async fn list(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q);
    if q.contains_key("ids") {
        return ok(json!(fetch(&state, &w, &p, "s.id", &user).await?));
    }
    let (page, size) = page_of(&q, 50, 10_000);
    let out = fetch(&state, &w, &p, &format!("{} LIMIT {size} OFFSET {}", order_by(&q), (page - 1) * size), &user).await?;
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM channels_stream s WHERE {w}"), &p).await?;
    ok(paginated(n, page, size, out))
}

pub async fn list_ids(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q);
    ok(json!(ids(&state.db, &format!("SELECT s.id FROM channels_stream s WHERE {w} ORDER BY {}", order_by(&q)), &p).await?))
}

pub async fn by_ids(State(state): State<AppState>, user: AuthUser, body: Input) -> ApiResult {
    if !body.v.get("ids").is_some_and(Value::is_array) {
        return Err(ApiErr::bad("ids must be a list of integers"));
    }
    ok(json!(fetch(&state, &format!("s.id IN ({})", in_list(&int_list(body.v.get("ids")))), &[], "s.id", &user).await?))
}

pub async fn get(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(fetch(&state, "s.id=?", &[json!(id)], "s.id", &user).await?.pop().ok_or_else(|| ApiErr::not_found("Stream not found"))?)
}

async fn names(state: &AppState, sql: &str, p: &[Value]) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(&state.db, sql, p).await?.into_iter().map(|r| r["name"].clone()).collect())
}

pub async fn groups(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(names(&state, "SELECT name FROM channels_channelgroup WHERE id IN (SELECT channel_group_id FROM channels_stream) ORDER BY name", &[]).await?))
}

pub async fn filter_options(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q.without(&["channel_group", "channel_group_name"]));
    let groups = names(&state, &format!("SELECT name FROM channels_channelgroup WHERE id IN (SELECT s.channel_group_id FROM channels_stream s WHERE {w}) ORDER BY name"), &p).await?;
    let (w, p) = filters(&q.without(&["channel_group", "channel_group_name", "m3u_account"]));
    let accounts = rows(&state.db, &format!("SELECT id, name FROM m3u_m3uaccount WHERE id IN (SELECT s.m3u_account_id FROM channels_stream s WHERE {w}) ORDER BY name"), &p).await?;
    ok(json!({ "groups": groups, "m3u_accounts": accounts }))
}

pub async fn regex_preview(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    const SCAN_CAP: usize = 5000;
    let group = q.s("channel_group").ok_or_else(|| ApiErr::bad("channel_group is required"))?;
    let limit = q.int("limit").unwrap_or(10).clamp(1, 50) as usize;
    let mut cond = "channel_group_id=(SELECT id FROM channels_channelgroup WHERE name=?)".to_string();
    if let Some(a) = q.int("m3u_account_id") {
        cond += &format!(" AND m3u_account_id={a}");
    }
    let total = int(&state.db, &format!("SELECT COUNT(*) FROM channels_stream WHERE {cond}"), &[json!(group)]).await?;
    let list = names(&state, &format!("SELECT name FROM channels_stream WHERE {cond} LIMIT {SCAN_CAP}"), &[json!(group)]).await?;
    let mut out = json!({ "total_in_group": total, "total_scanned": list.len(), "scan_limit_hit": total as usize > SCAN_CAP });
    for (param, prefix) in [("find", "find"), ("match", "filter"), ("exclude", "exclude")] {
        // Spaces are significant in patterns, so read the raw value.
        let Some(pat) = q.get(param).filter(|p| !p.is_empty()) else { continue };
        let (mut hits, mut n) = (Vec::new(), 0);
        match js_regex(pat, q.get("replace").map(String::as_str).unwrap_or(""), "") {
            Err(e) => out[format!("{param}_error")] = e.1["error"].clone(),
            Ok((re, rep)) => {
                for name in list.iter().filter_map(Value::as_str) {
                    let hit = if param == "find" {
                        let after = re.replace_all(name, rep.as_str());
                        (after != name).then(|| json!({ "before": name, "after": after }))
                    } else {
                        re.is_match(name).then(|| json!({ "name": name, "matches": true }))
                    };
                    if let Some(h) = hit {
                        n += 1;
                        if hits.len() < limit {
                            hits.push(h);
                        }
                    }
                }
            }
        }
        out[format!("{prefix}_matches")] = json!(hits);
        out[format!("{prefix}_match_count")] = json!(n);
    }
    ok(out)
}

fn check(v: &Value) -> Result<(), ApiErr> {
    match v.get("url").and_then(Value::as_str).map(str::trim) {
        // Other schemes would let a stream read local files through FFmpeg.
        Some(u) if !u.is_empty() && !["http://", "https://", "rtmp://", "rtsp://", "udp://", "rtp://", "srt://"].iter().any(|s| u.to_ascii_lowercase().starts_with(s)) => {
            Err(ApiErr::bad("Unsupported stream URL"))
        }
        _ => Ok(()),
    }
}

pub async fn create(State(state): State<AppState>, user: AuthUser, body: Input) -> ApiResult {
    let mut b = body.v;
    check(&b)?;
    if text(&b, "name").trim().is_empty() {
        return Err(ApiErr::bad("name may not be blank."));
    }
    if text(&b, "url").trim().is_empty() {
        return Err(ApiErr::bad("url may not be blank."));
    }
    b["custom"] = json!(true);
    b["m3u"] = json!(int(&state.db, "SELECT id FROM m3u_m3uaccount WHERE locked=1 ORDER BY id LIMIT 1", &[]).await?);
    b["now"] = json!(now_db());
    b["hash"] = json!(uuid::Uuid::new_v4().simple().to_string());
    let mut f = FIELDS.to_vec();
    f.extend([("custom", "is_custom"), ("m3u", "m3u_account_id"), ("now", "last_seen"), ("hash", "stream_hash")]);
    let id = insert(&state.db, "channels_stream", &b, &f).await?;
    created(fetch(&state, "s.id=?", &[json!(id)], "s.id", &user).await?.pop().unwrap_or(Value::Null))
}

pub async fn edit(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    check(&body.v)?;
    let cur = row(&state.db, "SELECT is_custom AS c FROM channels_stream WHERE id=?", &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Stream not found"))?;
    // Provider streams are rewritten on every refresh; only their profile is the user's.
    let f: Vec<_> = FIELDS.iter().copied().filter(|(_, c)| truthy(&cur["c"]) || *c == "stream_profile_id").collect();
    update(&state.db, "channels_stream", id, &body.v, &f).await?;
    exec(&state.db, "UPDATE channels_stream SET updated_at=? WHERE id=?", &[json!(now_db()), json!(id)]).await?;
    ok(fetch(&state, "s.id=?", &[json!(id)], "s.id", &user).await?.pop().unwrap_or(Value::Null))
}

pub async fn delete(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    if exec(&state.db, "DELETE FROM channels_stream WHERE id=?", &[json!(id)]).await?.0 == 0 {
        return Err(ApiErr::not_found("Stream not found"));
    }
    no_content()
}

pub async fn bulk_delete(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = int_list(body.v.get("stream_ids").or(body.v.get("ids")));
    exec(&state.db, &format!("DELETE FROM channels_stream WHERE id IN ({})", in_list(&list)), &[]).await?;
    no_content()
}

/// Recompute every stream hash with the configured key fields and merge
/// streams that become identical. Channels keep pointing at the survivor.
pub async fn rehash(state: &AppState) -> Result<(usize, usize), ApiErr> {
    let key = crate::settings::group(state, "stream_settings").await["m3u_hash_key"].as_str().unwrap_or("name,url").to_string();
    let keys = parse_m3u_hash_keys(Some(&key), true).map_err(ApiErr::bad)?;
    let all = rows(
        &state.db,
        "SELECT s.id, s.name, s.url, s.tvg_id, s.m3u_account_id AS acc, s.stream_id AS sid, a.account_type AS typ,
         (SELECT name FROM channels_channelgroup WHERE id=s.channel_group_id) AS grp
         FROM channels_stream s LEFT JOIN m3u_m3uaccount a ON a.id=s.m3u_account_id WHERE s.is_custom=0 ORDER BY s.id",
        &[],
    )
    .await?;
    let total = all.len();
    let mut keep: std::collections::HashMap<String, i64> = Default::default();
    let mut dup = Vec::new();
    for s in &all {
        let sid = s["sid"].as_i64().map(|i| i.to_string());
        let h = generate_hash_key(s["name"].as_str(), s["url"].as_str(), s["tvg_id"].as_str(), &keys, s["acc"].as_i64(), s["grp"].as_str(), s["typ"].as_str(), sid.as_deref())
            .map_err(ApiErr::bad)?;
        let id = s["id"].as_i64().unwrap_or(0);
        if let Some(first) = keep.get(&h) {
            dup.push((*first, id));
        } else {
            keep.insert(h, id);
        }
    }
    let mut tx = state.write().await?;
    for (first, id) in &dup {
        exec(&mut *tx, "UPDATE OR IGNORE channels_channelstream SET stream_id=? WHERE stream_id=?", &[json!(first), json!(id)]).await?;
        exec(&mut *tx, "DELETE FROM channels_stream WHERE id=?", &[json!(id)]).await?;
    }
    // Clear first: a new hash may equal another row's old one.
    exec(&mut *tx, "UPDATE channels_stream SET stream_hash=NULL WHERE is_custom=0", &[]).await?;
    for (i, (h, id)) in keep.iter().enumerate() {
        exec(&mut *tx, "UPDATE channels_stream SET stream_hash=? WHERE id=?", &[json!(h), json!(id)]).await?;
        if i % 2000 == 0 {
            state.emit_ws_event("stream_rehash", json!({ "action": "processing", "progress": i * 100 / total.max(1), "total_processed": i, "duplicates_merged": dup.len() }));
        }
    }
    tx.commit().await?;
    Ok((total, dup.len()))
}
