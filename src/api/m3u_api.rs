//! M3U and Xtream Codes accounts: settings, profiles, filters, groups.

use axum::{
    extract::{Path, State},
    http::StatusCode,
};
use serde_json::{json, Value};

use super::groups_api::RELATION;
use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::m3u_refresh;
use crate::sqlj::*;
use crate::state::AppState;

const PROFILE: &str = r#"SELECT p.id, p.m3u_account_id, p.name, p.is_active AS "b:is_active", p.is_default AS "b:is_default",
  CASE WHEN p.is_default THEN a.max_streams ELSE p.max_streams END AS max_streams, p.search_pattern, p.replace_pattern,
  p.custom_properties AS "j:custom_properties", p.exp_date AS "t:exp_date", 0 AS current_viewers,
  json_object('id',a.id,'name',a.name,'account_type',a.account_type,'is_xtream_codes',json(iif(a.account_type='XC','true','false'))) AS "j:account"
  FROM m3u_m3uaccountprofile p JOIN m3u_m3uaccount a ON a.id=p.m3u_account_id"#;
const FILTER: &str = r#"SELECT f.id, f.m3u_account_id, f.filter_type, f.regex_pattern, f.exclude AS "b:exclude", f.order_index AS "order",
  f.custom_properties AS "j:custom_properties" FROM m3u_m3ufilter f"#;
/// Account options the UI treats as fields but which live in custom_properties.
const FLAGS: &[(&str, bool)] = &[("enable_vod", false), ("auto_enable_new_groups_live", true), ("auto_enable_new_groups_vod", true), ("auto_enable_new_groups_series", true)];
const FIELDS: &[(&str, &str)] = &[
    ("name", "name"), ("server_url", "server_url"), ("server_group", "server_group_id"), ("max_streams", "max_streams"),
    ("is_active", "is_active"), ("user_agent", "user_agent_id"), ("stream_profile", "stream_profile_id"), ("refresh_interval", "refresh_interval"),
    ("cron_expression", "cron_expression"), ("account_type", "account_type"), ("username", "username"), ("password", "password"),
    ("stale_stream_days", "stale_stream_days"), ("priority", "priority"), ("custom_properties", "custom_properties"), ("file_path", "file_path"),
];

pub async fn fetch(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    let mut out = rows(
        &state.db,
        &format!(
            r#"SELECT a.id, a.name, a.server_url, a.file_path, a.server_group_id AS server_group, a.max_streams, a.is_active AS "b:is_active",
             a.created_at AS "t:created_at", a.updated_at AS "t:updated_at", a.user_agent_id AS user_agent, a.stream_profile_id AS stream_profile,
             a.locked AS "b:locked", a.refresh_interval, a.cron_expression, a.custom_properties AS "j:custom_properties", a.account_type, a.username,
             a.stale_stream_days, a.priority, a.status, a.last_message,
             (SELECT json_group_array({RELATION}) FROM channels_channelgroupm3uaccount r WHERE r.m3u_account_id=a.id) AS "j:channel_groups"
             FROM m3u_m3uaccount a WHERE {cond} ORDER BY a.id"#
        ),
        &[],
    )
    .await?;
    let profiles = profile_rows(state, "1").await?;
    let filters = rows(&state.db, &format!("{FILTER} ORDER BY f.order_index, f.id"), &[]).await?;
    for a in &mut out {
        let id = a["id"].clone();
        let mine = |l: &[Value]| l.iter().filter(|x| x["m3u_account_id"] == id).cloned().collect::<Vec<_>>();
        let p = mine(&profiles);
        let mut exp: Vec<Value> = p.iter().filter(|x| truthy(&x["is_active"]) && x["exp_date"].is_string())
            .map(|x| json!({ "profile_id": x["id"], "profile_name": x["name"], "exp_date": x["exp_date"], "is_active": true, "is_default": x["is_default"] })).collect();
        exp.sort_by(|x, y| text(x, "exp_date").cmp(text(y, "exp_date")));
        a["earliest_expiration"] = exp.first().map(|e| e["exp_date"].clone()).unwrap_or(Value::Null);
        a["exp_date"] = p.iter().find(|x| truthy(&x["is_default"])).map(|x| x["exp_date"].clone()).unwrap_or(Value::Null);
        a["all_expirations"] = json!(exp);
        a["filters"] = json!(mine(&filters));
        a["profiles"] = json!(p);
        a["hash_key"] = a["custom_properties"]["hash_key"].clone();
        for (f, d) in FLAGS {
            a[*f] = a["custom_properties"].get(*f).map(|v| json!(truthy(v))).unwrap_or(json!(d));
        }
    }
    Ok(out)
}

async fn account(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch(state, &format!("a.id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Account not found"))
}
async fn unlocked(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    let a = account(state, id).await?;
    if truthy(&a["locked"]) {
        return Err(ApiErr::bad("Cannot modify or delete a locked M3U account"));
    }
    Ok(a)
}

async fn profile_rows(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    let mut out = rows(&state.db, &format!("{PROFILE} WHERE {cond} ORDER BY p.is_default DESC, p.id"), &[]).await?;
    for p in &mut out {
        let used = state.profile_slots.get(&p["id"].as_i64().unwrap_or(0)).map(|n| *n).unwrap_or(0);
        p["current_viewers"] = json!(used);
    }
    Ok(out)
}

pub async fn list(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(fetch(&state, "1").await?))
}
pub async fn get(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(account(&state, id).await?)
}

fn clean(v: &Value, old: &Value) -> Result<Value, ApiErr> {
    let mut b = v.as_object().cloned().ok_or_else(|| ApiErr::bad("Expected an object"))?;
    // The file location is only ever set by an upload.
    b.remove("file_path");
    for k in ["server_group", "user_agent", "stream_profile"] {
        if let Some(x) = b.get_mut(k) {
            *x = as_int(x).filter(|i| *i > 0).map(|i| json!(i)).unwrap_or(Value::Null);
        }
    }
    for (k, d) in [("max_streams", 0), ("refresh_interval", 0), ("stale_stream_days", 7), ("priority", 0)] {
        if let Some(x) = b.get_mut(k) {
            *x = json!(as_int(x).unwrap_or(d).max(0));
        }
    }
    if let Some(x) = b.get_mut("is_active") {
        *x = json!(truthy(x));
    }
    if let Some(u) = b.get("server_url").and_then(Value::as_str).map(str::trim).filter(|u| !u.is_empty()) {
        if !(u.starts_with("http://") || u.starts_with("https://")) {
            return Err(ApiErr::bad("The server URL must start with http:// or https://"));
        }
    }
    if let Some(c) = b.get("cron_expression").and_then(Value::as_str) {
        if !c.trim().is_empty() && !crate::schedule::valid_cron(c) {
            return Err(ApiErr::bad("Invalid cron expression"));
        }
    }
    if b.get("cron_expression").is_some_and(Value::is_null) {
        b.insert("cron_expression".into(), json!(""));
    }
    // A blank password means "keep the current one".
    if b.get("password").is_some_and(|p| p.as_str().is_none_or(str::is_empty)) {
        b.remove("password");
    }
    if b.get("name").is_some_and(|n| n.as_str().is_none_or(|s| s.trim().is_empty())) {
        return Err(ApiErr::bad("name may not be blank."));
    }
    let given = match b.get("custom_properties") {
        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(json!({})),
        Some(v) => v.clone(),
        None => json!({}),
    };
    let mut cp = old["custom_properties"].as_object().cloned().unwrap_or_default();
    cp.extend(given.as_object().cloned().unwrap_or_default());
    for (f, _) in FLAGS {
        if let Some(x) = b.get(*f) {
            cp.insert(f.to_string(), json!(truthy(x)));
        }
    }
    b.insert("custom_properties".into(), Value::Object(cp));
    Ok(Value::Object(b))
}

async fn store_file(state: &AppState, file: Option<(String, bytes::Bytes)>, b: &mut Value) -> Result<(), ApiErr> {
    let Some((_, data)) = file else { return Ok(()) };
    let dir = state.data_dir.join("uploads/m3us");
    let path = dir.join(format!("{}.m3u", uuid::Uuid::new_v4().simple()));
    let fail = |e: std::io::Error| ApiErr(StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": format!("Could not save the file: {e}") }));
    tokio::fs::create_dir_all(&dir).await.map_err(fail)?;
    tokio::fs::write(&path, &data).await.map_err(fail)?;
    b["file_path"] = json!(path.to_string_lossy());
    Ok(())
}

fn refresh_later(state: &AppState, id: i64) {
    let st = state.clone();
    tokio::spawn(async move {
        let _ = m3u_refresh::refresh(&st, id).await;
    });
}

pub async fn create(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let mut b = clean(&body.v, &json!({}))?;
    if text(&b, "name").trim().is_empty() {
        return Err(ApiErr::bad("name is required."));
    }
    if text(&b, "account_type") == "XC" && (text(&b, "server_url").is_empty() || text(&b, "username").is_empty() || text(&b, "password").is_empty()) {
        return Err(ApiErr::bad("Xtream Codes accounts need a server URL, a username and a password"));
    }
    store_file(&state, body.file, &mut b).await?;
    if text(&b, "server_url").is_empty() && text(&b, "file_path").is_empty() {
        return Err(ApiErr::bad("Give a playlist URL or upload a file"));
    }
    if !b["account_type"].is_string() {
        b["account_type"] = json!("STD");
    }
    let mut tx = state.write().await?;
    let id = insert(&mut *tx, "m3u_m3uaccount", &b, FIELDS).await?;
    exec(&mut *tx, "INSERT INTO m3u_m3uaccountprofile (m3u_account_id, name, is_default, exp_date) VALUES (?,?,1,?)",
        &[json!(id), json!(format!("{} Default", text(&b, "name"))), exp(&b)]).await?;
    tx.commit().await?;
    refresh_later(&state, id);
    state.emit_ws_event("playlist_created", json!({ "playlist_id": id }));
    created(account(&state, id).await?)
}

fn exp(b: &Value) -> Value {
    b.get("exp_date").and_then(Value::as_str).and_then(parse_time).map(|t| json!(db_time(t))).unwrap_or(Value::Null)
}

pub async fn edit(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    let old = unlocked(&state, id).await?;
    let mut b = clean(&body.v, &old)?;
    store_file(&state, body.file, &mut b).await?;
    update(&state.db, "m3u_m3uaccount", id, &b, FIELDS).await?;
    if b.get("exp_date").is_some() && old["account_type"] != "XC" {
        exec(&state.db, "UPDATE m3u_m3uaccountprofile SET exp_date=? WHERE m3u_account_id=? AND is_default=1", &[exp(&b), json!(id)]).await?;
    }
    if b.get("file_path").is_some() {
        refresh_later(&state, id);
    }
    ok(account(&state, id).await?)
}

pub async fn auto_channel_count(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let n = int(&state.db, "SELECT COUNT(*) FROM channels_channel WHERE auto_created=1 AND auto_created_by_id=?", &[json!(id)]).await?;
    let names = rows(&state.db, "SELECT e_name AS name FROM v_channel WHERE auto_created=1 AND auto_created_by_id=? ORDER BY e_number LIMIT 5", &[json!(id)]).await?;
    ok(json!({ "count": n, "sample_names": names.iter().map(|r| r["name"].clone()).collect::<Vec<_>>() }))
}

pub async fn delete(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let a = unlocked(&state, id).await?;
    let mut tx = state.write().await?;
    let n = exec(&mut *tx, "DELETE FROM channels_channel WHERE auto_created=1 AND auto_created_by_id=?", &[json!(id)]).await?.0;
    exec(&mut *tx, "DELETE FROM m3u_m3uaccount WHERE id=?", &[json!(id)]).await?;
    tx.commit().await?;
    let file = std::path::PathBuf::from(text(&a, "file_path"));
    if file.starts_with(state.data_dir.join("uploads")) {
        let _ = tokio::fs::remove_file(file).await;
    }
    ok(json!({ "deleted_channels": n }))
}

// ------------------------------------------------------------------ refresh

pub async fn refresh_all(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    for id in ids(&state.db, "SELECT id FROM m3u_m3uaccount WHERE is_active=1 AND locked=0", &[]).await? {
        refresh_later(&state, id);
    }
    accepted(json!({ "success": true, "message": "M3U refresh initiated." }))
}
pub async fn refresh_one(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let a = unlocked(&state, id).await?;
    if !truthy(&a["is_active"]) {
        return Err(ApiErr::bad("This account is disabled"));
    }
    refresh_later(&state, id);
    accepted(json!({ "success": true, "message": format!("M3U refresh initiated for account {id}") }))
}
pub async fn refresh_vod(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let a = account(&state, id).await?;
    if a["account_type"] != "XC" {
        return Err(ApiErr::bad("VOD refresh is only available for XtreamCodes accounts"));
    }
    if !truthy(&a["enable_vod"]) {
        return Err(ApiErr::bad("VOD is not enabled for this account"));
    }
    tokio::spawn(async move { crate::vod_sync::sync_account(&state, id).await });
    accepted(json!({ "message": format!("VOD refresh initiated for account {}", text(&a, "name")), "success": true }))
}
pub async fn refresh_info(State(state): State<AppState>, _u: AuthUser, Path(pid): Path<i64>) -> ApiResult {
    let p = profile_rows(&state, &format!("p.id={pid}")).await?.pop().ok_or_else(|| ApiErr::not_found("Profile not found"))?;
    if p["account"]["account_type"] != "XC" {
        return Err(ApiErr::bad("Account information refresh is only available for XtreamCodes accounts"));
    }
    tokio::spawn(async move {
        let name = p["name"].clone();
        match m3u_refresh::refresh_profile_info(&state, pid).await {
            Ok(()) => state.emit_ws_event("account_info_refresh_success", json!({ "profile_id": pid, "profile_name": name, "message": "Account information refreshed" })),
            Err(e) => state.emit_ws_event("account_info_refresh_error", json!({ "profile_id": pid, "profile_name": name, "error": e, "message": e })),
        }
    });
    accepted(json!({ "success": true, "message": "Account info refresh started" }))
}

// ----------------------------------------------------------------- profiles

fn clean_profile(v: &Value) -> Result<Value, ApiErr> {
    let mut b = v.clone();
    if b.get("search_pattern").is_some() && !text(&b, "search_pattern").is_empty() {
        super::channels_api::js_regex(text(&b, "search_pattern"), "", "")?;
    }
    if b.get("exp_date").is_some() {
        b["exp_date"] = exp(v);
    }
    if let Some(m) = b.get("max_streams").cloned() {
        b["max_streams"] = json!(as_int(&m).unwrap_or(0).max(0));
    }
    Ok(b)
}
const PROFILE_FIELDS: &[(&str, &str)] = &[
    ("name", "name"), ("custom_properties", "custom_properties"), ("exp_date", "exp_date"), ("search_pattern", "search_pattern"),
    ("replace_pattern", "replace_pattern"), ("max_streams", "max_streams"), ("is_active", "is_active"),
];

pub async fn list_profiles(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(json!(profile_rows(&state, &format!("p.m3u_account_id={id}")).await?))
}
pub async fn create_profile(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    unlocked(&state, id).await?;
    let mut b = clean_profile(&body.v)?;
    if text(&b, "name").trim().is_empty() || text(&b, "search_pattern").is_empty() || text(&b, "replace_pattern").is_empty() {
        return Err(ApiErr::bad("A profile needs a name, a search pattern and a replace pattern"));
    }
    b["acc"] = json!(id);
    let mut f = PROFILE_FIELDS.to_vec();
    f.push(("acc", "m3u_account_id"));
    let pid = insert(&state.db, "m3u_m3uaccountprofile", &b, &f).await?;
    created(profile_rows(&state, &format!("p.id={pid}")).await?.pop().unwrap_or(Value::Null))
}
async fn one_profile(state: &AppState, id: i64, pid: i64) -> Result<Value, ApiErr> {
    profile_rows(state, &format!("p.id={pid} AND p.m3u_account_id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Profile not found"))
}
pub async fn edit_profile(State(state): State<AppState>, _u: AuthUser, Path((id, pid)): Path<(i64, i64)>, body: Input) -> ApiResult {
    let old = one_profile(&state, id, pid).await?;
    let mut b = clean_profile(&body.v)?;
    if let Some(cp) = b.get("custom_properties").and_then(Value::as_object).cloned() {
        let mut m = old["custom_properties"].as_object().cloned().unwrap_or_default();
        m.extend(cp);
        b["custom_properties"] = Value::Object(m);
    }
    // The default profile takes its limits from the account.
    let n = if truthy(&old["is_default"]) { 5 } else { PROFILE_FIELDS.len() };
    update(&state.db, "m3u_m3uaccountprofile", pid, &b, &PROFILE_FIELDS[..n]).await?;
    ok(one_profile(&state, id, pid).await?)
}
pub async fn delete_profile(State(state): State<AppState>, _u: AuthUser, Path((id, pid)): Path<(i64, i64)>) -> ApiResult {
    if truthy(&one_profile(&state, id, pid).await?["is_default"]) {
        return Err(ApiErr::bad("Cannot delete default profile"));
    }
    exec(&state.db, "DELETE FROM m3u_m3uaccountprofile WHERE id=?", &[json!(pid)]).await?;
    no_content()
}

// ------------------------------------------------------------------ filters

fn check_filter(b: &Value, need: bool) -> Result<(), ApiErr> {
    if need || b.get("filter_type").is_some() {
        if !matches!(text(b, "filter_type"), "group" | "name" | "url") {
            return Err(ApiErr::bad("filter_type must be group, name or url"));
        }
    }
    if need || b.get("regex_pattern").is_some() {
        super::channels_api::js_regex(text(b, "regex_pattern"), "", "")?;
    }
    Ok(())
}
const FILTER_FIELDS: &[(&str, &str)] = &[("filter_type", "filter_type"), ("regex_pattern", "regex_pattern"), ("exclude", "exclude"), ("order", "order_index"), ("custom_properties", "custom_properties")];

pub async fn list_filters(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(json!(rows(&state.db, &format!("{FILTER} WHERE f.m3u_account_id=? ORDER BY f.order_index, f.id"), &[json!(id)]).await?))
}
pub async fn create_filter(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    unlocked(&state, id).await?;
    check_filter(&body.v, true)?;
    let mut b = body.v;
    b["acc"] = json!(id);
    let mut f = FILTER_FIELDS.to_vec();
    f.push(("acc", "m3u_account_id"));
    let fid = insert(&state.db, "m3u_m3ufilter", &b, &f).await?;
    created(row(&state.db, &format!("{FILTER} WHERE f.id=?"), &[json!(fid)]).await?.unwrap_or(Value::Null))
}
pub async fn edit_filter(State(state): State<AppState>, _u: AuthUser, Path((id, fid)): Path<(i64, i64)>, body: Input) -> ApiResult {
    check_filter(&body.v, false)?;
    if int(&state.db, "SELECT COUNT(*) FROM m3u_m3ufilter WHERE id=? AND m3u_account_id=?", &[json!(fid), json!(id)]).await? == 0 {
        return Err(ApiErr::not_found("Filter not found"));
    }
    update(&state.db, "m3u_m3ufilter", fid, &body.v, FILTER_FIELDS).await?;
    ok(row(&state.db, &format!("{FILTER} WHERE f.id=?"), &[json!(fid)]).await?.unwrap_or(Value::Null))
}
pub async fn delete_filter(State(state): State<AppState>, _u: AuthUser, Path((id, fid)): Path<(i64, i64)>) -> ApiResult {
    if exec(&state.db, "DELETE FROM m3u_m3ufilter WHERE id=? AND m3u_account_id=?", &[json!(fid), json!(id)]).await?.0 == 0 {
        return Err(ApiErr::not_found("Filter not found"));
    }
    no_content()
}

// ------------------------------------------------------------- group settings

pub async fn group_settings(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    account(&state, id).await?;
    let list = |k: &str| body.v.get(k).and_then(Value::as_array).cloned().unwrap_or_default();
    let mut tx = state.write().await?;
    for g in list("group_settings") {
        let Some(gid) = g.get("channel_group").and_then(as_int) else { continue };
        let num = |k: &str| g.get(k).and_then(as_float);
        let (start, end) = (num("auto_sync_channel_start"), num("auto_sync_channel_end"));
        if start.is_some_and(|s| s < 1.0) || end.is_some_and(|e| e < 1.0) {
            return Err(ApiErr::bad("Channel numbers must be 1 or higher"));
        }
        if let (Some(s), Some(e)) = (start, end) {
            if e < s {
                return Err(ApiErr::bad("The end of the channel range must not be below its start"));
            }
        }
        let cp = g.get("custom_properties").filter(|c| c.is_object()).cloned().unwrap_or(json!({}));
        exec(
            &mut *tx,
            "INSERT INTO channels_channelgroupm3uaccount (channel_group_id, m3u_account_id, enabled, auto_channel_sync, auto_sync_channel_start, auto_sync_channel_end, custom_properties)
             SELECT id,?,?,?,?,?,? FROM channels_channelgroup WHERE id=?
             ON CONFLICT(channel_group_id, m3u_account_id) DO UPDATE SET enabled=excluded.enabled, auto_channel_sync=excluded.auto_channel_sync,
             auto_sync_channel_start=excluded.auto_sync_channel_start, auto_sync_channel_end=excluded.auto_sync_channel_end, custom_properties=excluded.custom_properties",
            &[json!(id), json!(g.get("enabled").is_none_or(truthy)), json!(g.get("auto_channel_sync").is_some_and(truthy)), json!(start), json!(end), cp, json!(gid)],
        )
        .await?;
    }
    for c in list("category_settings") {
        let Some(cid) = c.get("id").and_then(as_int) else { continue };
        exec(
            &mut *tx,
            "INSERT INTO vod_vodcategoryrelation (category_id, m3u_account_id, enabled, custom_properties) SELECT id,?,?,? FROM vod_vodcategory WHERE id=?
             ON CONFLICT(category_id, m3u_account_id) DO UPDATE SET enabled=excluded.enabled, custom_properties=excluded.custom_properties",
            &[json!(id), json!(c.get("enabled").is_none_or(truthy)), c.get("custom_properties").filter(|c| c.is_object()).cloned().unwrap_or(json!({})), json!(cid)],
        )
        .await?;
    }
    tx.commit().await?;
    ok(json!({ "message": "Group settings updated successfully" }))
}

/// Renumber a group's auto-created channels without gaps.
pub async fn repack(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, q: Qs, body: Input) -> ApiResult {
    let gid = q.int("channel_group_id").or(body.v.get("channel_group_id").and_then(as_int)).ok_or_else(|| ApiErr::bad("channel_group_id is required"))?;
    let mut tx = state.write().await?;
    let rel = row(&mut *tx, "SELECT auto_sync_channel_start AS s, auto_sync_channel_end AS e FROM channels_channelgroupm3uaccount WHERE m3u_account_id=? AND channel_group_id=?", &[json!(id), json!(gid)])
        .await?.ok_or_else(|| ApiErr::not_found("This group does not belong to the account"))?;
    let chans = rows(
        &mut *tx,
        "SELECT c.id, c.channel_number AS n, c.hidden_from_output AS hidden FROM channels_channel c WHERE c.auto_created=1 AND c.auto_created_by_id=? AND EXISTS
         (SELECT 1 FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id=c.id AND s.channel_group_id=?) ORDER BY c.channel_number NULLS LAST, c.id",
        &[json!(id), json!(gid)],
    )
    .await?;
    let mut nums = super::channels_api::Numbers::load(&mut tx).await?;
    for c in &chans {
        if let Some(n) = as_float(&c["n"]) {
            nums.release(n);
        }
    }
    let end = as_float(&rel["e"]).unwrap_or(f64::MAX);
    let mut next = as_float(&rel["s"]).unwrap_or(1.0);
    let (mut assigned, mut released, mut failed) = (0, 0, 0);
    for c in &chans {
        let n = if truthy(&c["hidden"]) {
            released += 1;
            None
        } else {
            let n = nums.take(next);
            if n > end {
                failed += 1;
                None
            } else {
                assigned += 1;
                next = n + 1.0;
                Some(n)
            }
        };
        exec(&mut *tx, "UPDATE channels_channel SET channel_number=? WHERE id=?", &[json!(n), c["id"].clone()]).await?;
    }
    tx.commit().await?;
    ok(json!({ "assigned": assigned, "released": released, "failed": failed }))
}

// ------------------------------------------------------------- server groups

pub async fn list_server_groups(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(rows(&state.db, "SELECT id, name FROM m3u_servergroup ORDER BY id", &[]).await?))
}
pub async fn create_server_group(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = text(&b.v, "name").trim();
    if n.is_empty() {
        return Err(ApiErr::bad("name may not be blank."));
    }
    let id = exec(&state.db, "INSERT INTO m3u_servergroup (name) VALUES (?)", &[json!(n)]).await?.1;
    created(json!({ "id": id, "name": n }))
}
pub async fn edit_server_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let n = text(&b.v, "name").trim();
    if n.is_empty() {
        return Err(ApiErr::bad("name may not be blank."));
    }
    if exec(&state.db, "UPDATE m3u_servergroup SET name=? WHERE id=?", &[json!(n), json!(id)]).await?.0 == 0 {
        return Err(ApiErr::not_found("Server group not found"));
    }
    ok(json!({ "id": id, "name": n }))
}
pub async fn delete_server_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    exec(&state.db, "DELETE FROM m3u_servergroup WHERE id=?", &[json!(id)]).await?;
    no_content()
}
