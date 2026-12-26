//! Channel groups, channel profiles and logos.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{json, Value};
use std::path::PathBuf;

use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::sqlj::*;
use crate::state::AppState;

// ------------------------------------------------------------------- groups

pub const RELATION: &str = r#"json_object('m3u_accounts',r.m3u_account_id,'channel_group',r.channel_group_id,'enabled',json(iif(r.enabled,'true','false')),
  'auto_channel_sync',json(iif(r.auto_channel_sync,'true','false')),'auto_sync_channel_start',r.auto_sync_channel_start,
  'auto_sync_channel_end',r.auto_sync_channel_end,'custom_properties',json(r.custom_properties),'is_stale',json(iif(r.is_stale,'true','false')),
  'last_seen',replace(r.last_seen,' ','T')||'Z','stream_count',(SELECT COUNT(*) FROM channels_stream s WHERE s.channel_group_id=r.channel_group_id AND s.m3u_account_id=r.m3u_account_id))"#;

const LOCKED: &str = "(SELECT id FROM m3u_m3uaccount WHERE locked=1)";

async fn fetch_groups(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(
        &state.db,
        &format!(
            r#"SELECT g.id, g.name, g.sort_order,
             (SELECT MIN(e_number) FROM v_channel WHERE e_group_id=g.id) AS min_channel_number,
             (SELECT COUNT(*) FROM v_channel WHERE e_group_id=g.id) AS channel_count,
             EXISTS(SELECT 1 FROM channels_channelgroupm3uaccount r WHERE r.channel_group_id=g.id AND r.m3u_account_id IN {LOCKED}) AS "b:is_custom",
             (SELECT COUNT(*) FROM channels_channelgroupm3uaccount r WHERE r.channel_group_id=g.id AND r.m3u_account_id NOT IN {LOCKED}) AS m3u_account_count,
             (SELECT json_group_array({RELATION}) FROM channels_channelgroupm3uaccount r WHERE r.channel_group_id=g.id AND r.m3u_account_id NOT IN {LOCKED}) AS "j:m3u_accounts"
             FROM channels_channelgroup g WHERE {cond} ORDER BY g.sort_order NULLS LAST, g.name COLLATE NOCASE"#
        ),
        &[],
    )
    .await?)
}

async fn group(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch_groups(state, &format!("g.id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Group not found"))
}

pub async fn list_groups(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(fetch_groups(&state, "1").await?))
}
pub async fn get_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(group(&state, id).await?)
}

fn name_of(b: &Value) -> Result<String, ApiErr> {
    let n = text(b, "name").trim().to_string();
    if n.is_empty() {
        return Err(ApiErr(StatusCode::BAD_REQUEST, json!({ "detail": "name may not be blank.", "error": "name may not be blank.", "name": ["This field may not be blank."] })));
    }
    Ok(n)
}

pub async fn create_group(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = name_of(&b.v)?;
    let mut tx = state.write().await?;
    let id = exec(&mut *tx, "INSERT INTO channels_channelgroup (name) VALUES (?)", &[json!(n)]).await?.1;
    super::channels_api::mark_custom(&mut tx, id).await?;
    tx.commit().await?;
    created(group(&state, id).await?)
}

pub async fn edit_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let g = group(&state, id).await?;
    let provider = g["m3u_account_count"].as_i64().unwrap_or(0) > 0;
    if provider && !truthy(&g["is_custom"]) {
        return Err(ApiErr::bad("Cannot edit group with M3U account associations"));
    }
    let Some(_) = b.v.get("name") else { return ok(g) };
    let n = name_of(&b.v)?;
    if !provider || n == text(&g, "name") {
        exec(&state.db, "UPDATE channels_channelgroup SET name=? WHERE id=?", &[json!(n), json!(id)]).await?;
        return ok(group(&state, id).await?);
    }
    // The name belongs to a provider group as well: move the hand-made
    // channels to a new group and leave the provider's group alone.
    let mut tx = state.write().await?;
    let new = exec(&mut *tx, "INSERT INTO channels_channelgroup (name, sort_order) VALUES (?,?)", &[json!(n), g["sort_order"].clone()]).await?.1;
    super::channels_api::mark_custom(&mut tx, new).await?;
    exec(&mut *tx, "UPDATE channels_channel SET channel_group_id=? WHERE channel_group_id=? AND auto_created=0", &[json!(new), json!(id)]).await?;
    exec(&mut *tx, &format!("DELETE FROM channels_channelgroupm3uaccount WHERE channel_group_id=? AND m3u_account_id IN {LOCKED}"), &[json!(id)]).await?;
    tx.commit().await?;
    let mut out = group(&state, new).await?;
    out["demoted_group"] = group(&state, id).await?;
    ok(out)
}

pub async fn delete_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let g = group(&state, id).await?;
    if g["channel_count"].as_i64() != Some(0) {
        return Err(ApiErr::bad("Cannot delete group with associated channels"));
    }
    if g["m3u_account_count"].as_i64() != Some(0) {
        return Err(ApiErr::bad("Cannot delete group with M3U account associations"));
    }
    exec(&state.db, "DELETE FROM channels_channelgroup WHERE id=?", &[json!(id)]).await?;
    no_content()
}

pub async fn reorder_groups(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let list = int_list(b.v.get("group_ids"));
    if list.is_empty() {
        return Err(ApiErr::bad("group_ids must be a non-empty list"));
    }
    let mut tx = state.write().await?;
    for (i, id) in list.iter().enumerate() {
        exec(&mut *tx, "UPDATE channels_channelgroup SET sort_order=? WHERE id=?", &[json!(i), json!(id)]).await?;
    }
    tx.commit().await?;
    ok(json!(fetch_groups(&state, "1").await?))
}

pub async fn cleanup_groups(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    // Provider links always keep a group; custom ones do unless asked otherwise.
    let link = if b.v.get("include_custom").is_some_and(truthy) { format!("AND m3u_account_id NOT IN {LOCKED}") } else { String::new() };
    let gone = rows(
        &state.db,
        &format!(
            "DELETE FROM channels_channelgroup WHERE id NOT IN (SELECT e_group_id FROM v_channel WHERE e_group_id IS NOT NULL)
             AND id NOT IN (SELECT channel_group_id FROM channels_channelgroupm3uaccount WHERE 1 {link}) RETURNING name"
        ),
        &[],
    )
    .await?;
    let names: Vec<Value> = gone.into_iter().map(|r| r["name"].clone()).collect();
    ok(json!({ "message": format!("Successfully deleted {} unused channel groups", names.len()), "deleted_count": names.len(), "deleted_groups": names }))
}

pub async fn claim_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    group(&state, id).await?;
    super::channels_api::mark_custom(&mut *state.db.acquire().await?, id).await?;
    ok(group(&state, id).await?)
}
pub async fn unclaim_group(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    if group(&state, id).await?["channel_count"].as_i64() != Some(0) {
        return Err(ApiErr::bad("Cannot unclaim group with associated channels"));
    }
    exec(&state.db, &format!("DELETE FROM channels_channelgroupm3uaccount WHERE channel_group_id=? AND m3u_account_id IN {LOCKED}"), &[json!(id)]).await?;
    ok(group(&state, id).await?)
}

// ----------------------------------------------------------------- profiles

async fn fetch_profiles(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(
        &state.db,
        &format!(
            r#"SELECT p.id, p.name, (SELECT json_group_array(channel_id) FROM channels_channelprofile_membership WHERE channel_profile_id=p.id AND enabled=1) AS "j:channels"
             FROM channels_channelprofile p WHERE {cond} ORDER BY p.id"#
        ),
        &[],
    )
    .await?)
}
async fn profile(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch_profiles(state, &format!("p.id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Profile not found"))
}

pub async fn list_profiles(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    let cond = if u.is_admin() {
        "1".into()
    } else {
        format!("NOT EXISTS (SELECT 1 FROM accounts_user_channel_profiles WHERE user_id={0}) OR p.id IN (SELECT channelprofile_id FROM accounts_user_channel_profiles WHERE user_id={0})", u.id)
    };
    ok(json!(fetch_profiles(&state, &cond).await?))
}
pub async fn get_profile(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(profile(&state, id).await?)
}
pub async fn create_profile(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = name_of(&b.v)?;
    let on = !b.v.get("start_empty").is_some_and(truthy);
    let mut tx = state.write().await?;
    let id = exec(&mut *tx, "INSERT INTO channels_channelprofile (name) VALUES (?)", &[json!(n)]).await?.1;
    exec(&mut *tx, "INSERT INTO channels_channelprofile_membership (channel_profile_id, channel_id, enabled) SELECT ?, id, ? FROM channels_channel", &[json!(id), json!(on)]).await?;
    tx.commit().await?;
    created(profile(&state, id).await?)
}
pub async fn edit_profile(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    profile(&state, id).await?;
    exec(&state.db, "UPDATE channels_channelprofile SET name=? WHERE id=?", &[json!(name_of(&b.v)?), json!(id)]).await?;
    ok(profile(&state, id).await?)
}
pub async fn delete_profile(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    profile(&state, id).await?;
    exec(&state.db, "DELETE FROM channels_channelprofile WHERE id=?", &[json!(id)]).await?;
    no_content()
}
pub async fn duplicate_profile(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    profile(&state, id).await?;
    let n = name_of(&b.v)?;
    let mut tx = state.write().await?;
    let new = exec(&mut *tx, "INSERT INTO channels_channelprofile (name) VALUES (?)", &[json!(n)]).await?.1;
    exec(&mut *tx, "INSERT INTO channels_channelprofile_membership (channel_profile_id, channel_id, enabled) SELECT ?, channel_id, enabled FROM channels_channelprofile_membership WHERE channel_profile_id=?", &[json!(new), json!(id)]).await?;
    tx.commit().await?;
    created(profile(&state, new).await?)
}

const SET_MEMBER: &str = "INSERT INTO channels_channelprofile_membership (channel_profile_id, channel_id, enabled) VALUES (?,?,?)
  ON CONFLICT(channel_profile_id, channel_id) DO UPDATE SET enabled=excluded.enabled";

pub async fn set_member(State(state): State<AppState>, _u: AuthUser, Path((pid, cid)): Path<(i64, i64)>, b: Input) -> ApiResult {
    profile(&state, pid).await?;
    let on = b.v.get("enabled").is_none_or(truthy);
    exec(&state.db, SET_MEMBER, &[json!(pid), json!(cid), json!(on)]).await?;
    ok(json!({ "channel_profile": pid, "channel": cid, "enabled": on }))
}

pub async fn bulk_members(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    profile(&state, id).await?;
    let list = b.v.get("channels").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut tx = state.write().await?;
    let known: std::collections::HashSet<i64> = ids(&mut *tx, "SELECT id FROM channels_channel", &[]).await?.into_iter().collect();
    let (mut n, mut bad) = (0, Vec::new());
    for c in &list {
        let Some(cid) = c.get("channel_id").and_then(as_int) else { continue };
        if !known.contains(&cid) {
            bad.push(cid);
            continue;
        }
        exec(&mut *tx, SET_MEMBER, &[json!(id), json!(cid), json!(c.get("enabled").is_none_or(truthy))]).await?;
        n += 1;
    }
    tx.commit().await?;
    ok(json!({ "status": "success", "updated": n, "created": 0, "invalid_channels": bad }))
}

// -------------------------------------------------------------------- logos

const USED: &str = "EXISTS (SELECT 1 FROM v_channel v WHERE v.e_logo_id=l.id)";
const MAX_LOGO: usize = 5 << 20;

async fn fetch_logos(state: &AppState, cond: &str, p: &[Value], tail: &str) -> Result<Vec<Value>, ApiErr> {
    let mut out = rows(
        &state.db,
        &format!(
            r#"SELECT l.id, l.name, l.url, (SELECT COUNT(*) FROM v_channel WHERE e_logo_id=l.id) AS channel_count, {USED} AS "b:is_used",
             (SELECT json_group_array(e_name) FROM (SELECT e_name FROM v_channel WHERE e_logo_id=l.id LIMIT 5)) AS "j:channel_names"
             FROM channels_logo l WHERE {cond} ORDER BY l.name COLLATE NOCASE, l.id {tail}"#
        ),
        p,
    )
    .await?;
    for l in &mut out {
        l["cache_url"] = json!(cache_url(l["id"].as_i64().unwrap_or(0), text(l, "url")));
    }
    Ok(out)
}

/// Path of the cached logo. The hash changes with the URL, so browsers reload it.
pub fn cache_url(id: i64, url: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("/api/channels/logos/{id}/cache/?v={}", &hex::encode(Sha256::digest(url.as_bytes()))[..8])
}

async fn logo(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch_logos(state, "l.id=?", &[json!(id)], "").await?.pop().ok_or_else(|| ApiErr::not_found("Logo not found"))
}

pub async fn list_logos(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (mut w, mut p) = (vec!["1".to_string()], Vec::new());
    if q.contains_key("ids") {
        w.push(format!("l.id IN ({})", in_list(&q.ints("ids"))));
    }
    if q.s("used").is_some() {
        w.push(format!("{}{USED}", if q.flag("used") { "" } else { "NOT " }));
    }
    if let Some(n) = q.s("name") {
        w.push("l.name LIKE ? ESCAPE '\\'".into());
        p.push(like(n));
    }
    let w = w.join(" AND ");
    if q.flag("no_pagination") {
        return ok(json!(fetch_logos(&state, &w, &p, "").await?));
    }
    let (page, size) = page_of(&q, 50, 1000);
    let out = fetch_logos(&state, &w, &p, &format!("LIMIT {size} OFFSET {}", (page - 1) * size)).await?;
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM channels_logo l WHERE {w}"), &p).await?;
    ok(paginated(n, page, size, out))
}
pub async fn get_logo(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(logo(&state, id).await?)
}

async fn check_logo(state: &AppState, b: &Value, skip: i64) -> Result<(String, String), ApiErr> {
    let u = text(b, "url").trim().to_string();
    if !(u.starts_with("http://") || u.starts_with("https://") || u.starts_with("/data/logos/")) || u.contains("..") {
        return Err(ApiErr::bad("Logo URL must start with http:// or https://"));
    }
    if int(&state.db, "SELECT COUNT(*) FROM channels_logo WHERE url=? AND id<>?", &[json!(u), json!(skip)]).await? > 0 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, json!({ "detail": "logo with this url already exists.", "error": "logo with this url already exists.", "url": ["logo with this url already exists."] })));
    }
    Ok((name_of(b)?, u))
}
pub async fn create_logo(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (n, u) = check_logo(&state, &b.v, 0).await?;
    let id = exec(&state.db, "INSERT INTO channels_logo (name,url) VALUES (?,?)", &[json!(n), json!(u)]).await?.1;
    created(logo(&state, id).await?)
}
pub async fn edit_logo(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let mut v = logo(&state, id).await?;
    for k in ["name", "url"] {
        if let Some(x) = b.v.get(k) {
            v[k] = x.clone();
        }
    }
    let (n, u) = check_logo(&state, &v, id).await?;
    exec(&state.db, "UPDATE channels_logo SET name=?, url=? WHERE id=?", &[json!(n), json!(u), json!(id)]).await?;
    ok(logo(&state, id).await?)
}

fn local_file(state: &AppState, url: &str) -> Option<PathBuf> {
    let name = url.strip_prefix("/data/logos/")?;
    (!name.is_empty() && !name.contains(['/', '\\']) && name != "..").then(|| state.data_dir.join("logos").join(name))
}

pub async fn upload_logo(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (fname, data) = b.file.ok_or_else(|| ApiErr::bad("No file provided"))?;
    if data.len() > MAX_LOGO {
        return Err(ApiErr::bad("The file is larger than 5 MB"));
    }
    let base = fname.rsplit(['/', '\\']).next().unwrap_or("");
    let safe: String = base.chars().map(|c| if c.is_alphanumeric() || "-_. ".contains(c) { c } else { '_' }).collect();
    let ext = safe.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    // SVG is left out: it can carry scripts and would be served from our origin.
    let magic = data.starts_with(b"\x89PNG") || data.starts_with(b"\xff\xd8\xff") || data.starts_with(b"GIF8") || (data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP"));
    if !matches!(ext.as_str(), "png" | "jpg" | "jpeg" | "gif" | "webp") || !magic || safe.starts_with('.') {
        return Err(ApiErr::bad("Only PNG, JPEG, GIF and WebP images are accepted"));
    }
    let url = format!("/data/logos/{safe}");
    let path = state.data_dir.join("logos").join(&safe);
    if path.exists() && !b.v.get("overwrite").is_some_and(truthy) {
        return Err(ApiErr(StatusCode::CONFLICT, json!({ "error": format!("A logo file named {safe} already exists"), "already_exists": true })));
    }
    let fail = |e: std::io::Error| ApiErr(StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": format!("Could not save the logo: {e}") }));
    tokio::fs::create_dir_all(state.data_dir.join("logos")).await.map_err(fail)?;
    tokio::fs::write(&path, &data).await.map_err(fail)?;
    let name = Some(text(&b.v, "name").trim()).filter(|n| !n.is_empty()).unwrap_or_else(|| safe.rsplit_once('.').map(|x| x.0).unwrap_or(&safe)).to_string();
    let id = match ids(&state.db, "SELECT id FROM channels_logo WHERE url=?", &[json!(url)]).await?.pop() {
        Some(i) => i,
        None => exec(&state.db, "INSERT INTO channels_logo (name,url) VALUES (?,?)", &[json!(name), json!(url)]).await?.1,
    };
    created(logo(&state, id).await?)
}

async fn remove_logos(state: &AppState, cond: &str, files: bool) -> Result<(Vec<Value>, usize), ApiErr> {
    let gone = rows(&state.db, &format!("DELETE FROM channels_logo AS l WHERE {cond} RETURNING name, url"), &[]).await?;
    let mut n = 0;
    if files {
        for l in &gone {
            if let Some(p) = local_file(state, text(l, "url")) {
                n += tokio::fs::remove_file(p).await.is_ok() as usize;
            }
        }
    }
    Ok((gone.into_iter().map(|l| l["name"].clone()).collect(), n))
}
pub async fn delete_logo(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, q: Qs) -> ApiResult {
    if remove_logos(&state, &format!("l.id={id}"), q.flag("delete_file")).await?.0.is_empty() {
        return Err(ApiErr::not_found("Logo not found"));
    }
    no_content()
}
pub async fn bulk_delete_logos(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let list = int_list(b.v.get("logo_ids"));
    if list.is_empty() {
        return Err(ApiErr::bad("No logo IDs provided"));
    }
    let (names, files) = remove_logos(&state, &format!("l.id IN ({})", in_list(&list)), b.v.get("delete_files").is_some_and(truthy)).await?;
    ok(json!({ "message": format!("Successfully deleted {} logos", names.len()), "deleted_count": names.len(), "local_files_deleted": files }))
}
pub async fn cleanup_logos(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (names, files) = remove_logos(
        &state,
        "l.id NOT IN (SELECT logo_id FROM channels_channel WHERE logo_id IS NOT NULL UNION SELECT logo_id FROM channels_channeloverride WHERE logo_id IS NOT NULL)",
        b.v.get("delete_files").is_some_and(truthy),
    )
    .await?;
    ok(json!({ "message": format!("Successfully deleted {} unused logos", names.len()), "deleted_count": names.len(), "deleted_logos": names, "local_files_deleted": files }))
}

/// Serve a logo: uploaded files from disk, remote ones through a disk cache.
pub async fn logo_image(State(state): State<AppState>, Path(id): Path<i64>) -> Response {
    let url = match row(&state.db, "SELECT url FROM channels_logo WHERE id=?", &[json!(id)]).await {
        Ok(Some(r)) => text(&r, "url").to_string(),
        _ => return (StatusCode::NOT_FOUND, "Logo not found").into_response(),
    };
    if let Some(p) = local_file(&state, &url) {
        return match tokio::fs::read(&p).await {
            Ok(b) => super::images::respond(b),
            Err(_) => (StatusCode::NOT_FOUND, "Logo not found").into_response(),
        };
    }
    super::images::proxied(&state, &url).await
}
