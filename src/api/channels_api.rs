//! Channels: listing, editing, numbering, bulk actions.

use axum::extract::{Path, State};
use serde_json::{json, Value};
use sqlx::SqliteConnection;
use std::collections::{HashMap, HashSet};

use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::sqlj::*;
use crate::state::AppState;

/// All columns the web UI reads. `v` is the `v_channel` view.
const CHANNEL: &str = r#"SELECT v.id, v.channel_number, v.name, v.channel_group_id, v.tvg_id,
  v.tvc_guide_stationid, v.epg_data_id, v.stream_profile_id, v.uuid, v.logo_id, v.user_level,
  v.is_adult AS "b:is_adult", v.is_catchup AS "b:is_catchup", v.catchup_days, v.is_radio AS "b:is_radio",
  v.hidden_from_output AS "b:hidden_from_output", v.auto_created AS "b:auto_created",
  v.auto_created_by_id AS auto_created_by,
  (SELECT name FROM m3u_m3uaccount WHERE id=v.auto_created_by_id) AS auto_created_by_name,
  (SELECT json_group_array(stream_id) FROM (SELECT stream_id FROM channels_channelstream WHERE channel_id=v.id ORDER BY "order", id)) AS "j:streams",
  CASE WHEN v.has_override THEN (SELECT json_object('name',name,'channel_number',channel_number,'channel_group_id',channel_group_id,
     'logo_id',logo_id,'tvg_id',tvg_id,'tvc_guide_stationid',tvc_guide_stationid,'epg_data_id',epg_data_id,'stream_profile_id',stream_profile_id,
     'is_radio',CASE is_radio WHEN 1 THEN json('true') WHEN 0 THEN json('false') END)
     FROM channels_channeloverride WHERE channel_id=v.id) END AS "j:override",
  CASE WHEN v.auto_created THEN (SELECT json_object('id',s.id,'name',s.name,'stream_chno',s.stream_chno) FROM channels_channelstream cs
     JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id=v.id ORDER BY cs."order", cs.id LIMIT 1) END AS "j:source_stream",
  v.e_name AS effective_name, v.e_number AS effective_channel_number, v.e_group_id AS effective_channel_group_id,
  v.e_logo_id AS effective_logo_id, v.e_tvg_id AS effective_tvg_id, v.e_tvc AS effective_tvc_guide_stationid,
  v.e_epg_id AS effective_epg_data_id, v.e_profile_id AS effective_stream_profile_id, v.e_is_radio AS "b:effective_is_radio"
  FROM v_channel v"#;

const FIELDS: &[(&str, &str)] = &[
    ("channel_number", "channel_number"),
    ("name", "name"),
    ("channel_group_id", "channel_group_id"),
    ("tvg_id", "tvg_id"),
    ("tvc_guide_stationid", "tvc_guide_stationid"),
    ("epg_data_id", "epg_data_id"),
    ("stream_profile_id", "stream_profile_id"),
    ("logo_id", "logo_id"),
    ("user_level", "user_level"),
    ("is_adult", "is_adult"),
    ("is_radio", "is_radio"),
    ("hidden_from_output", "hidden_from_output"),
];
pub const OVERRIDES: &[&str] = &[
    "name", "channel_number", "channel_group_id", "logo_id", "tvg_id",
    "tvc_guide_stationid", "epg_data_id", "stream_profile_id", "is_radio",
];

// ---------------------------------------------------------------- selection

/// SQL condition limiting `v` to the channels a user may see.
pub fn user_scope(user: &AuthUser) -> String {
    if user.is_admin() {
        return "1".into();
    }
    format!(
        "(v.user_level <= {l} AND (NOT EXISTS (SELECT 1 FROM accounts_user_channel_profiles WHERE user_id={u})
          OR EXISTS (SELECT 1 FROM accounts_user_channel_profiles ucp JOIN channels_channelprofile_membership m
             ON m.channel_profile_id=ucp.channelprofile_id AND m.enabled=1 WHERE ucp.user_id={u} AND m.channel_id=v.id))
          AND (v.is_adult=0 OR NOT EXISTS (SELECT 1 FROM accounts_user au WHERE au.id={u} AND json_extract(au.custom_properties,'$.hide_adult_content') IN (1,'true'))))",
        l = user.user_level,
        u = user.id
    )
}

fn csv(s: &str) -> (bool, Value) {
    let vals: Vec<&str> = s.split(',').map(str::trim).filter(|v| !v.is_empty()).collect();
    (vals.contains(&"null"), json!(vals))
}

fn filters(q: &Qs, user: &AuthUser, visibility: bool) -> (String, Vec<Value>) {
    let mut w = vec![user_scope(user)];
    let mut p: Vec<Value> = Vec::new();
    if let Some(v) = q.s("name") {
        w.push("v.e_name LIKE ? ESCAPE '\\'".into());
        p.push(like(v));
    }
    for term in q.s("search").unwrap_or("").split_whitespace() {
        w.push("(v.e_name LIKE ? ESCAPE '\\' OR (SELECT name FROM channels_channelgroup WHERE id=v.e_group_id) LIKE ? ESCAPE '\\')".into());
        p.extend([like(term), like(term)]);
    }
    if let Some(v) = q.s("channel_group") {
        w.push("v.e_group_id IN (SELECT id FROM channels_channelgroup WHERE name IN (SELECT value FROM json_each(?)))".into());
        p.push(csv(v).1);
    }
    let g = q.ints("channel_group_id");
    if !g.is_empty() {
        w.push(format!("v.e_group_id IN ({})", in_list(&g)));
    }
    if q.s("auto_created").is_some() {
        w.push(format!("v.auto_created={}", q.flag("auto_created") as i32));
    }
    if let Some(v) = q.s("epg") {
        let (null, vals) = csv(v);
        w.push(format!(
            "({} v.e_epg_id IN (SELECT d.id FROM epg_epgdata d JOIN epg_epgsource s ON s.id=d.epg_source_id WHERE s.name IN (SELECT value FROM json_each(?))))",
            if null { "v.e_epg_id IS NULL OR" } else { "" }
        ));
        p.push(vals);
    }
    if let Some(pid) = q.int("channel_profile_id") {
        if !q.contains_key("show_disabled") {
            w.push(format!("EXISTS (SELECT 1 FROM channels_channelprofile_membership m WHERE m.channel_id=v.id AND m.channel_profile_id={pid} AND m.enabled=1)"));
        }
    }
    let any_stream = |cond: &str| format!("EXISTS (SELECT 1 FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id=v.id AND {cond})");
    if q.flag("only_streamless") {
        w.push(format!("NOT {}", any_stream("1")));
    }
    if q.flag("only_stale") {
        w.push(any_stream("s.is_stale=1"));
    }
    if q.flag("only_has_overrides") {
        w.push("v.has_override".into());
    }
    if q.flag("only_catchup") {
        w.push("v.is_catchup=1".into());
    }
    if q.flag("only_radio") {
        w.push("v.e_is_radio=1".into());
    }
    if visibility {
        match q.s("visibility_filter") {
            Some("all") => {}
            Some("hidden") => w.push("v.hidden_from_output=1".into()),
            _ => w.push("v.hidden_from_output=0".into()),
        }
    }
    (w.join(" AND "), p)
}

fn order_by(q: &Qs) -> String {
    let o = q.s("ordering").unwrap_or("channel_number");
    let (desc, key) = (o.starts_with('-'), o.trim_start_matches('-'));
    let d = if desc { "DESC" } else { "ASC" };
    let col = match key {
        "name" => "v.e_name COLLATE NOCASE",
        "channel_group__name" => "(SELECT name FROM channels_channelgroup WHERE id=v.e_group_id) COLLATE NOCASE",
        "epg_data__name" => "(SELECT name FROM epg_epgdata WHERE id=v.e_epg_id) COLLATE NOCASE",
        "group_order" => {
            return format!(
                "(SELECT sort_order FROM channels_channelgroup WHERE id=v.e_group_id) {d} NULLS LAST,
                 (SELECT lower(name) FROM channels_channelgroup WHERE id=v.e_group_id) {d} NULLS LAST, v.e_number NULLS LAST, v.id"
            )
        }
        _ => "v.e_number",
    };
    format!("{col} {d} NULLS LAST, v.id")
}

/// Replace the stream ids of each channel with full stream objects.
async fn expand_streams(state: &AppState, list: &mut [Value], user: &AuthUser) -> Result<(), ApiErr> {
    let want: Vec<i64> = list.iter().flat_map(|c| int_list(c.get("streams"))).collect::<HashSet<_>>().into_iter().collect();
    let mut by_id: HashMap<i64, Value> = HashMap::new();
    for s in super::streams_api::fetch(state, &format!("s.id IN ({})", in_list(&want)), &[], "s.id", user).await? {
        by_id.insert(s["id"].as_i64().unwrap_or(0), s);
    }
    for c in list {
        let full: Vec<Value> = int_list(c.get("streams")).iter().filter_map(|i| by_id.get(i).cloned()).collect();
        c["streams"] = json!(full);
    }
    Ok(())
}

pub async fn fetch(state: &AppState, ids: &[i64]) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(&state.db, &format!("{CHANNEL} WHERE v.id IN ({}) ORDER BY v.e_number NULLS LAST, v.id", in_list(ids)), &[]).await?)
}

pub async fn fetch_one(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    fetch(state, &[id]).await?.pop().ok_or_else(|| ApiErr::not_found("Channel not found"))
}

pub async fn list(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q, &user, true);
    let order = order_by(&q);
    let paged = q.contains_key("page");
    let (page, size) = page_of(&q, 50, 10_000);
    let limit = if paged { format!("LIMIT {size} OFFSET {}", (page - 1) * size) } else { String::new() };
    let mut out = rows(&state.db, &format!("{CHANNEL} WHERE {w} ORDER BY {order} {limit}"), &p).await?;
    if q.flag("include_streams") {
        expand_streams(&state, &mut out, &user).await?;
    }
    if !paged {
        return ok(json!(out));
    }
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM v_channel v WHERE {w}"), &p).await?;
    ok(paginated(n, page, size, out))
}

pub async fn list_ids(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q, &user, true);
    ok(json!(ids(&state.db, &format!("SELECT v.id FROM v_channel v WHERE {w} ORDER BY {}", order_by(&q)), &p).await?))
}

pub async fn summary(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let (w, p) = filters(&q, &user, true);
    let sql = format!(
        "SELECT v.id, v.uuid, v.e_name AS name, v.e_logo_id AS logo_id, v.e_number AS channel_number,
         v.e_epg_id AS epg_data_id, v.e_group_id AS channel_group_id FROM v_channel v WHERE {w} ORDER BY {}",
        order_by(&q)
    );
    ok(json!(rows(&state.db, &sql, &p).await?))
}

pub async fn numbers_in_range(State(state): State<AppState>, user: AuthUser, q: Qs) -> ApiResult {
    let Some(raw) = q.s("start") else { return ok(json!({ "occupants": [] })) };
    let a: f64 = raw.parse().map_err(|_| ApiErr::bad("Invalid start value"))?;
    let b: f64 = q.s("end").unwrap_or(raw).parse().map_err(|_| ApiErr::bad("Invalid end value"))?;
    let sql = format!(
        r#"SELECT v.id, v.e_name AS name, v.e_number AS channel_number,
         (SELECT name FROM channels_channelgroup WHERE id=v.e_group_id) AS channel_group, v.e_group_id AS channel_group_id,
         v.auto_created AS "b:auto_created", v.auto_created_by_id AS auto_created_by_account_id,
         v.number_overridden AS "b:has_channel_number_override"
         FROM v_channel v WHERE {} AND v.e_number BETWEEN ? AND ? ORDER BY v.e_number LIMIT 50"#,
        user_scope(&user)
    );
    ok(json!({ "occupants": rows(&state.db, &sql, &[json!(a.min(b)), json!(a.max(b))]).await? }))
}

pub async fn by_uuids(State(state): State<AppState>, user: AuthUser, body: Input) -> ApiResult {
    let list = body.v.get("uuids").filter(|v| v.is_array()).cloned().ok_or_else(|| ApiErr::bad("uuids must be a list of strings"))?;
    let sql = format!("{CHANNEL} WHERE {} AND v.uuid IN (SELECT value FROM json_each(?))", user_scope(&user));
    ok(json!(rows(&state.db, &sql, &[list]).await?))
}

pub async fn get(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>, q: Qs) -> ApiResult {
    let mut v = rows(&state.db, &format!("{CHANNEL} WHERE v.id=? AND {}", user_scope(&user)), &[json!(id)]).await?;
    if v.is_empty() {
        return Err(ApiErr::not_found("Channel not found"));
    }
    if q.flag("include_streams") {
        expand_streams(&state, &mut v, &user).await?;
    }
    ok(v.remove(0))
}

pub async fn channel_streams(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let mut v = rows(&state.db, &format!("{CHANNEL} WHERE v.id=? AND {}", user_scope(&user)), &[json!(id)]).await?;
    if v.is_empty() {
        return Err(ApiErr::not_found("Channel not found"));
    }
    expand_streams(&state, &mut v, &user).await?;
    ok(v[0]["streams"].take())
}

pub async fn stream_stats(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>, q: Qs) -> ApiResult {
    let mut w = format!("s.id IN (SELECT stream_id FROM channels_channelstream WHERE channel_id=?) AND EXISTS (SELECT 1 FROM v_channel v WHERE v.id={id} AND {})", user_scope(&user));
    let mut p = vec![json!(id)];
    if let Some(t) = q.s("since").and_then(parse_time) {
        w += " AND s.stream_stats_updated_at > ?";
        p.push(json!(db_time(t)));
    }
    let only = q.ints("ids");
    if !only.is_empty() {
        w += &format!(" AND s.id IN ({})", in_list(&only));
    }
    ok(json!(rows(&state.db, &format!(r#"SELECT s.id, s.stream_stats AS "j:stream_stats", s.stream_stats_updated_at AS "t:stream_stats_updated_at" FROM channels_stream s WHERE {w}"#), &p).await?))
}

// ------------------------------------------------------------------ writing

/// Clean up a channel body: ids and numbers may arrive as strings, and the UI
/// uses 0 or "" for "none".
fn clean(body: &Value) -> Result<Value, ApiErr> {
    let mut b = body.as_object().cloned().ok_or_else(|| ApiErr::bad("Expected an object"))?;
    for k in ["channel_group_id", "epg_data_id", "stream_profile_id", "logo_id"] {
        if let Some(v) = b.get_mut(k) {
            *v = as_int(v).filter(|i| *i > 0).map(|i| json!(i)).unwrap_or(Value::Null);
        }
    }
    if let Some(v) = b.get_mut("channel_number") {
        *v = match &*v {
            Value::Null => Value::Null,
            Value::String(s) if s.trim().is_empty() => Value::Null,
            x => json!(as_float(x).filter(|n| *n >= 0.0).ok_or_else(|| ApiErr::bad("channel_number must be a number"))?),
        };
    }
    if let Some(v) = b.get_mut("user_level") {
        *v = json!(as_int(v).unwrap_or(0));
    }
    for k in ["is_adult", "is_radio", "hidden_from_output"] {
        if let Some(v) = b.get_mut(k) {
            if !v.is_null() {
                *v = json!(truthy(v));
            }
        }
    }
    Ok(Value::Object(b))
}

/// Groups that hold hand-made channels are linked to the locked "custom" account.
pub async fn mark_custom(c: &mut SqliteConnection, group: i64) -> Result<(), sqlx::Error> {
    exec(
        c,
        "INSERT OR IGNORE INTO channels_channelgroupm3uaccount (channel_group_id, m3u_account_id, enabled)
         SELECT ?, id, 1 FROM m3u_m3uaccount WHERE locked=1 ORDER BY id LIMIT 1",
        &[json!(group)],
    )
    .await?;
    Ok(())
}

async fn write_streams(c: &mut SqliteConnection, id: i64, streams: &[i64]) -> Result<(), sqlx::Error> {
    exec(&mut *c, "DELETE FROM channels_channelstream WHERE channel_id=?", &[json!(id)]).await?;
    for (i, s) in streams.iter().enumerate() {
        exec(
            &mut *c,
            "INSERT OR IGNORE INTO channels_channelstream (channel_id, stream_id, \"order\") SELECT ?, id, ? FROM channels_stream WHERE id=?",
            &[json!(id), json!(i), json!(s)],
        )
        .await?;
    }
    sync_catchup(c, &format!("id={id}")).await
}

/// A channel offers catch-up when one of its streams does.
pub async fn sync_catchup(c: &mut SqliteConnection, cond: &str) -> Result<(), sqlx::Error> {
    exec(
        c,
        &format!(
            "UPDATE channels_channel SET (is_catchup, catchup_days) = (SELECT COALESCE(MAX(s.is_catchup),0), COALESCE(MAX(CASE WHEN s.is_catchup THEN s.catchup_days END),0)
             FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE cs.channel_id=channels_channel.id) WHERE {cond}"
        ),
        &[],
    )
    .await?;
    Ok(())
}

pub async fn set_override(c: &mut SqliteConnection, id: i64, ov: &Value) -> Result<(), ApiErr> {
    if ov.is_null() {
        exec(c, "DELETE FROM channels_channeloverride WHERE channel_id=?", &[json!(id)]).await?;
        return Ok(());
    }
    let mut ov = clean(ov)?;
    if ov.get("name").and_then(Value::as_str).is_some_and(|n| n.trim().is_empty()) {
        ov["name"] = Value::Null;
    }
    let keys: Vec<&str> = OVERRIDES.iter().copied().filter(|k| ov.get(*k).is_some()).collect();
    if keys.is_empty() {
        return Ok(());
    }
    let mut p = vec![json!(id)];
    p.extend(keys.iter().map(|k| ov[*k].clone()));
    let set = keys.iter().map(|k| format!("{k}=excluded.{k}")).collect::<Vec<_>>().join(",");
    exec(
        &mut *c,
        &format!(
            "INSERT INTO channels_channeloverride (channel_id,{}) VALUES (?{}) ON CONFLICT(channel_id) DO UPDATE SET {set}",
            keys.join(","),
            ",?".repeat(keys.len())
        ),
        &p,
    )
    .await?;
    let all_null = OVERRIDES.iter().map(|k| format!("{k} IS NULL")).collect::<Vec<_>>().join(" AND ");
    exec(c, &format!("DELETE FROM channels_channeloverride WHERE channel_id=? AND {all_null}"), &[json!(id)]).await?;
    Ok(())
}

async fn apply(c: &mut SqliteConnection, id: i64, body: &Value) -> Result<(), ApiErr> {
    let cur = row(&mut *c, "SELECT auto_created AS \"b:auto\" FROM channels_channel WHERE id=?", &[json!(id)])
        .await?
        .ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let auto = truthy(&cur["auto"]);
    let b = clean(body)?;
    if let Some(n) = b.get("name") {
        if n.as_str().is_none_or(|s| s.trim().is_empty()) {
            return Err(ApiErr::bad("name may not be blank."));
        }
    }
    update(&mut *c, "channels_channel", id, &b, FIELDS).await?;
    if !auto {
        if let Some(g) = b.get("channel_group_id").and_then(Value::as_i64) {
            mark_custom(&mut *c, g).await?;
        }
    }
    if let Some(s) = b.get("streams").filter(|s| s.is_array()) {
        write_streams(&mut *c, id, &int_list(Some(s))).await?;
    }
    if let Some(ov) = b.get("override") {
        let empty = ov.is_null() || ov.as_object().is_some_and(|o| o.is_empty());
        if !auto && !empty {
            return Err(ApiErr::bad("Cannot set override on a manual channel; overrides only apply to auto-created channels."));
        }
        if auto && (ov.is_null() || !empty) {
            set_override(c, id, ov).await?;
        }
    }
    Ok(())
}

/// Every number in use, including numbers replaced by an override.
async fn used_numbers(c: &mut SqliteConnection) -> Result<HashSet<i64>, sqlx::Error> {
    Ok(ids(
        c,
        "SELECT CAST(channel_number*1000 AS INTEGER) FROM channels_channel WHERE channel_number IS NOT NULL
         UNION SELECT CAST(channel_number*1000 AS INTEGER) FROM channels_channeloverride WHERE channel_number IS NOT NULL",
        &[],
    )
    .await?
    .into_iter()
    .collect())
}

/// Hands out free channel numbers without a query per channel.
pub struct Numbers(HashSet<i64>);
impl Numbers {
    pub async fn load(c: &mut SqliteConnection) -> Result<Self, sqlx::Error> {
        Ok(Numbers(used_numbers(c).await?))
    }
    pub fn highest(&self) -> f64 {
        self.0.iter().max().map(|m| (*m / 1000) as f64).unwrap_or(0.0)
    }
    fn key(n: f64) -> i64 {
        (n * 1000.0).round() as i64
    }
    /// `n` if free, otherwise the next free number after it. Marks it used.
    pub fn take(&mut self, mut n: f64) -> f64 {
        while !self.0.insert(Self::key(n)) {
            n += 1.0;
        }
        n
    }
    pub fn reserve(&mut self, n: f64) {
        self.0.insert(Self::key(n));
    }
    pub fn release(&mut self, n: f64) {
        self.0.remove(&Self::key(n));
    }
}

/// Which profiles a new channel joins: missing or `[0]` means all.
pub async fn join_profiles(c: &mut SqliteConnection, id: i64, sel: Option<&Value>) -> Result<(), ApiErr> {
    let list = match sel {
        None | Some(Value::Null) => None,
        Some(Value::Array(_)) => Some(int_list(sel)).filter(|l| !l.contains(&0)),
        Some(v) => as_int(v).filter(|i| *i != 0).map(|i| vec![i]),
    };
    let cond = match &list {
        None => "1".to_string(),
        Some(l) => {
            let n = int(&mut *c, &format!("SELECT COUNT(*) FROM channels_channelprofile WHERE id IN ({})", in_list(l)), &[]).await?;
            if n as usize != l.iter().collect::<HashSet<_>>().len() {
                return Err(ApiErr::bad("One of the channel profiles does not exist"));
            }
            format!("id IN ({})", in_list(l))
        }
    };
    exec(
        c,
        &format!("INSERT OR IGNORE INTO channels_channelprofile_membership (channel_profile_id, channel_id, enabled) SELECT id, ?, 1 FROM channels_channelprofile WHERE {cond}"),
        &[json!(id)],
    )
    .await?;
    Ok(())
}

async fn default_group(c: &mut SqliteConnection) -> Result<i64, sqlx::Error> {
    group_id(c, "Default Group").await
}

pub async fn group_id(c: &mut SqliteConnection, name: &str) -> Result<i64, sqlx::Error> {
    exec(&mut *c, "INSERT OR IGNORE INTO channels_channelgroup (name) VALUES (?)", &[json!(name)]).await?;
    int(c, "SELECT id FROM channels_channelgroup WHERE name=?", &[json!(name)]).await
}

/// The best guide entry for a tvg-id: active source with the highest priority.
pub async fn epg_for(c: &mut SqliteConnection, tvg_id: &str) -> Result<Option<i64>, sqlx::Error> {
    if tvg_id.trim().is_empty() {
        return Ok(None);
    }
    Ok(ids(
        c,
        "SELECT d.id FROM epg_epgdata d JOIN epg_epgsource s ON s.id=d.epg_source_id
         WHERE d.tvg_id=? COLLATE NOCASE AND s.is_active=1 ORDER BY s.priority DESC, d.id LIMIT 1",
        &[json!(tvg_id.trim())],
    )
    .await?
    .pop())
}

pub async fn logo_for(c: &mut SqliteConnection, name: &str, url: &str) -> Result<Option<i64>, sqlx::Error> {
    let u = url.trim();
    if !(u.starts_with("http://") || u.starts_with("https://")) {
        return Ok(None);
    }
    if let Some(id) = ids(&mut *c, "SELECT id FROM channels_logo WHERE url=? ORDER BY id LIMIT 1", &[json!(u)]).await?.pop() {
        return Ok(Some(id));
    }
    Ok(Some(exec(c, "INSERT INTO channels_logo (name,url) VALUES (?,?)", &[json!(name), json!(u)]).await?.1))
}

pub async fn create(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let mut b = clean(&body.v)?;
    if text(&b, "name").trim().is_empty() {
        return Err(ApiErr::bad("name may not be blank."));
    }
    let mut tx = state.write().await?;
    if b.get("channel_number").is_none_or(Value::is_null) {
        b["channel_number"] = json!(Numbers::load(&mut tx).await?.take(1.0));
    }
    if b.get("channel_group_id").is_none_or(Value::is_null) {
        b["channel_group_id"] = json!(default_group(&mut tx).await?);
    }
    b["uuid"] = json!(uuid::Uuid::new_v4().to_string());
    let mut f = FIELDS.to_vec();
    f.push(("uuid", "uuid"));
    let id = insert(&mut *tx, "channels_channel", &b, &f).await?;
    mark_custom(&mut tx, b["channel_group_id"].as_i64().unwrap_or(0)).await?;
    write_streams(&mut tx, id, &int_list(b.get("streams"))).await?;
    join_profiles(&mut tx, id, b.get("channel_profile_ids")).await?;
    tx.commit().await?;
    created(fetch_one(&state, id).await?)
}

pub async fn edit(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    let mut tx = state.write().await?;
    apply(&mut tx, id, &body.v).await?;
    tx.commit().await?;
    ok(fetch_one(&state, id).await?)
}

pub async fn edit_bulk(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = body.v.as_array().ok_or_else(|| ApiErr::bad("Expected a list of channel updates"))?;
    let mut tx = state.write().await?;
    let (mut done, mut errors) = (Vec::new(), Vec::new());
    for (i, item) in list.iter().enumerate() {
        let Some(id) = item.get("id").and_then(as_int) else {
            errors.push(json!(format!("Item {i}: Channel ID is required")));
            continue;
        };
        match apply(&mut tx, id, item).await {
            Ok(()) => done.push(id),
            Err(e) => errors.push(json!({ "channel_id": id, "error": e.1["error"] })),
        }
    }
    if !errors.is_empty() {
        // Dropping the transaction undoes the partial work.
        return Err(ApiErr(axum::http::StatusCode::BAD_REQUEST, json!({ "errors": errors, "updated_count": 0 })));
    }
    tx.commit().await?;
    ok(json!({ "message": format!("Successfully updated {} channels", done.len()), "channels": fetch(&state, &done).await? }))
}

async fn stop_all(state: &AppState, list: &[i64]) {
    for id in list {
        super::proxy_api::stop_channel_id(state, *id);
    }
}

pub async fn delete(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, q: Qs) -> ApiResult {
    if q.flag("stop_stream") {
        stop_all(&state, &[id]).await;
    }
    if exec(&state.db, "DELETE FROM channels_channel WHERE id=?", &[json!(id)]).await?.0 == 0 {
        return Err(ApiErr::not_found("Channel not found"));
    }
    no_content()
}

pub async fn bulk_delete(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = int_list(body.v.get("channel_ids").or(body.v.get("ids")));
    if body.v.get("stop_stream").is_some_and(truthy) {
        stop_all(&state, &list).await;
    }
    exec(&state.db, &format!("DELETE FROM channels_channel WHERE id IN ({})", in_list(&list)), &[]).await?;
    no_content()
}

/// Set the number the user sees. Auto-created channels keep the provider's
/// number underneath, so a refresh does not undo the change.
async fn set_number(c: &mut SqliteConnection, id: i64, n: f64) -> Result<(), ApiErr> {
    let auto = int(&mut *c, "SELECT auto_created FROM channels_channel WHERE id=?", &[json!(id)]).await? != 0;
    if auto {
        return set_override(c, id, &json!({ "channel_number": n })).await;
    }
    exec(c, "UPDATE channels_channel SET channel_number=? WHERE id=?", &[json!(n), json!(id)]).await?;
    Ok(())
}

pub async fn assign(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let mut n = body.v.get("starting_number").and_then(as_float).unwrap_or(1.0);
    let mut tx = state.write().await?;
    for id in int_list(body.v.get("channel_ids")) {
        if int(&mut *tx, "SELECT COUNT(*) FROM channels_channel WHERE id=?", &[json!(id)]).await? == 1 {
            set_number(&mut tx, id, n).await?;
            n += 1.0;
        }
    }
    tx.commit().await?;
    ok(json!({ "message": "Channels have been auto-assigned!" }))
}

pub async fn reorder(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    let after = body.v.get("insert_after_id").and_then(as_int);
    if after == Some(id) {
        return Err(ApiErr::bad("A channel cannot be placed after itself"));
    }
    let mut tx = state.write().await?;
    if int(&mut *tx, "SELECT COUNT(*) FROM channels_channel WHERE id=?", &[json!(id)]).await? == 0 {
        return Err(ApiErr::not_found("Channel not found"));
    }
    let target = match after {
        None => 1.0,
        Some(a) => {
            let r = row(&mut *tx, "SELECT e_number AS n FROM v_channel WHERE id=?", &[json!(a)]).await?.ok_or_else(|| ApiErr::bad("insert_after_id does not exist"))?;
            as_float(&r["n"]).unwrap_or(0.0).floor() + 1.0
        }
    };
    // Move the block of consecutive numbers starting at the target up by one.
    let rest = rows(&mut *tx, "SELECT id, e_number AS n FROM v_channel WHERE e_number>=? AND id<>? ORDER BY e_number, id", &[json!(target), json!(id)]).await?;
    let mut free = target;
    for r in rest {
        let n = as_float(&r["n"]).unwrap_or(0.0);
        if n >= free + 1.0 {
            break;
        }
        free = n + 1.0;
        set_number(&mut tx, r["id"].as_i64().unwrap_or(0), free).await?;
    }
    set_number(&mut tx, id, target).await?;
    tx.commit().await?;
    ok(json!({ "message": format!("Channel moved to {}", crate::core_logic::format_channel_number(Some(target), "")), "channel": fetch_one(&state, id).await? }))
}

/// Compile a JavaScript-style regular expression and replacement.
pub fn js_regex(find: &str, replace: &str, flags: &str) -> Result<(regex::Regex, String), ApiErr> {
    if find.len() > 512 {
        return Err(ApiErr::bad("The pattern exceeds 512 characters"));
    }
    let re = regex::RegexBuilder::new(find)
        .case_insensitive(flags.contains('i'))
        .size_limit(1 << 20)
        .build()
        .map_err(|e| ApiErr::bad(format!("Invalid regex pattern: {e}")))?;
    Ok((re, js_replacement(replace)))
}

/// `$1` / `$&` / `$<name>` → the `${1}` form this regex engine expects.
fn js_replacement(s: &str) -> String {
    let c: Vec<char> = s.chars().collect();
    let (mut out, mut i) = (String::new(), 0);
    while i < c.len() {
        if c[i] == '$' && i + 1 < c.len() {
            match c[i + 1] {
                '$' => { out += "$$"; i += 2; continue; }
                '&' => { out += "${0}"; i += 2; continue; }
                '<' => {
                    if let Some(end) = c[i..].iter().position(|x| *x == '>') {
                        out += &format!("${{{}}}", c[i + 2..i + end].iter().collect::<String>());
                        i += end + 1;
                        continue;
                    }
                }
                d if d.is_ascii_digit() => {
                    let mut j = i + 1;
                    while j < c.len() && j < i + 3 && c[j].is_ascii_digit() { j += 1; }
                    out += &format!("${{{}}}", c[i + 1..j].iter().collect::<String>());
                    i = j;
                    continue;
                }
                _ => {}
            }
        }
        if c[i] == '$' { out.push('$'); }
        out.push(c[i]);
        i += 1;
    }
    out
}

pub async fn bulk_regex(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = int_list(body.v.get("channel_ids"));
    if list.is_empty() {
        return Err(ApiErr::bad("channel_ids must be a non-empty list"));
    }
    if text(&body.v, "find").trim().is_empty() {
        return Err(ApiErr::bad("find (regex pattern) is required"));
    }
    let (re, rep) = js_regex(text(&body.v, "find"), text(&body.v, "replace"), text(&body.v, "flags"))?;
    let mut tx = state.write().await?;
    let found = rows(&mut *tx, &format!("SELECT id, e_name AS name, auto_created AS auto FROM v_channel WHERE id IN ({})", in_list(&list)), &[]).await?;
    if found.is_empty() {
        return Err(ApiErr::not_found("No matching channels found for provided IDs"));
    }
    let mut n = 0;
    for c in found {
        let old = text(&c, "name").to_string();
        let new = re.replace_all(&old, rep.as_str());
        if new != old && !new.trim().is_empty() {
            let id = c["id"].as_i64().unwrap_or(0);
            if truthy(&c["auto"]) {
                set_override(&mut tx, id, &json!({ "name": new })).await?;
            } else {
                exec(&mut *tx, "UPDATE channels_channel SET name=? WHERE id=?", &[json!(new), json!(id)]).await?;
            }
            n += 1;
        }
    }
    tx.commit().await?;
    ok(json!({ "success": true, "updated_count": n }))
}

// -------------------------------------------------------- channels from streams

/// Create a channel for one stream. `number` must already be reserved.
pub async fn from_stream_row(c: &mut SqliteConnection, s: &Value, name: &str, number: f64, profiles: Option<&Value>) -> Result<i64, ApiErr> {
    let tvg = text(s, "tvg_id");
    let group = match s["channel_group_id"].as_i64() {
        Some(g) => g,
        None => default_group(&mut *c).await?,
    };
    let body = json!({
        "uuid": uuid::Uuid::new_v4().to_string(), "channel_number": number, "name": name, "channel_group_id": group,
        "tvg_id": s["tvg_id"], "tvc_guide_stationid": s["custom_properties"]["tvc-guide-stationid"],
        "epg_data_id": epg_for(&mut *c, tvg).await?, "logo_id": logo_for(&mut *c, name, text(s, "logo_url")).await?,
        "is_adult": s["is_adult"], "is_radio": s["is_radio"],
    });
    let mut f = FIELDS.to_vec();
    f.push(("uuid", "uuid"));
    let id = insert(&mut *c, "channels_channel", &body, &f).await?;
    mark_custom(&mut *c, group).await?;
    write_streams(&mut *c, id, &[s["id"].as_i64().unwrap_or(0)]).await?;
    join_profiles(c, id, profiles).await?;
    Ok(id)
}

pub const STREAM_ROW: &str = "SELECT id, name, tvg_id, logo_url, channel_group_id, stream_chno, is_adult, is_radio, custom_properties AS \"j:custom_properties\" FROM channels_stream";

pub async fn from_stream(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let sid = body.v.get("stream_id").and_then(as_int).ok_or_else(|| ApiErr::bad("Missing stream_id"))?;
    let mut tx = state.write().await?;
    let s = row(&mut *tx, &format!("{STREAM_ROW} WHERE id=?"), &[json!(sid)]).await?.ok_or_else(|| ApiErr::not_found("Stream not found"))?;
    let name = body.v.get("name").and_then(Value::as_str).filter(|n| !n.trim().is_empty()).unwrap_or(text(&s, "name")).to_string();
    let mut nums = Numbers::load(&mut tx).await?;
    let want = match body.v.get("channel_number") {
        None | Some(Value::Null) => as_float(&s["stream_chno"]).unwrap_or(1.0),
        Some(v) => match as_float(v).ok_or_else(|| ApiErr::bad("channel_number must be a number"))? {
            0.0 => 1.0,
            -1.0 => nums.highest() + 1.0,
            n => n,
        },
    };
    let id = from_stream_row(&mut tx, &s, &name, nums.take(want), body.v.get("channel_profile_ids")).await?;
    tx.commit().await?;
    created(fetch_one(&state, id).await?)
}

pub async fn from_stream_bulk(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = int_list(body.v.get("stream_ids"));
    if list.is_empty() {
        return Err(ApiErr::bad("stream_ids is required"));
    }
    let start = body.v.get("starting_channel_number").and_then(as_float);
    let profiles = body.v.get("channel_profile_ids").cloned();
    let task = uuid::Uuid::new_v4().to_string();
    let (n, tid) = (list.len(), task.clone());
    tokio::spawn(async move {
        let event = |status: &str, progress: usize, extra: Value| {
            let mut e = json!({ "task_id": tid, "status": status, "progress": progress, "total": n });
            if let (Some(a), Some(b)) = (e.as_object_mut(), extra.as_object()) {
                a.extend(b.clone());
            }
            state.emit_ws_event("bulk_channel_creation_progress", e);
        };
        event("starting", 0, json!({ "message": "Creating channels" }));
        match bulk_create(&state, &list, start, profiles.as_ref(), &event).await {
            Ok(made) => {
                event("completed", n, json!({ "message": format!("Created {made} channels"), "created_count": made }));
                state.emit_ws_event("channels_created", json!({ "count": made }));
            }
            Err(e) => event("failed", 0, json!({ "message": e.1["error"], "error": e.1["error"] })),
        }
    });
    accepted(json!({ "task_id": task, "message": format!("Bulk channel creation started for {n} streams"), "stream_count": n, "status": "started" }))
}

async fn bulk_create(state: &AppState, list: &[i64], start: Option<f64>, profiles: Option<&Value>, event: &(dyn Fn(&str, usize, Value) + Sync)) -> Result<usize, ApiErr> {
    let mut made = 0;
    for (chunk_no, chunk) in list.chunks(200).enumerate() {
        let mut tx = state.write().await?;
        let mut nums = Numbers::load(&mut tx).await?;
        let mut by_id: HashMap<i64, Value> = rows(&mut *tx, &format!("{STREAM_ROW} WHERE id IN ({})", in_list(chunk)), &[])
            .await?
            .into_iter()
            .map(|s| (s["id"].as_i64().unwrap_or(0), s))
            .collect();
        for id in chunk {
            let Some(s) = by_id.remove(id) else { continue };
            let want = match start {
                None => as_float(&s["stream_chno"]).unwrap_or(1.0),
                Some(x) if x > 0.0 => x,
                Some(x) if x < 0.0 => nums.highest() + 1.0,
                _ => 1.0,
            };
            let name = text(&s, "name").to_string();
            from_stream_row(&mut tx, &s, &name, nums.take(want), profiles).await?;
            made += 1;
        }
        tx.commit().await?;
        event("creating_channels", (chunk_no * 200 + chunk.len()).min(list.len()), json!({ "message": format!("Created {made} channels") }));
    }
    Ok(made)
}

// ------------------------------------------------------------------- guide data

pub async fn set_epg(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, body: Input) -> ApiResult {
    let mut tx = state.write().await?;
    write_epg(&mut tx, id, body.v.get("epg_data_id").and_then(as_int)).await?;
    tx.commit().await?;
    ok(json!({ "message": "EPG data updated", "channel": fetch_one(&state, id).await?, "task_status": "Programs are already loaded" }))
}

pub async fn write_epg(c: &mut SqliteConnection, id: i64, epg: Option<i64>) -> Result<(), ApiErr> {
    let r = row(&mut *c, "SELECT auto_created AS a FROM channels_channel WHERE id=?", &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Channel not found"))?;
    let epg = epg.filter(|e| *e > 0);
    if truthy(&r["a"]) && epg.is_some() {
        return set_override(c, id, &json!({ "epg_data_id": epg })).await;
    }
    exec(&mut *c, "UPDATE channels_channel SET epg_data_id=? WHERE id=?", &[json!(epg), json!(id)]).await?;
    if truthy(&r["a"]) {
        set_override(c, id, &json!({ "epg_data_id": null })).await?;
    }
    Ok(())
}

pub async fn batch_set_epg(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = body.v.get("associations").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut tx = state.write().await?;
    let mut n = 0;
    for a in &list {
        if let Some(id) = a.get("channel_id").and_then(as_int) {
            write_epg(&mut tx, id, a.get("epg_data_id").and_then(as_int)).await?;
            n += 1;
        }
    }
    tx.commit().await?;
    ok(json!({ "success": true, "channels_updated": n, "programs_refreshed": 0 }))
}

async fn copy_from_epg(state: AppState, body: Input, what: &'static str) -> ApiResult {
    let list = int_list(body.v.get("channel_ids"));
    if list.is_empty() {
        return Err(ApiErr::bad("channel_ids is required"));
    }
    let total = list.len();
    let mut tx = state.write().await?;
    let found = rows(
        &mut *tx,
        &format!("SELECT v.id, v.auto_created AS auto, d.name, d.icon_url, d.tvg_id FROM v_channel v JOIN epg_epgdata d ON d.id=v.e_epg_id WHERE v.id IN ({})", in_list(&list)),
        &[],
    )
    .await?;
    let mut n = 0;
    for c in found {
        let id = c["id"].as_i64().unwrap_or(0);
        let (col, val) = match what {
            "logo" => match logo_for(&mut tx, text(&c, "name"), text(&c, "icon_url")).await? {
                Some(l) => ("logo_id", json!(l)),
                None => continue,
            },
            "name" if !text(&c, "name").trim().is_empty() => ("name", c["name"].clone()),
            "tvg_id" if !text(&c, "tvg_id").is_empty() => ("tvg_id", c["tvg_id"].clone()),
            _ => continue,
        };
        if truthy(&c["auto"]) {
            set_override(&mut tx, id, &json!({ col: val })).await?;
        } else {
            exec(&mut *tx, &format!("UPDATE channels_channel SET {col}=? WHERE id=?"), &[val, json!(id)]).await?;
        }
        n += 1;
    }
    tx.commit().await?;
    let event = match what { "logo" => "epg_logo_setting_progress", "name" => "epg_name_setting_progress", _ => "epg_tvg_id_setting_progress" };
    state.emit_ws_event(event, json!({ "status": "completed", "progress": total, "total": total, "updated_count": n, "created_logos_count": 0, "error_count": 0 }));
    ok(json!({ "message": format!("Updated {n} of {total} channels from the guide"), "channel_count": total, "updated_count": n, "task_id": null }))
}
pub async fn logos_from_epg(State(s): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    copy_from_epg(s, b, "logo").await
}
pub async fn names_from_epg(State(s): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    copy_from_epg(s, b, "name").await
}
pub async fn tvg_ids_from_epg(State(s): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    copy_from_epg(s, b, "tvg_id").await
}

pub async fn match_epg(State(state): State<AppState>, _u: AuthUser, body: Input) -> ApiResult {
    let list = Some(int_list(body.v.get("channel_ids"))).filter(|l| !l.is_empty());
    let msg = match &list {
        Some(l) => format!("EPG matching started for {} channels", l.len()),
        None => "EPG matching started for all channels without EPG".into(),
    };
    tokio::spawn(async move { super::epg_match::run(&state, list, false).await });
    accepted(json!({ "message": msg, "success": true }))
}

pub async fn match_one(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    fetch_one(&state, id).await?;
    tokio::spawn(async move { super::epg_match::run(&state, Some(vec![id]), true).await });
    accepted(json!({ "message": "EPG matching started", "accepted": true, "channel_id": id }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn js_regex_replacements() {
        let run = |f: &str, r: &str, fl: &str, s: &str| { let (re, rep) = js_regex(f, r, fl).unwrap(); re.replace_all(s, rep.as_str()).into_owned() };
        assert_eq!(run(r"^(\w+) HD$", "$1x", "", "News HD"), "Newsx");
        assert_eq!(run("hd", "[$&]", "i", "News HD"), "News [HD]");
        assert_eq!(run("(?<a>N)ews", "$<a>o", "", "News"), "No");
        assert_eq!(run("News", "$$5 $", "", "News"), "$5 $");
        assert!(js_regex("(", "", "").is_err());
    }

    #[test]
    fn free_numbers() {
        let mut n = Numbers([1000, 2000, 4500].into());
        assert_eq!(n.take(1.0), 3.0);
        assert_eq!(n.take(1.0), 4.0);
        assert_eq!(n.take(4.5), 5.5);
        assert_eq!(n.highest(), 5.0);
    }
}
