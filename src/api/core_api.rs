//! Settings, stream/output profiles, user agents, notifications, events, logs.

use axum::{
    extract::{Extension, Path, State},
    http::header,
    response::{IntoResponse, Response},
};
use serde_json::{json, Value};
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::gate::ClientIp;
use crate::sqlj::*;
use crate::state::AppState;
use crate::{events, net, settings};

pub async fn version() -> ApiResult {
    ok(json!({ "version": "0.35.1", "timestamp": null, "runtime": "rust", "build": env!("CARGO_PKG_VERSION") }))
}

pub async fn environment(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    // Finds the outgoing address without sending anything.
    let local = std::net::UdpSocket::bind("0.0.0.0:0").and_then(|s| { s.connect("192.0.2.1:9")?; s.local_addr() }).map(|a| a.ip().to_string()).ok();
    ok(json!({
        "authenticated": true, "public_ip": null, "local_ip": local, "country_code": null, "country_name": null, "city": null,
        "ip_lookup_enabled": false, "ip_lookup_env_disabled": true, "ip_lookup_pending": false, "env_mode": "prod", "port": state.port,
        "redis_tls": { "enabled": false }, "postgres_tls": { "enabled": false }, "runtime": "rust"
    }))
}

pub async fn timezones(_u: AuthUser) -> ApiResult {
    let mut all: Vec<&str> = chrono_tz::TZ_VARIANTS.iter().map(|t| t.name()).collect();
    all.sort();
    let mut grouped = serde_json::Map::new();
    for t in &all {
        let g = t.split_once('/').map(|x| x.0).unwrap_or("Other");
        if let Some(l) = grouped.entry(g).or_insert(json!([])).as_array_mut() {
            l.push(json!(t));
        }
    }
    ok(json!({ "timezones": all, "grouped": grouped, "count": all.len() }))
}

// ---------------------------------------------------------------- settings

fn index(key: &str) -> Option<usize> {
    settings::GROUPS.iter().position(|(k, _)| *k == key)
}
async fn setting(state: &AppState, i: usize) -> Value {
    let (k, name) = settings::GROUPS[i];
    json!({ "id": i + 1, "key": k, "name": name, "value": settings::group(state, k).await })
}
pub async fn list_settings(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    let mut out = Vec::new();
    for i in 0..settings::GROUPS.len() {
        // Network rules and sign-in settings are for admins only.
        if u.is_admin() || !matches!(settings::GROUPS[i].0, "network_access" | "reverse_proxy_auth") {
            out.push(setting(&state, i).await);
        }
    }
    ok(json!(out))
}
/// The UI addresses a setting by number; the name works as well.
fn find(id: &str) -> Result<usize, ApiErr> {
    id.parse::<usize>().ok().and_then(|n| n.checked_sub(1)).filter(|i| *i < settings::GROUPS.len()).or_else(|| index(id)).ok_or_else(|| ApiErr::not_found("Setting not found"))
}
pub async fn get_setting(State(state): State<AppState>, u: AuthUser, Path(id): Path<String>) -> ApiResult {
    let i = find(&id)?;
    if !u.is_admin() && matches!(settings::GROUPS[i].0, "network_access" | "reverse_proxy_auth") {
        return Err(ApiErr::not_found("Setting not found"));
    }
    ok(setting(&state, i).await)
}

/// Lists of networks that could not be read, by category.
fn bad_networks(v: &Value) -> Vec<String> {
    v.as_object()
        .into_iter()
        .flatten()
        .flat_map(|(_, l)| {
            let l: Vec<String> = match l {
                Value::String(s) => s.split(',').map(|x| x.trim().to_string()).collect(),
                Value::Array(a) => a.iter().filter_map(|x| x.as_str()).map(str::to_string).collect(),
                _ => vec![],
            };
            l.into_iter().filter(|s| !s.is_empty() && net::parse_cidr_list(s).is_empty())
        })
        .collect()
}

async fn store(state: &AppState, i: usize, v: &Value) -> ApiResult {
    let key = settings::GROUPS[i].0;
    let v = v.get("value").cloned().ok_or_else(|| ApiErr::bad("value is required"))?;
    let v = match &v {
        Value::String(s) => serde_json::from_str(s).unwrap_or(v),
        _ => v,
    };
    if !v.is_object() {
        return Err(ApiErr::bad("The value must be an object"));
    }
    let mut new = settings::group(state, key).await;
    match key {
        "network_access" => {
            let bad = bad_networks(&v);
            if !bad.is_empty() {
                return Err(ApiErr::bad(format!("Not a valid network: {}", bad.join(", "))));
            }
            new = v;
        }
        _ => {
            if let (Some(n), Some(v)) = (new.as_object_mut(), v.as_object()) {
                n.extend(v.clone());
            }
        }
    }
    if key == "stream_settings" {
        let h = new["m3u_hash_key"].as_str().unwrap_or("");
        crate::core_logic::parse_m3u_hash_keys(Some(h), true).map_err(ApiErr::bad)?;
    }
    if key == "system_settings" && new["time_zone"].as_str().is_none_or(|t| t.parse::<chrono_tz::Tz>().is_err()) {
        return Err(ApiErr::bad("Unknown time zone"));
    }
    settings::save(state, key, &new).await?;
    ok(setting(state, i).await)
}
pub async fn edit_setting(State(state): State<AppState>, _u: AuthUser, Path(id): Path<String>, b: Input) -> ApiResult {
    store(&state, find(&id)?, &b.v).await
}
pub async fn create_setting(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let i = index(text(&b.v, "key")).ok_or_else(|| ApiErr::bad("Unknown setting"))?;
    store(&state, i, &b.v).await
}
/// Tells which networks of a planned rule would not include the caller.
pub async fn check_setting(State(_s): State<AppState>, Extension(ip): Extension<ClientIp>, _u: AuthUser, b: Input) -> ApiResult {
    if text(&b.v, "key") != "network_access" {
        return ok(json!({}));
    }
    let v = b.v.get("value").cloned().unwrap_or(json!({}));
    let v = v.as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(v);
    let bad = bad_networks(&v);
    if !bad.is_empty() {
        return ok(json!({ "error": true, "message": "Invalid CIDR(s)", "data": bad.join(", ") }));
    }
    let mut out = json!({ "client_ip": ip.0.to_string() });
    for (k, l) in v.as_object().into_iter().flatten() {
        let l = l.as_str().map(str::to_string).unwrap_or_default();
        let nets = net::parse_cidr_list(&l);
        out[k] = if nets.is_empty() || net::ip_in(ip.0, &nets) { json!([]) } else { json!(nets.iter().map(|n| n.to_string()).collect::<Vec<_>>()) };
    }
    ok(out)
}

// -------------------------------------------- profiles and user agents

struct Table {
    name: &'static str,
    select: &'static str,
    fields: &'static [(&'static str, &'static str)],
    locked: bool,
    what: &'static str,
}
const STREAM: Table = Table {
    name: "core_streamprofile",
    select: r#"SELECT id, name, command, parameters, is_active AS "b:is_active", user_agent_id AS user_agent, locked AS "b:locked" FROM core_streamprofile"#,
    fields: &[("name", "name"), ("command", "command"), ("parameters", "parameters"), ("is_active", "is_active"), ("user_agent", "user_agent_id")],
    locked: true,
    what: "Profile",
};
const OUTPUT: Table = Table {
    name: "core_outputprofile",
    select: r#"SELECT id, name, command, parameters, is_active AS "b:is_active", locked AS "b:locked" FROM core_outputprofile"#,
    fields: &[("name", "name"), ("command", "command"), ("parameters", "parameters"), ("is_active", "is_active")],
    locked: true,
    what: "Profile",
};
const AGENT: Table = Table {
    name: "core_useragent",
    select: r#"SELECT id, name, user_agent, description, is_active AS "b:is_active", created_at AS "t:created_at", updated_at AS "t:updated_at" FROM core_useragent"#,
    fields: &[("name", "name"), ("user_agent", "user_agent"), ("description", "description"), ("is_active", "is_active")],
    locked: false,
    what: "User agent",
};

/// Programs a profile may run. Anything else could be abused to run commands.
const COMMANDS: &[&str] = &["ffmpeg", "streamlink", "cvlc", "vlc", "yt-dlp"];

impl Table {
    async fn all(&self, s: &AppState) -> ApiResult {
        ok(json!(rows(&s.db, &format!("{} ORDER BY id", self.select), &[]).await?))
    }
    async fn one(&self, s: &AppState, id: i64) -> Result<Value, ApiErr> {
        row(&s.db, &format!("{} WHERE id=?", self.select), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found(&format!("{} not found", self.what)))
    }
    fn check(&self, v: &Value, new: bool) -> Result<Value, ApiErr> {
        let mut v = v.clone();
        if (new || v.get("name").is_some()) && text(&v, "name").trim().is_empty() {
            return Err(ApiErr::bad("name may not be blank."));
        }
        if let Some(a) = v.get_mut("is_active") {
            *a = json!(truthy(a));
        }
        for k in ["command", "parameters", "description", "user_agent"] {
            if v.get(k).is_some_and(Value::is_null) && k != "user_agent" {
                v[k] = json!("");
            }
        }
        if self.name == "core_streamprofile" {
            if let Some(x) = v.get("user_agent").cloned() {
                v["user_agent"] = json!(as_int(&x));
            }
        } else if self.name == "core_useragent" && new && text(&v, "user_agent").trim().is_empty() {
            return Err(ApiErr::bad("user_agent may not be blank."));
        }
        let cmd = text(&v, "command").trim();
        if self.locked && !cmd.is_empty() && !COMMANDS.contains(&cmd) {
            return Err(ApiErr::bad(format!("The command must be one of: {}", COMMANDS.join(", "))));
        }
        Ok(v)
    }
    async fn add(&self, s: &AppState, b: &Value) -> ApiResult {
        let id = insert(&s.db, self.name, &self.check(b, true)?, self.fields).await?;
        created(self.one(s, id).await?)
    }
    async fn edit(&self, s: &AppState, id: i64, b: &Value) -> ApiResult {
        let old = self.one(s, id).await?;
        let mut v = self.check(b, false)?;
        if truthy(&old["locked"]) {
            // Built-in profiles can be switched off or get another user agent.
            if let Some(o) = v.as_object_mut() {
                o.retain(|k, _| k == "is_active" || k == "user_agent");
            }
        }
        update(&s.db, self.name, id, &v, self.fields).await?;
        if self.name == "core_useragent" {
            exec(&s.db, "UPDATE core_useragent SET updated_at=? WHERE id=?", &[json!(now_db()), json!(id)]).await?;
        }
        ok(self.one(s, id).await?)
    }
    async fn remove(&self, s: &AppState, id: i64) -> ApiResult {
        if truthy(&self.one(s, id).await?["locked"]) {
            return Err(ApiErr::bad("Built-in profiles cannot be deleted"));
        }
        exec(&s.db, &format!("DELETE FROM {} WHERE id=?", self.name), &[json!(id)]).await?;
        no_content()
    }
}

macro_rules! crud {
    ($t:ident, $list:ident, $get:ident, $add:ident, $edit:ident, $del:ident) => {
        pub async fn $list(State(s): State<AppState>, _u: AuthUser) -> ApiResult { $t.all(&s).await }
        pub async fn $get(State(s): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult { ok($t.one(&s, id).await?) }
        pub async fn $add(State(s): State<AppState>, _u: AuthUser, b: Input) -> ApiResult { $t.add(&s, &b.v).await }
        pub async fn $edit(State(s): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult { $t.edit(&s, id, &b.v).await }
        pub async fn $del(State(s): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult { $t.remove(&s, id).await }
    };
}
crud!(STREAM, list_stream_profiles, get_stream_profile, add_stream_profile, edit_stream_profile, delete_stream_profile);
crud!(OUTPUT, list_output_profiles, get_output_profile, add_output_profile, edit_output_profile, delete_output_profile);
crud!(AGENT, list_agents, get_agent, add_agent, edit_agent, delete_agent);

// ----------------------------------------------------------- notifications

fn visible(u: &AuthUser) -> String {
    format!("n.dismissed=0 {}", if u.is_admin() { "" } else { "AND n.admin_only=0" })
}
const DISMISSED: &str = "EXISTS (SELECT 1 FROM core_notificationdismissal d WHERE d.notification_id=n.id AND d.user_id=?)";
async fn unread(state: &AppState, u: &AuthUser) -> Result<i64, ApiErr> {
    Ok(int(&state.db, &format!("SELECT COUNT(*) FROM core_systemnotification n WHERE {} AND NOT {DISMISSED}", visible(u)), &[json!(u.id)]).await?)
}
pub async fn notifications(State(state): State<AppState>, u: AuthUser, q: Qs) -> ApiResult {
    let mut l = rows(
        &state.db,
        &format!(
            r#"SELECT n.id, COALESCE(n.notification_key,'n'||n.id) AS notification_key, n.level AS notification_type, 'normal' AS priority, n.title, n.message, n.action_data AS "j:action_data",
             1 AS "b:is_active", n.admin_only AS "b:admin_only", NULL AS expires_at, n.created_at AS "t:created_at", {DISMISSED} AS "b:is_dismissed", 'system' AS source
             FROM core_systemnotification n WHERE {} ORDER BY n.id DESC LIMIT 200"#,
            visible(&u)
        ),
        &[json!(u.id)],
    )
    .await?;
    if !q.flag("include_dismissed") {
        l.retain(|n| n["is_dismissed"] == false);
    }
    ok(json!({ "count": l.len(), "notifications": l, "unread_count": unread(&state, &u).await? }))
}
pub async fn notification_count(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    ok(json!({ "unread_count": unread(&state, &u).await? }))
}
pub async fn dismiss(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let n = row(&state.db, &format!("SELECT COALESCE(n.notification_key,'n'||n.id) AS k FROM core_systemnotification n WHERE n.id=? AND {}", visible(&u)), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Notification not found"))?;
    exec(&state.db, "INSERT OR IGNORE INTO core_notificationdismissal (user_id, notification_id, action_taken) VALUES (?,?,?)", &[json!(u.id), json!(id), json!(b.v["action_taken"].as_str())]).await?;
    state.emit_ws_event("notification_dismissed", json!({ "notification_key": n["k"], "user_id": u.id }));
    ok(json!({ "success": true, "message": "Notification dismissed", "notification_key": n["k"] }))
}
pub async fn dismiss_all(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    let n = exec(&state.db, &format!("INSERT OR IGNORE INTO core_notificationdismissal (user_id, notification_id) SELECT ?, n.id FROM core_systemnotification n WHERE {}", visible(&u)), &[json!(u.id)]).await?.0;
    state.emit_ws_event("notifications_cleared", json!({ "user_id": u.id }));
    ok(json!({ "success": true, "dismissed_count": n }))
}

pub async fn system_events(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (limit, offset) = (q.int("limit").unwrap_or(100).clamp(1, 1000), q.int("offset").unwrap_or(0).max(0));
    let (w, p) = match q.s("event_type") { Some(t) => ("event_type=?", vec![json!(t)]), None => ("1", vec![]) };
    let mut l = rows(
        &state.db,
        &format!(r#"SELECT id, event_type, created_at AS "t:timestamp", channel_uuid AS channel_id, channel_name, metadata AS "j:details" FROM core_systemevent WHERE {w} ORDER BY id DESC LIMIT {limit} OFFSET {offset}"#),
        &p,
    )
    .await?;
    for e in &mut l {
        e["event_type_display"] = json!(events::label(text(e, "event_type")));
    }
    let total = int(&state.db, &format!("SELECT COUNT(*) FROM core_systemevent WHERE {w}"), &p).await?;
    ok(json!({ "count": l.len(), "events": l, "total": total, "offset": offset, "limit": limit }))
}

pub async fn rehash(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let Some(busy) = state.begin("rehash") else { return Err(ApiErr::bad("A rehash is already running")) };
    let s = state.clone();
    tokio::spawn(async move {
        let _busy = busy;
        s.emit_ws_event("stream_rehash", json!({ "action": "starting", "progress": 0 }));
        match super::streams_api::rehash(&s).await {
            Ok((total, merged)) => s.emit_ws_event("stream_rehash", json!({ "action": "completed", "progress": 100, "total_processed": total, "duplicates_merged": merged, "final_count": total - merged, "message": format!("Rehashed {total} streams, merged {merged} duplicates") })),
            Err(e) => s.emit_ws_event("stream_rehash", json!({ "action": "completed", "progress": 100, "total_processed": 0, "duplicates_merged": 0, "final_count": 0, "message": format!("Rehash failed: {}", e.1["error"].as_str().unwrap_or("error")) })),
        }
    });
    ok(json!({ "success": true, "message": "Stream rehashing started", "task_id": "rehash" }))
}

// -------------------------------------------------------------------- logs

fn log_path(state: &AppState, name: &str) -> Result<PathBuf, ApiErr> {
    let ok = name.starts_with("dispatcharr") && !name.contains("..") && name.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
    let p = state.data_dir.join("logs").join(name);
    if ok && p.is_file() { Ok(p) } else { Err(ApiErr::not_found("Log file not found")) }
}
pub async fn log_files(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let mut l: Vec<(std::time::SystemTime, Value)> = std::fs::read_dir(state.data_dir.join("logs"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            log_path(&state, &name).ok()?;
            let m = e.metadata().ok()?;
            let t = m.modified().ok()?;
            Some((t, json!({ "name": name, "size": m.len(), "modified": iso(t.into()) })))
        })
        .collect();
    l.sort_by(|a, b| b.0.cmp(&a.0));
    ok(json!({ "files": l.into_iter().map(|x| x.1).collect::<Vec<_>>(), "collector_running": true }))
}

const VIEW_MAX: u64 = 8 << 20;

/// The whole tail, or only what was added since `cursor` ("<inode>-<offset>").
pub async fn log_file(State(state): State<AppState>, _u: AuthUser, Path(name): Path<String>, q: Qs) -> ApiResult {
    let p = log_path(&state, &name)?;
    let cursor = q.s("cursor").unwrap_or("").to_string();
    let v = tokio::task::spawn_blocking(move || -> std::io::Result<Value> {
        use std::os::unix::fs::MetadataExt;
        let mut f = std::fs::File::open(p)?;
        let m = f.metadata()?;
        let (mut start, mut reset) = (0, true);
        if let Some((ino, at)) = cursor.split_once('-').and_then(|(a, b)| Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?))) {
            if ino == m.ino() && at <= m.len() {
                (start, reset) = (at, false);
            }
        }
        let cut = m.len() - start > VIEW_MAX;
        if cut {
            (start, reset) = (m.len() - VIEW_MAX, true);
        }
        f.seek(SeekFrom::Start(start))?;
        let mut b = Vec::new();
        f.take(m.len() - start).read_to_end(&mut b)?;
        if cut {
            let n = b.iter().position(|c| *c == b'\n').map(|n| n + 1).unwrap_or(0);
            b.drain(..n);
            start += n as u64;
        }
        b.truncate(b.iter().rposition(|c| *c == b'\n').map(|n| n + 1).unwrap_or(0));
        Ok(json!({ "content": String::from_utf8_lossy(&b), "cursor": format!("{}-{}", m.ino(), start + b.len() as u64), "reset": reset, "truncated": cut }))
    })
    .await
    .ok()
    .and_then(Result::ok)
    .ok_or_else(|| ApiErr::not_found("Log file not found"))?;
    ok(v)
}
pub async fn log_download(State(state): State<AppState>, _u: AuthUser, Path(name): Path<String>) -> Result<Response, ApiErr> {
    let b = tokio::fs::read(log_path(&state, &name)?).await.map_err(|_| ApiErr::not_found("Log file not found"))?;
    Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8".to_string()), (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\""))], b).into_response())
}
