//! Backups, webhooks and scripts ("Connect"), and the plugin placeholder.

use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::input::{Input, Qs};
use crate::auth::AuthUser;
use crate::sqlj::*;
use crate::state::AppState;
use crate::events;

// ----------------------------------------------------------------- backups

pub async fn list_backups(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let mut l: Vec<(std::time::SystemTime, Value)> = std::fs::read_dir(state.data_dir.join("backups"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let m = e.metadata().ok().filter(|m| m.is_file())?;
            let (t, n) = (m.modified().ok()?, e.file_name().to_string_lossy().into_owned());
            valid_backup_name(&n).then(|| (t, json!({ "name": n, "filename": n, "size": m.len(), "created": iso(t.into()) })))
        })
        .collect();
    l.sort_by(|a, b| b.0.cmp(&a.0));
    ok(json!(l.into_iter().map(|x| x.1).collect::<Vec<_>>()))
}

/// Accept only plain file names inside the backups directory.
pub fn valid_backup_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 200
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Write a consistent snapshot of the database into the backups folder.
pub async fn backup_now(state: &AppState) -> Result<(String, u64), String> {
    let dir = state.data_dir.join("backups");
    let msg = |e: &dyn std::fmt::Display| format!("The backup failed: {e}");
    tokio::fs::create_dir_all(&dir).await.map_err(|e| msg(&e))?;
    let name = format!("dispatcharr_backup_{}.db", chrono::Utc::now().format("%Y%m%d_%H%M%S"));
    let path = dir.join(&name);
    exec(&state.db, "VACUUM INTO ?", &[json!(path.to_string_lossy())]).await.map_err(|e| msg(&e))?;
    let size = tokio::fs::metadata(&path).await.map_err(|e| msg(&e))?.len();
    Ok((name, size))
}

/// Remove the oldest automatic snapshots, keeping `keep` of them.
pub async fn prune_backups(state: &AppState, keep: usize) {
    let mut l: Vec<_> = std::fs::read_dir(state.data_dir.join("backups")).into_iter().flatten().flatten().map(|e| e.path()).filter(|p| p.file_name().is_some_and(|n| { let n = n.to_string_lossy(); n.starts_with("dispatcharr_backup_") && n.ends_with(".db") })).collect();
    l.sort();
    for p in l.iter().rev().skip(keep.max(1)) {
        let _ = tokio::fs::remove_file(p).await;
    }
}

fn task(state: &AppState) -> (String, String) {
    if state.tasks.len() > 100 {
        state.tasks.clear();
    }
    let (id, token) = (uuid::Uuid::new_v4().to_string(), format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple()));
    state.tasks.insert(id.clone(), (token.clone(), json!({ "state": "pending" })));
    (id, token)
}

pub async fn create_backup(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let (id, token) = task(&state);
    let (s, i) = (state.clone(), id.clone());
    tokio::spawn(async move {
        let v = match backup_now(&s).await {
            Ok((name, size)) => json!({ "state": "completed", "result": { "status": "completed", "filename": name, "size": size } }),
            Err(e) => json!({ "state": "failed", "error": e }),
        };
        if let Some(mut t) = s.tasks.get_mut(&i) {
            t.1 = v;
        }
    });
    accepted(json!({ "detail": "Backup started", "task_id": id, "task_token": token }))
}

/// Reachable without a login, because a restore can end the session; the
/// random token from the start of the task is needed instead.
pub async fn backup_status(State(state): State<AppState>, Path(id): Path<String>, q: Qs) -> ApiResult {
    let t = state.tasks.get(&id).map(|t| t.clone()).ok_or_else(|| ApiErr::not_found("Task not found"))?;
    if !crate::auth::constant_time_eq(t.0.as_bytes(), q.s("token").unwrap_or("").as_bytes()) {
        return Err(ApiErr(StatusCode::UNAUTHORIZED, json!({ "detail": "Invalid token" })));
    }
    ok(t.1)
}

pub async fn upload_backup(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let (name, data) = b.file.ok_or_else(|| ApiErr::bad("No file uploaded"))?;
    if !data.starts_with(b"SQLite format 3\0") {
        return Err(ApiErr::bad(NOT_OURS));
    }
    let name = if valid_backup_name(&name) && name.ends_with(".db") { name } else { format!("uploaded_{}.db", chrono::Utc::now().format("%Y%m%d_%H%M%S")) };
    let dir = state.data_dir.join("backups");
    let e = |e: std::io::Error| ApiErr::bad(format!("Could not save the file: {e}"));
    tokio::fs::create_dir_all(&dir).await.map_err(e)?;
    let mut path = dir.join(&name);
    if path.exists() {
        path = dir.join(format!("{}_{name}", chrono::Utc::now().format("%H%M%S")));
    }
    tokio::fs::write(&path, &data).await.map_err(e)?;
    created(json!({ "detail": "Backup uploaded", "filename": path.file_name().map(|f| f.to_string_lossy().into_owned()) }))
}

#[derive(Deserialize)]
pub struct DownloadQuery {
    pub token: Option<String>,
}

/// Download a backup. Requires the one-time token from `download-token/`
/// (what the web UI uses), or an admin API key / access token.
pub async fn download_backup(
    State(state): State<AppState>,
    Path(filename): Path<String>,
    Query(q): Query<DownloadQuery>,
    headers: axum::http::HeaderMap,
) -> impl IntoResponse {
    if !valid_backup_name(&filename) {
        return (StatusCode::BAD_REQUEST, "Invalid filename").into_response();
    }
    let token_ok = q
        .token
        .as_deref()
        .and_then(|t| state.download_tokens.remove(t))
        .map(|(_, (fname, expires))| fname == filename && std::time::Instant::now() < expires)
        .unwrap_or(false);
    if !token_ok {
        let (mut parts, _) = axum::http::Request::new(()).into_parts();
        parts.headers = headers;
        match crate::auth::authenticate_parts(&parts, &state).await {
            Some(u) if u.is_admin() => {}
            _ => return (StatusCode::UNAUTHORIZED, "Invalid or expired download token").into_response(),
        }
    }
    let path = state.data_dir.join("backups").join(&filename);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{filename}\"")),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "Backup not found").into_response(),
    }
}

fn existing(state: &AppState, name: &str) -> Result<std::path::PathBuf, ApiErr> {
    let p = state.data_dir.join("backups").join(name);
    if valid_backup_name(name) && p.is_file() { Ok(p) } else { Err(ApiErr::not_found("Backup not found")) }
}
pub async fn delete_backup(State(state): State<AppState>, _u: AuthUser, Path(name): Path<String>) -> ApiResult {
    tokio::fs::remove_file(existing(&state, &name)?).await.map_err(|e| ApiErr::bad(format!("Could not delete the backup: {e}")))?;
    no_content()
}

const NOT_OURS: &str = "Only .db backups made by this server can be restored. Convert a .zip from the original Dispatcharr with scripts/migrate_pg_to_sqlite.py.";

/// Prepare a restore. The database is swapped at the next start, before it is
/// opened; the server then restarts itself (the container restarts it).
pub async fn restore_backup(State(state): State<AppState>, _u: AuthUser, Path(name): Path<String>) -> ApiResult {
    let src = existing(&state, &name)?;
    // Open it read-only to be sure it is a database of ours.
    let opt = sqlx::sqlite::SqliteConnectOptions::new().filename(&src).read_only(true).immutable(true);
    let valid = match sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect_with(opt).await {
        Ok(db) => int(&db, "SELECT COUNT(*) FROM accounts_user", &[]).await.unwrap_or(0) > 0,
        Err(_) => false,
    };
    if !valid {
        return Err(ApiErr::bad(NOT_OURS));
    }
    tokio::fs::copy(&src, state.data_dir.join(crate::db::PENDING_RESTORE)).await.map_err(|e| ApiErr::bad(format!("Could not prepare the restore: {e}")))?;
    let (id, token) = task(&state);
    if let Some(mut t) = state.tasks.get_mut(&id) {
        t.1 = json!({ "state": "completed", "result": { "status": "completed", "filename": name, "message": "The server is restarting with the restored data" } });
    }
    tracing::warn!("restore of {name} requested; restarting");
    tokio::spawn(async {
        // Leave the UI time to read the result.
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        std::process::exit(0);
    });
    accepted(json!({ "detail": "Restore started; the server restarts in a few seconds", "task_id": id, "task_token": token }))
}

pub async fn schedule(state: &AppState) -> Value {
    let v = row(&state.db, r#"SELECT enabled AS "b:enabled", cron, retain_count FROM backups_schedule WHERE id=1"#, &[]).await.ok().flatten().unwrap_or(json!({ "enabled": false, "cron": "0 3 * * *", "retain_count": 7 }));
    let c = text(&v, "cron").to_string();
    let f: Vec<&str> = c.split_whitespace().collect();
    // The simple view of the UI edits a time and weekday; cron is stored.
    let simple = f.len() == 5 && f[0].parse::<u8>().is_ok() && f[1].parse::<u8>().is_ok() && f[2] == "*" && f[3] == "*" && (f[4] == "*" || f[4].parse::<u8>().is_ok());
    let (time, day) = if simple { (format!("{:0>2}:{:0>2}", f[1], f[0]), f[4].parse::<i64>().ok()) } else { ("03:00".into(), None) };
    json!({ "enabled": v["enabled"], "frequency": if day.is_some() { "weekly" } else { "daily" }, "time": time, "day_of_week": day.unwrap_or(0), "retention_count": v["retain_count"], "retain_count": v["retain_count"],
            "cron_expression": if simple { "" } else { c.as_str() }, "cron": c })
}
pub async fn get_schedule(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(schedule(&state).await)
}
pub async fn put_schedule(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let mut v = schedule(&state).await;
    if let (Some(o), Some(n)) = (v.as_object_mut(), b.v.as_object()) {
        o.extend(n.clone());
    }
    let cron = if !text(&b.v, "cron_expression").trim().is_empty() {
        text(&b.v, "cron_expression").trim().to_string()
    } else if b.v.get("time").is_some() || b.v.get("frequency").is_some() {
        let (h, m) = text(&v, "time").split_once(':').and_then(|(h, m)| Some((h.parse::<u32>().ok()?, m.get(..2)?.parse::<u32>().ok()?))).ok_or_else(|| ApiErr::bad("The time must look like 03:00"))?;
        format!("{m} {h} * * {}", if v["frequency"] == "weekly" { as_int(&v["day_of_week"]).unwrap_or(0).to_string() } else { "*".into() })
    } else {
        text(&v, "cron").trim().to_string()
    };
    if !crate::schedule::valid_cron(&cron) {
        return Err(ApiErr::bad("Invalid schedule"));
    }
    let keep = b.v.get("retention_count").or(b.v.get("retain_count")).and_then(as_int).or(v["retain_count"].as_i64()).unwrap_or(7).max(0);
    exec(
        &state.db,
        "INSERT INTO backups_schedule (id, enabled, cron, retain_count) VALUES (1,?,?,?) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled, cron=excluded.cron, retain_count=excluded.retain_count",
        &[json!(truthy(&v["enabled"])), json!(cron), json!(keep)],
    )
    .await?;
    ok(schedule(&state).await)
}

/// A one-time token, valid for a minute, for downloading one backup.
pub async fn download_token(State(state): State<AppState>, _u: AuthUser, Path(name): Path<String>) -> ApiResult {
    existing(&state, &name)?;
    let now = std::time::Instant::now();
    state.download_tokens.retain(|_, v| v.1 > now);
    let token = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    state.download_tokens.insert(token.clone(), (name.clone(), now + std::time::Duration::from_secs(60)));
    ok(json!({ "token": token, "filename": name }))
}

// ----------------------------------------------------------------- connect

const SUB: &str = r#"SELECT id, event_type AS event, is_active AS "b:enabled", payload_template, integration_id AS integration FROM connect_eventsubscription"#;

async fn integrations(state: &AppState, cond: &str) -> Result<Vec<Value>, ApiErr> {
    let mut l = rows(&state.db, &format!(r#"SELECT id, name, integration_type AS type, config AS "j:config", url, is_active AS "b:enabled", created_at AS "t:created_at" FROM connect_integration WHERE {cond} ORDER BY id"#), &[]).await?;
    let subs = rows(&state.db, &format!("{SUB} ORDER BY id"), &[]).await?;
    for i in &mut l {
        let url = i["url"].take();
        if let Some(o) = i.as_object_mut() {
            o.remove("url");
        }
        if !i["config"].is_object() {
            i["config"] = json!({});
        }
        if i["type"] == "webhook" && text(&i["config"], "url").is_empty() {
            i["config"]["url"] = url;
        }
        i["subscriptions"] = json!(subs.iter().filter(|s| s["integration"] == i["id"]).collect::<Vec<_>>());
    }
    Ok(l)
}
async fn integration(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    integrations(state, &format!("id={id}")).await?.pop().ok_or_else(|| ApiErr::not_found("Integration not found"))
}
fn clean(v: &Value) -> Result<Value, ApiErr> {
    let kind = v.get("type").and_then(Value::as_str);
    if kind.is_some_and(|k| !matches!(k, "webhook" | "script")) {
        return Err(ApiErr::bad("The type must be webhook or script"));
    }
    if v.get("name").is_some_and(|n| n.as_str().is_none_or(|s| s.trim().is_empty())) {
        return Err(ApiErr::bad("name may not be blank."));
    }
    let mut v = v.clone();
    if let Some(e) = v.get("enabled") {
        v["enabled"] = json!(truthy(e));
    }
    if v.get("config").is_some_and(|c| !c.is_object()) {
        return Err(ApiErr::bad("config must be an object"));
    }
    let u = text(&v["config"], "url").to_string();
    if kind == Some("webhook") && !(u.starts_with("http://") || u.starts_with("https://")) {
        return Err(ApiErr::bad("The webhook URL must start with http:// or https://"));
    }
    if v.get("config").is_some() {
        v["url"] = json!(u);
    }
    Ok(v)
}
const FIELDS: &[(&str, &str)] = &[("name", "name"), ("type", "integration_type"), ("config", "config"), ("url", "url"), ("enabled", "is_active")];

pub async fn list_integrations(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(integrations(&state, "1").await?))
}
pub async fn get_integration(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(integration(&state, id).await?)
}
pub async fn create_integration(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let mut v = clean(&b.v)?;
    if v.get("type").is_none() {
        return Err(ApiErr::bad("type is required"));
    }
    if v.get("config").is_none() {
        v["config"] = json!({});
    }
    let id = insert(&state.db, "connect_integration", &v, FIELDS).await?;
    created(integration(&state, id).await?)
}
pub async fn edit_integration(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    integration(&state, id).await?;
    update(&state.db, "connect_integration", id, &clean(&b.v)?, FIELDS).await?;
    ok(integration(&state, id).await?)
}
pub async fn delete_integration(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    exec(&state.db, "DELETE FROM connect_integration WHERE id=?", &[json!(id)]).await?;
    no_content()
}
/// Send a sample event now and report what happened.
pub async fn test_integration(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let mut i = integration(&state, id).await?;
    i["integration_id"] = json!(id);
    i["secret"] = row(&state.db, "SELECT secret FROM connect_integration WHERE id=?", &[json!(id)]).await?.map(|r| r["secret"].clone()).unwrap_or(Value::Null);
    let p = json!({ "event": "test", "event_name": "Test", "timestamp": iso(chrono::Utc::now()), "channel_name": "Test channel", "message": "This is a test from Dispatcharr" });
    match events::deliver(&state, &i, "test", &p).await {
        Ok(v) => ok(json!({ "success": true, "result": v })),
        Err(e) => Err(ApiErr(StatusCode::BAD_REQUEST, json!({ "success": false, "error": e, "detail": e }))),
    }
}

pub async fn list_subscriptions(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(json!(rows(&state.db, &format!("{SUB} ORDER BY id"), &[]).await?))
}
pub async fn integration_subscriptions(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(json!(rows(&state.db, &format!("{SUB} WHERE integration_id=? ORDER BY id"), &[json!(id)]).await?))
}
fn known(e: &str) -> Result<&str, ApiErr> {
    if events::EVENTS.iter().any(|(k, _)| *k == e) { Ok(e) } else { Err(ApiErr::bad(format!("Unknown event: {e}"))) }
}
async fn put_sub(db: &mut sqlx::SqliteConnection, id: i64, s: &Value) -> Result<i64, ApiErr> {
    let e = known(text(s, "event"))?;
    exec(&mut *db, "DELETE FROM connect_eventsubscription WHERE integration_id=? AND event_type=?", &[json!(id), json!(e)]).await?;
    Ok(exec(db, "INSERT INTO connect_eventsubscription (integration_id, event_type, is_active, payload_template) VALUES (?,?,?,?)", &[json!(id), json!(e), json!(s.get("enabled").is_none_or(truthy)), json!(s["payload_template"].as_str())]).await?.1)
}
pub async fn create_subscription(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let i = b.v.get("integration").and_then(as_int).ok_or_else(|| ApiErr::bad("integration is required"))?;
    let mut tx = state.write().await?;
    let id = put_sub(&mut tx, i, &b.v).await?;
    tx.commit().await?;
    created(row(&state.db, &format!("{SUB} WHERE id=?"), &[json!(id)]).await?.unwrap_or(Value::Null))
}
pub async fn set_subscriptions(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    let l = b.v.as_array().or(b.v["subscriptions"].as_array()).cloned().ok_or_else(|| ApiErr::bad("Expected a list of subscriptions"))?;
    integration(&state, id).await?;
    let mut tx = state.write().await?;
    exec(&mut *tx, "DELETE FROM connect_eventsubscription WHERE integration_id=?", &[json!(id)]).await?;
    for s in &l {
        put_sub(&mut tx, id, s).await?;
    }
    tx.commit().await?;
    ok(json!(rows(&state.db, &format!("{SUB} WHERE integration_id=? ORDER BY id"), &[json!(id)]).await?))
}
pub async fn delivery_logs(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (mut w, mut p) = (vec!["1".to_string()], vec![]);
    if let Some(i) = q.int("integration") {
        w.push(format!("l.integration_id={i}"));
    }
    if let Some(t) = q.s("type") {
        w.push("i.integration_type=?".into());
        p.push(json!(t));
    }
    let (page, size) = page_of(&q, 50, 250);
    let from = format!("FROM connect_deliverylog l LEFT JOIN connect_integration i ON i.id=l.integration_id WHERE {}", w.join(" AND "));
    let n = int(&state.db, &format!("SELECT COUNT(*) {from}"), &p).await?;
    let mut l = rows(
        &state.db,
        &format!(
            r#"SELECT l.id, l.integration_id, i.name, i.integration_type AS type, l.event_type AS event, l.success, l.payload AS "j:request_payload", l.response_payload AS "j:response_payload", l.error AS error_message, l.created_at AS "t:created_at"
             {from} ORDER BY l.id DESC LIMIT {size} OFFSET {}"#,
            (page - 1) * size
        ),
        &p,
    )
    .await?;
    for r in &mut l {
        r["status"] = json!(if truthy(&r["success"]) { "success" } else { "failed" });
        r["subscription"] = json!({ "id": null, "event": r["event"], "integration": { "id": r["integration_id"], "name": r["name"], "type": r["type"] } });
    }
    ok(paginated(n, page, size, l))
}

// ----------------------------------------------------------------- plugins

const NO_PLUGINS: &str = "Plugins are Python programs and cannot run in this server.";
pub async fn list_plugins(_u: AuthUser) -> ApiResult {
    ok(json!({ "plugins": [] }))
}
pub async fn plugin_repos(_u: AuthUser) -> ApiResult {
    ok(json!([]))
}
pub async fn plugins_available(_u: AuthUser) -> ApiResult {
    ok(json!({ "plugins": [] }))
}
pub async fn plugin_messages(_u: AuthUser) -> ApiResult {
    ok(json!({ "messages": [] }))
}
pub async fn plugin_settings(_u: AuthUser) -> ApiResult {
    ok(json!({ "refresh_interval_hours": 0 }))
}
pub async fn no_plugins(_u: AuthUser) -> ApiResult {
    Err(ApiErr::unsupported(NO_PLUGINS))
}

#[cfg(test)]
mod tests {
    use super::valid_backup_name;

    #[test]
    fn backup_names() {
        assert!(valid_backup_name("dispatcharr_backup_20261225_101010.db"));
        assert!(valid_backup_name("dispatcharr-backup-2026.11.04.03.00.00.zip"));
        assert!(!valid_backup_name("../dispatcharr.db"));
        assert!(!valid_backup_name("a/b.db"));
        assert!(!valid_backup_name(".hidden"));
        assert!(!valid_backup_name(""));
        assert!(!valid_backup_name("x%2f..db"));
    }
}
