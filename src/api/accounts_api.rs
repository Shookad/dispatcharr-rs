//! Users, API keys and per-user app data.

use axum::{
    extract::{Path, State},
    http::StatusCode,
};
use serde_json::{json, Value};

use super::input::Input;
use crate::auth::{hash_django_password, AuthUser};
use crate::sqlj::*;
use crate::state::AppState;

const USER: &str = r#"SELECT u.id, u.username, u.api_key, u.email, u.user_level, u.custom_properties AS "j:custom_properties", u.avatar_config AS "j:avatar_config", u.stream_limit,
  u.is_staff AS "b:is_staff", u.is_superuser AS "b:is_superuser", u.is_active AS "b:is_active", u.last_login AS "t:last_login", u.date_joined AS "t:date_joined", u.first_name, u.last_name,
  COALESCE((SELECT json_group_array(channelprofile_id) FROM accounts_user_channel_profiles WHERE user_id=u.id),'[]') AS "j:channel_profiles" FROM accounts_user u"#;

/// Settings only an admin may change on a user, including their own copy.
const ADMIN_PROPS: &[&str] = &[
    "xc_password", "allowed_networks", "catchup_enabled", "vod_movies_enabled", "vod_series_enabled", "dvr_access", "allowed_m3u_profile_ids", "hide_adult_content",
];

pub async fn fetch(state: &AppState, id: i64) -> Result<Value, ApiErr> {
    row(&state.db, &format!("{USER} WHERE u.id=?"), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("User not found"))
}
pub async fn list(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let mut v = rows(&state.db, &format!("{USER} ORDER BY u.id"), &[]).await?;
    for u in &mut v {
        // The list says whether a key exists; only its owner sees it.
        u["has_api_key"] = json!(!u["api_key"].is_null());
        u["api_key"] = if u["api_key"].is_null() { Value::Null } else { json!("(set)") };
    }
    ok(json!(v))
}
pub async fn get(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(fetch(&state, id).await?)
}
pub async fn me(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    ok(fetch(&state, u.id).await?)
}

async fn hashed(pw: &str) -> Result<String, ApiErr> {
    if pw.chars().count() < 8 {
        return Err(ApiErr::bad("The password must be at least 8 characters"));
    }
    let pw = pw.to_string();
    tokio::task::spawn_blocking(move || hash_django_password(&pw)).await.map_err(|_| ApiErr::bad("Could not set the password"))
}

/// Write the given fields; `admin` allows level, limits and restrictions.
async fn write(state: &AppState, id: i64, b: &Value, admin: bool) -> Result<(), ApiErr> {
    let old = fetch(state, id).await?;
    let mut set = json!({});
    for k in ["first_name", "last_name", "email"] {
        if let Some(v) = b.get(k) {
            set[k] = json!(v.as_str().unwrap_or("").trim());
        }
    }
    if let Some(v) = b.get("avatar_config").filter(|v| v.is_object()) {
        set["avatar_config"] = v.clone();
    }
    if let Some(p) = b.get("password").and_then(Value::as_str).filter(|p| !p.is_empty()) {
        set["password"] = json!(hashed(p).await?);
    }
    if let Some(new) = b.get("custom_properties").and_then(Value::as_object) {
        let mut cp = old["custom_properties"].as_object().cloned().unwrap_or_default();
        for (k, v) in new {
            if !admin && ADMIN_PROPS.contains(&k.as_str()) {
                continue;
            }
            if v.is_null() {
                cp.remove(k);
            } else {
                cp.insert(k.clone(), v.clone());
            }
        }
        set["custom_properties"] = Value::Object(cp);
    }
    let was_admin = truthy(&old["is_superuser"]) || old["user_level"].as_i64().unwrap_or(0) >= 10;
    if admin {
        if let Some(n) = b.get("username").and_then(Value::as_str) {
            set["username"] = json!(name(n)?);
        }
        if let Some(l) = b.get("user_level").and_then(as_int) {
            if ![0, 1, 10].contains(&l) {
                return Err(ApiErr::bad("Unknown user level"));
            }
            set["user_level"] = json!(l);
            set["is_superuser"] = json!(l == 10);
            set["is_staff"] = json!(l == 10);
        }
        if let Some(l) = b.get("stream_limit").and_then(as_int) {
            set["stream_limit"] = json!(l.max(0));
        }
        if let Some(a) = b.get("is_active") {
            set["is_active"] = json!(truthy(a));
        }
        if was_admin && (set["user_level"].as_i64().is_some_and(|l| l < 10) || set["is_active"] == false) {
            other_admin(state, id).await?;
        }
    }
    const F: &[(&str, &str)] = &[
        ("username", "username"), ("first_name", "first_name"), ("last_name", "last_name"), ("email", "email"), ("avatar_config", "avatar_config"), ("password", "password"),
        ("custom_properties", "custom_properties"), ("user_level", "user_level"), ("is_superuser", "is_superuser"), ("is_staff", "is_staff"), ("stream_limit", "stream_limit"), ("is_active", "is_active"),
    ];
    let mut tx = state.write().await?;
    update(&mut *tx, "accounts_user", id, &set, F).await?;
    if let (true, Some(l)) = (admin, b.get("channel_profiles")) {
        exec(&mut *tx, "DELETE FROM accounts_user_channel_profiles WHERE user_id=?", &[json!(id)]).await?;
        for p in int_list(Some(l)).into_iter().filter(|p| *p > 0) {
            exec(&mut *tx, "INSERT OR IGNORE INTO accounts_user_channel_profiles (user_id, channelprofile_id) VALUES (?,?)", &[json!(id), json!(p)]).await?;
        }
    }
    tx.commit().await?;
    // Cached XC logins must not outlive a changed password or a disabled user.
    state.xc_auth_cache.clear();
    Ok(())
}

async fn other_admin(state: &AppState, id: i64) -> Result<(), ApiErr> {
    if int(&state.db, "SELECT COUNT(*) FROM accounts_user WHERE id<>? AND is_active=1 AND (is_superuser=1 OR user_level>=10)", &[json!(id)]).await? == 0 {
        return Err(ApiErr::bad("This is the only admin account"));
    }
    Ok(())
}

fn name(n: &str) -> Result<&str, ApiErr> {
    let n = n.trim();
    if n.is_empty() || n.len() > 150 || !n.chars().all(|c| c.is_ascii_alphanumeric() || "._@-".contains(c)) {
        return Err(ApiErr::bad("The username may contain letters, digits and . _ @ - only"));
    }
    Ok(n)
}

pub async fn create(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = name(text(&b.v, "username"))?;
    // Streaming-only accounts may have no web login.
    let pw = match text(&b.v, "password") {
        "" if b.v.get("user_level").and_then(as_int) == Some(0) => "!".to_string(),
        p => hashed(p).await?,
    };
    let (_, id) = exec(&state.db, "INSERT INTO accounts_user (username, password, user_level) VALUES (?,?,1)", &[json!(n), json!(pw)]).await?;
    let mut rest = b.v.clone();
    if let Some(o) = rest.as_object_mut() {
        o.remove("password");
        o.remove("username");
    }
    if let Err(e) = write(&state, id, &rest, true).await {
        exec(&state.db, "DELETE FROM accounts_user WHERE id=?", &[json!(id)]).await?;
        return Err(e);
    }
    created(fetch(&state, id).await?)
}
pub async fn edit(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>, b: Input) -> ApiResult {
    write(&state, id, &b.v, true).await?;
    ok(fetch(&state, id).await?)
}
pub async fn edit_me(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    write(&state, u.id, &b.v, false).await?;
    ok(fetch(&state, u.id).await?)
}
pub async fn delete(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    if u.id == id {
        return Err(ApiErr::bad("You cannot delete your own account"));
    }
    fetch(&state, id).await?;
    other_admin(&state, id).await?;
    exec(&state.db, "DELETE FROM accounts_user WHERE id=?", &[json!(id)]).await?;
    state.xc_auth_cache.clear();
    no_content()
}

/// An admin may manage another user's key by sending `user_id`.
fn target(u: &AuthUser, b: &Input) -> Result<i64, ApiErr> {
    match b.v.get("user_id").and_then(as_int) {
        Some(id) if id != u.id && !u.is_admin() => Err(ApiErr(StatusCode::FORBIDDEN, json!({ "detail": "Admin only" }))),
        Some(id) => Ok(id),
        None => Ok(u.id),
    }
}
pub async fn generate_key(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    let id = target(&u, &b)?;
    let key = format!("dsp_{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    exec(&state.db, "UPDATE accounts_user SET api_key=? WHERE id=?", &[json!(key), json!(id)]).await?;
    created(json!({ "key": key, "user": fetch(&state, id).await? }))
}
pub async fn revoke_key(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    exec(&state.db, "UPDATE accounts_user SET api_key=NULL WHERE id=?", &[json!(target(&u, &b)?)]).await?;
    ok(json!({ "success": true }))
}

pub async fn proxy_login(_b: Input) -> ApiResult {
    Err(ApiErr(StatusCode::FORBIDDEN, json!({ "error": "Sign-in through a reverse proxy is not enabled" })))
}

// ----------------------------------------------------------------- app data

const APP_MAX: usize = 128 << 10;
const USER_MAX: usize = 1 << 20;
const APPS_MAX: usize = 25;

fn depth(v: &Value) -> usize {
    1 + match v {
        Value::Array(a) => a.iter().map(depth).max().unwrap_or(0),
        Value::Object(o) => o.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

async fn apps(state: &AppState, id: i64) -> ApiResult {
    let l = rows(&state.db, "SELECT key, length(CAST(value AS BLOB)) AS bytes, updated_at AS \"t:updated_at\" FROM accounts_userappdata WHERE user_id=? ORDER BY key", &[json!(id)]).await?;
    let total: i64 = l.iter().filter_map(|a| a["bytes"].as_i64()).sum();
    ok(json!({ "limits": { "max_app_bytes": APP_MAX, "max_total_bytes": USER_MAX, "max_apps": APPS_MAX }, "total_bytes": total, "apps": l }))
}
pub async fn my_apps(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    apps(&state, u.id).await
}
pub async fn user_apps(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    apps(&state, id).await
}
pub async fn clear_my_apps(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    exec(&state.db, "DELETE FROM accounts_userappdata WHERE user_id=?", &[json!(u.id)]).await?;
    no_content()
}
pub async fn clear_user_apps(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    exec(&state.db, "DELETE FROM accounts_userappdata WHERE user_id=?", &[json!(id)]).await?;
    no_content()
}
pub async fn get_app(State(state): State<AppState>, u: AuthUser, Path(key): Path<String>) -> ApiResult {
    let v = row(&state.db, r#"SELECT value AS "j:value" FROM accounts_userappdata WHERE user_id=? AND key=?"#, &[json!(u.id), json!(key)]).await?;
    ok(v.ok_or_else(|| ApiErr::not_found("Not found"))?["value"].take())
}
pub async fn put_app(State(state): State<AppState>, u: AuthUser, Path(key): Path<String>, b: Input) -> ApiResult {
    if key.is_empty() || key.len() > 100 || !key.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)) {
        return Err(ApiErr::bad("Invalid app name"));
    }
    let v = b.v.to_string();
    let used = rows(&state.db, "SELECT length(CAST(value AS BLOB)) AS n FROM accounts_userappdata WHERE user_id=? AND key<>?", &[json!(u.id), json!(key)]).await?;
    let total: usize = used.iter().filter_map(|r| r["n"].as_u64()).sum::<u64>() as usize;
    if v.len() > APP_MAX || total + v.len() > USER_MAX || used.len() >= APPS_MAX || depth(&b.v) > 8 {
        return Err(ApiErr(StatusCode::PAYLOAD_TOO_LARGE, json!({ "error": "The app data exceeds the limits", "detail": "The app data exceeds the limits" })));
    }
    exec(
        &state.db,
        "INSERT INTO accounts_userappdata (user_id, key, value) VALUES (?,?,?) ON CONFLICT(user_id, key) DO UPDATE SET value=excluded.value, updated_at=datetime('now')",
        &[json!(u.id), json!(key), json!(v)],
    )
    .await?;
    ok(b.v)
}
pub async fn delete_app(State(state): State<AppState>, u: AuthUser, Path(key): Path<String>) -> ApiResult {
    exec(&state.db, "DELETE FROM accounts_userappdata WHERE user_id=? AND key=?", &[json!(u.id), json!(key)]).await?;
    no_content()
}
