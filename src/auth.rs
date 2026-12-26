use axum::{
    extract::{FromRequestParts, Path, State},
    http::{request::Parts, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use hmac::Hmac;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use pbkdf2::pbkdf2;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sqlx::Row;

use crate::state::{AppState, XC_CACHE_TTL};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthUser {
    pub id: i64,
    pub username: String,
    pub email: String,
    pub is_superuser: bool,
    pub is_staff: bool,
    pub is_active: bool,
    pub user_level: i64,
    pub stream_limit: i64,
}

impl AuthUser {
    /// Admin per Dispatcharr's levels (STREAMER=0, STANDARD=1, ADMIN=10).
    pub fn is_admin(&self) -> bool {
        self.is_superuser || self.user_level >= 10
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    user_id: i64,
    username: String,
    token_type: String,
    exp: usize,
    iat: usize,
}

/// Verify a Django `pbkdf2_sha256$<iterations>$<salt>$<b64_hash>` password string.
pub fn verify_django_password(password: &str, encoded: &str) -> bool {
    let parts: Vec<&str> = encoded.split('$').collect();
    if parts.len() != 4 || parts[0] != "pbkdf2_sha256" {
        return false;
    }
    let iterations: u32 = match parts[1].parse() {
        Ok(i) => i,
        Err(_) => return false,
    };
    let salt = parts[2].as_bytes();
    let expected = match B64.decode(parts[3]) {
        Ok(b) => b,
        Err(_) => return false,
    };
    let mut derived = vec![0u8; expected.len()];
    if pbkdf2::<Hmac<Sha256>>(password.as_bytes(), salt, iterations, &mut derived).is_err() {
        return false;
    }
    // Constant-time comparison
    derived.len() == expected.len()
        && derived
            .iter()
            .zip(expected.iter())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

/// Verify a password off the async runtime, with at most two PBKDF2 checks
/// running at once (each costs ~0.5-1 s of CPU at Django's iteration counts).
pub async fn verify_password_bounded(state: &AppState, password: &str, encoded: &str) -> bool {
    let Ok(_permit) = state.hash_semaphore.clone().acquire_owned().await else {
        return false;
    };
    let (pw, enc) = (password.to_string(), encoded.to_string());
    tokio::task::spawn_blocking(move || verify_django_password(&pw, &enc))
        .await
        .unwrap_or(false)
}

/// Decode a JWT and require it to be an access token (refresh tokens are rejected).
pub fn decode_access_token(token: &str, secret: &str) -> Option<i64> {
    let data = decode::<Claims>(
        token.trim(),
        &DecodingKey::from_secret(secret.as_bytes()),
        &Validation::default(),
    )
    .ok()?;
    (data.claims.token_type == "access").then_some(data.claims.user_id)
}

pub async fn user_by_id(state: &AppState, id: i64) -> Option<AuthUser> {
    sqlx::query(
        "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE id = ? AND is_active = 1",
    )
    .bind(id)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten()
    .map(|r| row_to_auth_user(&r))
}

/// Hash a password in Django `pbkdf2_sha256` format.
pub fn hash_django_password(password: &str) -> String {
    let iterations: u32 = 260_000;
    let salt_raw = uuid::Uuid::new_v4().simple().to_string();
    let salt = &salt_raw[..12];
    let mut derived = [0u8; 32];
    let _ = pbkdf2::<Hmac<Sha256>>(password.as_bytes(), salt.as_bytes(), iterations, &mut derived);
    format!("pbkdf2_sha256${}${}${}", iterations, salt, B64.encode(derived))
}

pub fn issue_tokens(user: &AuthUser, secret: &str) -> (String, String) {
    let now = chrono::Utc::now().timestamp() as usize;
    let access_claims = Claims {
        user_id: user.id,
        username: user.username.clone(),
        token_type: "access".to_string(),
        iat: now,
        exp: now + 60 * 30, // 30 minutes (matches Dispatcharr JWTAuthenticationScheme)
    };
    let refresh_claims = Claims {
        user_id: user.id,
        username: user.username.clone(),
        token_type: "refresh".to_string(),
        iat: now,
        exp: now + 60 * 60 * 24 * 7, // 7 days
    };
    let key = EncodingKey::from_secret(secret.as_bytes());
    let access = encode(&Header::default(), &access_claims, &key).unwrap_or_default();
    let refresh = encode(&Header::default(), &refresh_claims, &key).unwrap_or_default();
    (access, refresh)
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        // Already authenticated by the gatekeeper middleware for this request.
        if let Some(u) = parts.extensions.get::<AuthUser>() {
            return Ok(u.clone());
        }
        if let Some(u) = authenticate_parts(parts, state).await {
            return Ok(u);
        }
        Err(unauthorized())
    }
}

pub fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({"detail": "Authentication credentials were not provided."})),
    )
        .into_response()
}

/// Authenticate from `X-API-Key`, `Authorization: ApiKey <key>` or `Authorization: Bearer <access JWT>`.
pub async fn authenticate_parts(parts: &Parts, state: &AppState) -> Option<AuthUser> {
    {
        // 1. Check X-API-Key or Authorization: ApiKey <key>
        let api_key = parts
            .headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| {
                parts
                    .headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|h| h.strip_prefix("ApiKey ").or_else(|| h.strip_prefix("apikey ")))
                    .map(str::to_string)
            })
            .filter(|k| !k.trim().is_empty());

        if let Some(key) = api_key {
            if let Ok(Some(row)) = sqlx::query(
                "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE api_key = ? AND is_active = 1",
            )
            .bind(key)
            .fetch_optional(&state.db)
            .await
            {
                return Some(row_to_auth_user(&row));
            }
        }

        // 2. Check Authorization: Bearer <access jwt>
        if let Some(auth_hdr) = parts.headers.get("authorization").and_then(|v| v.to_str().ok()) {
            if let Some(token) = auth_hdr.strip_prefix("Bearer ").or_else(|| auth_hdr.strip_prefix("bearer ")) {
                if let Some(uid) = decode_access_token(token, &state.jwt_secret) {
                    return user_by_id(state, uid).await;
                }
            }
        }
        None
    }
}

fn row_to_auth_user(row: &sqlx::sqlite::SqliteRow) -> AuthUser {
    AuthUser {
        id: row.get("id"),
        username: row.get("username"),
        email: row.get("email"),
        is_superuser: row.get::<i64, _>("is_superuser") != 0,
        is_staff: row.get::<i64, _>("is_staff") != 0,
        is_active: row.get::<i64, _>("is_active") != 0,
        user_level: row.get("user_level"),
        stream_limit: row.get("stream_limit"),
    }
}

#[derive(Deserialize)]
pub struct LoginPayload {
    pub username: String,
    pub password: String,
}

pub async fn login_handler(
    State(state): State<AppState>,
    Json(payload): Json<LoginPayload>,
) -> impl IntoResponse {
    let row = sqlx::query(
        "SELECT id, username, password, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE username = ?",
    )
    .bind(&payload.username)
    .fetch_optional(&state.db)
    .await;

    match row {
        Ok(Some(r)) => {
            let encoded: String = r.get("password");
            let is_active: i64 = r.get("is_active");
            if state.auth_locked(&payload.username) {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(serde_json::json!({"detail": "Too many failed attempts. Try again in a minute."})),
                )
                    .into_response();
            }
            if is_active == 0 || !verify_password_bounded(&state, &payload.password, &encoded).await {
                state.record_auth_failure(&payload.username);
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({"detail": "Invalid credentials"})),
                )
                    .into_response();
            }
            state.clear_auth_failures(&payload.username);
            let user = row_to_auth_user(&r);
            let _ = sqlx::query("UPDATE accounts_user SET last_login = datetime('now') WHERE id = ?")
                .bind(user.id)
                .execute(&state.db)
                .await;
            let (access, refresh) = issue_tokens(&user, &state.jwt_secret);
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "access": access,
                    "refresh": refresh,
                    "user": user,
                })),
            )
                .into_response()
        }
        _ => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"detail": "Invalid credentials"})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub struct RefreshPayload {
    pub refresh: String,
}

pub async fn token_refresh_handler(
    State(state): State<AppState>,
    Json(payload): Json<RefreshPayload>,
) -> impl IntoResponse {
    let decoded = decode::<Claims>(
        payload.refresh.trim(),
        &DecodingKey::from_secret(state.jwt_secret.as_bytes()),
        &Validation::default(),
    );
    match decoded {
        Ok(data) if data.claims.token_type == "refresh" => {
            if let Ok(Some(r)) = sqlx::query(
                "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE id = ? AND is_active = 1",
            )
            .bind(data.claims.user_id)
            .fetch_optional(&state.db)
            .await
            {
                let user = row_to_auth_user(&r);
                let (access, refresh) = issue_tokens(&user, &state.jwt_secret);
                return (
                    StatusCode::OK,
                    Json(serde_json::json!({"access": access, "refresh": refresh})),
                )
                    .into_response();
            }
            (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"detail": "User not found"})),
            )
                .into_response()
        }
        _ => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"detail": "Token is invalid or expired"})),
        )
            .into_response(),
    }
}

pub async fn logout_handler() -> impl IntoResponse {
    Json(serde_json::json!({"detail": "Successfully logged out."}))
}

#[derive(Deserialize)]
pub struct InitSuperuserPayload {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub email: String,
}

pub async fn initialize_superuser_status(State(state): State<AppState>) -> impl IntoResponse {
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM accounts_user")
        .fetch_one(&state.db)
        .await
        .unwrap_or((0,));
    Json(serde_json::json!({
        "initialized": count.0 > 0,
        "has_users": count.0 > 0,
    }))
}

pub async fn initialize_superuser_handler(
    State(state): State<AppState>,
    Json(payload): Json<InitSuperuserPayload>,
) -> impl IntoResponse {
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM accounts_user")
        .fetch_one(&state.db)
        .await
        .unwrap_or((0,));
    if count.0 > 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "Superuser already initialized"})),
        )
            .into_response();
    }
    if payload.username.trim().is_empty() || payload.password.len() < 8 {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "Username required and password must be at least 8 characters"})),
        )
            .into_response();
    }
    let pw = payload.password.clone();
    let hashed = tokio::task::spawn_blocking(move || hash_django_password(&pw))
        .await
        .unwrap_or_default();
    // Insert only while the table is still empty, so two racing requests cannot both create a superuser.
    let res = sqlx::query(
        "INSERT INTO accounts_user (username, password, email, is_superuser, is_staff, is_active, user_level) SELECT ?, ?, ?, 1, 1, 1, 10 WHERE NOT EXISTS (SELECT 1 FROM accounts_user)",
    )
    .bind(&payload.username)
    .bind(&hashed)
    .bind(&payload.email)
    .execute(&state.db)
    .await;

    match res {
        Ok(r) if r.rows_affected() == 0 => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "Superuser already initialized"})),
        )
            .into_response(),
        Ok(r) => {
            let user = AuthUser {
                id: r.last_insert_rowid(),
                username: payload.username,
                email: payload.email,
                is_superuser: true,
                is_staff: true,
                is_active: true,
                user_level: 10,
                stream_limit: 0,
            };
            let (access, refresh) = issue_tokens(&user, &state.jwt_secret);
            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "access": access,
                    "refresh": refresh,
                    "user": user,
                })),
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

pub async fn list_users(State(state): State<AppState>, _auth: AuthUser) -> impl IntoResponse {
    let rows = sqlx::query(
        "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit, api_key, custom_properties FROM accounts_user ORDER BY id",
    )
    .fetch_all(&state.db)
    .await
    .unwrap_or_default();

    let users: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|r| {
            let custom_raw: String = r.get("custom_properties");
            let custom: serde_json::Value = serde_json::from_str(&custom_raw).unwrap_or(serde_json::json!({}));
            serde_json::json!({
                "id": r.get::<i64, _>("id"),
                "username": r.get::<String, _>("username"),
                "email": r.get::<String, _>("email"),
                "is_superuser": r.get::<i64, _>("is_superuser") != 0,
                "is_staff": r.get::<i64, _>("is_staff") != 0,
                "is_active": r.get::<i64, _>("is_active") != 0,
                "user_level": r.get::<i64, _>("user_level"),
                "stream_limit": r.get::<i64, _>("stream_limit"),
                "has_api_key": r.get::<Option<String>, _>("api_key").is_some(),
                "custom_properties": custom,
            })
        })
        .collect();
    Json(users)
}

pub async fn current_user_me(_auth: AuthUser) -> impl IntoResponse {
    Json(_auth)
}

pub async fn list_permissions(_auth: AuthUser) -> impl IntoResponse {
    Json(serde_json::json!([]))
}

pub async fn list_groups(_auth: AuthUser) -> impl IntoResponse {
    Json(serde_json::json!([]))
}

pub async fn generate_api_key(State(state): State<AppState>, auth: AuthUser) -> impl IntoResponse {
    let new_key = format!("dsp_{}", uuid::Uuid::new_v4().simple());
    let _ = sqlx::query("UPDATE accounts_user SET api_key = ? WHERE id = ?")
        .bind(&new_key)
        .bind(auth.id)
        .execute(&state.db)
        .await;
    Json(serde_json::json!({"api_key": new_key}))
}

pub async fn revoke_api_key(State(state): State<AppState>, auth: AuthUser) -> impl IntoResponse {
    let _ = sqlx::query("UPDATE accounts_user SET api_key = NULL WHERE id = ?")
        .bind(auth.id)
        .execute(&state.db)
        .await;
    Json(serde_json::json!({"detail": "API key revoked"}))
}

pub async fn get_app_data_collection(
    State(state): State<AppState>,
    auth: AuthUser,
) -> impl IntoResponse {
    let rows = sqlx::query("SELECT key, value FROM accounts_userappdata WHERE user_id = ?")
        .bind(auth.id)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();
    let mut map = serde_json::Map::new();
    for r in rows {
        let k: String = r.get("key");
        let v: String = r.get("value");
        map.insert(k, serde_json::from_str(&v).unwrap_or(serde_json::Value::Null));
    }
    Json(serde_json::Value::Object(map))
}

pub async fn get_app_data_key(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(key): Path<String>,
) -> impl IntoResponse {
    let row = sqlx::query("SELECT value FROM accounts_userappdata WHERE user_id = ? AND key = ?")
        .bind(auth.id)
        .bind(&key)
        .fetch_optional(&state.db)
        .await
        .ok()
        .flatten();
    match row {
        Some(r) => {
            let v: String = r.get("value");
            let parsed: serde_json::Value = serde_json::from_str(&v).unwrap_or(serde_json::Value::Null);
            (StatusCode::OK, Json(parsed)).into_response()
        }
        None => (StatusCode::NOT_FOUND, Json(serde_json::json!({"detail": "Not found"}))).into_response(),
    }
}

pub async fn put_app_data_key(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(key): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let serialized = serde_json::to_string(&body).unwrap_or_else(|_| "null".to_string());
    let _ = sqlx::query(
        "INSERT INTO accounts_userappdata (user_id, key, value) VALUES (?, ?, ?) ON CONFLICT(user_id, key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')",
    )
    .bind(auth.id)
    .bind(&key)
    .bind(&serialized)
    .execute(&state.db)
    .await;
    Json(body)
}

/// Verify Xtream Codes credentials.
///
/// Uses the per-user XC password (`custom_properties.xc_password`, set in the UI's
/// user editor) when one exists. Users without one fall back to their login
/// password, unless `DISPATCHARR_XC_ALLOW_LOGIN_PASSWORD=false`. Successful checks
/// are cached for five minutes, so players that call the API repeatedly do not
/// pay for a PBKDF2 hash on every request.
pub async fn authorize_xc(state: &AppState, username: &str, password: &str) -> Option<AuthUser> {
    if username.is_empty() || password.is_empty() {
        return None;
    }
    let cache_key = xc_cache_key(username, password);
    if let Some(hit) = state.xc_auth_cache.get(&cache_key) {
        if hit.1.elapsed() < XC_CACHE_TTL {
            return Some(hit.0.clone());
        }
    }
    state.xc_auth_cache.remove(&cache_key);
    if state.auth_locked(username) {
        return None;
    }

    let row = sqlx::query(
        "SELECT id, username, password, email, is_superuser, is_staff, is_active, user_level, stream_limit, custom_properties FROM accounts_user WHERE username = ? AND is_active = 1",
    )
    .bind(username)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten()?;

    let custom: serde_json::Value =
        serde_json::from_str(&row.get::<String, _>("custom_properties")).unwrap_or_default();
    let xc_password = custom
        .get("xc_password")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());

    let ok = match xc_password {
        Some(xc) => constant_time_eq(xc.as_bytes(), password.as_bytes()),
        None if xc_login_password_allowed() => {
            let encoded: String = row.get("password");
            verify_password_bounded(state, password, &encoded).await
        }
        None => false,
    };

    if ok {
        state.clear_auth_failures(username);
        let user = row_to_auth_user(&row);
        state
            .xc_auth_cache
            .insert(cache_key, (user.clone(), std::time::Instant::now()));
        Some(user)
    } else {
        state.record_auth_failure(username);
        None
    }
}

fn xc_login_password_allowed() -> bool {
    !matches!(
        std::env::var("DISPATCHARR_XC_ALLOW_LOGIN_PASSWORD").as_deref(),
        Ok("false") | Ok("0") | Ok("no")
    )
}

fn xc_cache_key(username: &str, password: &str) -> String {
    use sha2::Digest;
    let mut h = Sha256::new();
    h.update(username.as_bytes());
    h.update([0u8]);
    h.update(password.as_bytes());
    hex::encode(h.finalize())
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn django_hash_roundtrip() {
        let enc = hash_django_password("correct horse");
        assert!(verify_django_password("correct horse", &enc));
        assert!(!verify_django_password("wrong", &enc));
        assert!(!verify_django_password("x", "md5$1$abc$def"));
    }

    #[test]
    fn refresh_tokens_are_not_access_tokens() {
        let user = AuthUser {
            id: 7,
            username: "u".into(),
            email: String::new(),
            is_superuser: false,
            is_staff: false,
            is_active: true,
            user_level: 1,
            stream_limit: 0,
        };
        let (access, refresh) = issue_tokens(&user, "secret");
        assert_eq!(decode_access_token(&access, "secret"), Some(7));
        assert_eq!(decode_access_token(&refresh, "secret"), None);
        assert_eq!(decode_access_token(&access, "other-secret"), None);
    }

    #[test]
    fn admin_levels() {
        let mut u = AuthUser {
            id: 1,
            username: "u".into(),
            email: String::new(),
            is_superuser: false,
            is_staff: false,
            is_active: true,
            user_level: 1,
            stream_limit: 0,
        };
        assert!(!u.is_admin());
        u.user_level = 10;
        assert!(u.is_admin());
        u.user_level = 0;
        u.is_superuser = true;
        assert!(u.is_admin());
    }

    #[test]
    fn xc_cache_key_separates_fields() {
        assert_ne!(xc_cache_key("ab", "c"), xc_cache_key("a", "bc"));
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }
}
