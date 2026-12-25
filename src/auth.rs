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

use crate::state::AppState;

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
            });

        if let Some(key) = api_key {
            if let Ok(Some(row)) = sqlx::query(
                "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE api_key = ? AND is_active = 1",
            )
            .bind(key)
            .fetch_optional(&state.db)
            .await
            {
                return Ok(row_to_auth_user(&row));
            }
        }

        // 2. Check Authorization: Bearer <jwt>
        if let Some(auth_hdr) = parts.headers.get("authorization").and_then(|v| v.to_str().ok()) {
            if let Some(token) = auth_hdr.strip_prefix("Bearer ").or_else(|| auth_hdr.strip_prefix("bearer ")) {
                if let Ok(data) = decode::<Claims>(
                    token.trim(),
                    &DecodingKey::from_secret(state.jwt_secret.as_bytes()),
                    &Validation::default(),
                ) {
                    if let Ok(Some(row)) = sqlx::query(
                        "SELECT id, username, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE id = ? AND is_active = 1",
                    )
                    .bind(data.claims.user_id)
                    .fetch_optional(&state.db)
                    .await
                    {
                        return Ok(row_to_auth_user(&row));
                    }
                }
            }
        }

        Err((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"detail": "Authentication credentials were not provided."})),
        )
            .into_response())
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
            if is_active == 0 || !verify_django_password(&payload.password, &encoded) {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({"detail": "Invalid credentials"})),
                )
                    .into_response();
            }
            let user = row_to_auth_user(&r);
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
    let hashed = hash_django_password(&payload.password);
    let res = sqlx::query(
        "INSERT INTO accounts_user (username, password, email, is_superuser, is_staff, is_active, user_level) VALUES (?, ?, ?, 1, 1, 1, 10)",
    )
    .bind(&payload.username)
    .bind(&hashed)
    .bind(&payload.email)
    .execute(&state.db)
    .await;

    match res {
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

/// Verify Xtream Codes username/password query or path parameters.
pub async fn authorize_xc(state: &AppState, username: &str, password: &str) -> Option<AuthUser> {
    let row = sqlx::query(
        "SELECT id, username, password, email, is_superuser, is_staff, is_active, user_level, stream_limit FROM accounts_user WHERE username = ? AND is_active = 1",
    )
    .bind(username)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten()?;

    let encoded: String = row.get("password");
    if verify_django_password(password, &encoded) {
        Some(row_to_auth_user(&row))
    } else {
        None
    }
}
