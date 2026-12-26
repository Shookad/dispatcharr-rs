use dashmap::DashMap;
use ipnet::IpNet;
use serde_json::Value;
use sqlx::SqlitePool;
use std::path::PathBuf;
use std::sync::{atomic::AtomicU64, Arc};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, watch, Mutex, RwLock, Semaphore};

use crate::auth::AuthUser;

#[derive(Clone)]
pub struct ActiveViewer {
    pub client_id: String,
    pub channel_id: i64,
    pub user_id: Option<i64>,
    pub client_ip: String,
    pub user_agent: String,
    pub started_at: i64,
    pub bytes_sent: Arc<AtomicU64>,
    pub output_format: &'static str,
    pub output_profile_id: Option<i64>,
    /// Set to `true` to disconnect this viewer.
    pub kick: Arc<watch::Sender<bool>>,
}

#[derive(Clone)]
pub struct HlsSession {
    pub dir: PathBuf,
    pub last_access: Arc<std::sync::atomic::AtomicI64>,
}

/// The stream a channel is playing right now.
#[derive(Clone)]
pub struct Current {
    pub stream_id: i64,
    pub stream_name: String,
    pub url: String,
    /// The account profile whose connection it uses.
    pub slot: i64,
    pub account: String,
    pub provider_profile: String,
    pub stream_profile: String,
    pub since: Instant,
}

/// One upstream connection for a channel, fanned out to every viewer.
pub struct ChannelBroadcast {
    pub tx: broadcast::Sender<bytes::Bytes>,
    pub content_type: String,
    /// Set to `true` to stop the upstream pump (and with it every viewer).
    pub stop: watch::Sender<bool>,
    /// Asks the pump to continue with another stream of the channel.
    pub switch: tokio::sync::mpsc::Sender<i64>,
    pub uuid: String,
    pub name: String,
    pub logo_id: Value,
    pub started_at: i64,
    pub bytes: AtomicU64,
    pub now: std::sync::RwLock<Current>,
}

impl ChannelBroadcast {
    pub fn push(&self, b: bytes::Bytes) {
        self.bytes.fetch_add(b.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let _ = self.tx.send(b);
    }
    pub fn current(&self) -> Current {
        self.now.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn set(&self, c: Current) {
        *self.now.write().unwrap_or_else(|e| e.into_inner()) = c;
    }
    pub fn set_slot(&self, slot: i64) {
        self.now.write().unwrap_or_else(|e| e.into_inner()).slot = slot;
    }
}

#[derive(Clone)]
pub struct CachedSetting {
    pub value: Option<Value>,
    pub fetched: Instant,
}

#[derive(Clone)]
pub struct AppState {
    pub db: SqlitePool,
    pub http: reqwest::Client,
    pub data_dir: PathBuf,
    pub jwt_secret: String,
    pub port: u16,
    /// Proxies whose `X-Forwarded-For` header is believed.
    pub trusted_proxies: Arc<Vec<IpNet>>,
    /// Active provider connections per M3U account profile.
    pub profile_slots: Arc<DashMap<i64, usize>>,
    /// Active client sessions keyed by client_id.
    pub active_viewers: Arc<DashMap<String, ActiveViewer>>,
    /// Shared upstream connections keyed by channel ID.
    pub channel_streams: Arc<DashMap<i64, Arc<ChannelBroadcast>>>,
    /// Serialises upstream start-up per channel so concurrent viewers share one connection.
    pub channel_start_locks: Arc<DashMap<i64, Arc<Mutex<()>>>>,
    /// Active HLS transcode sessions keyed by channel_id (for Safari/iOS).
    pub hls_sessions: Arc<DashMap<i64, HlsSession>>,
    /// Serialises HLS session creation (prevents duplicate FFmpeg per channel).
    pub hls_start_lock: Arc<Mutex<()>>,
    pub max_hls_sessions: usize,
    /// WebSocket event broadcaster.
    pub ws_tx: broadcast::Sender<Value>,
    /// Bounds concurrent PBKDF2 work so password checks cannot starve the server.
    pub hash_semaphore: Arc<Semaphore>,
    /// Successful XC credential checks: key = sha256(username \0 password).
    pub xc_auth_cache: Arc<DashMap<String, (AuthUser, Instant)>>,
    /// Failed password attempts per username: (count, window start).
    pub auth_failures: Arc<DashMap<String, (u32, Instant)>>,
    /// One-time backup download tokens: token -> (filename, expiry).
    pub download_tokens: Arc<DashMap<String, (String, Instant)>>,
    /// Short-lived cache of the `network_access` setting.
    pub network_access: Arc<RwLock<Option<CachedSetting>>>,
    /// Films, episodes and catch-up being watched.
    pub relays: Arc<DashMap<String, Arc<crate::relay::Relay>>>,
    /// Names of background jobs that are running, so none runs twice.
    pub busy: Arc<DashMap<String, ()>>,
    /// Background tasks the UI polls: id -> (token, state).
    pub tasks: Arc<DashMap<String, (String, Value)>>,
}

/// Marks a job as running until it is dropped.
pub struct Busy(Arc<DashMap<String, ()>>, String);
impl Drop for Busy {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

pub const XC_CACHE_TTL: Duration = Duration::from_secs(300);
pub const MAX_AUTH_FAILURES: u32 = 10;
pub const AUTH_FAILURE_WINDOW: Duration = Duration::from_secs(60);

impl AppState {
    pub fn new(db: SqlitePool, data_dir: PathBuf, jwt_secret: String, port: u16) -> Self {
        let http = reqwest::Client::builder()
            .user_agent("Dispatcharr/0.35.1")
            .connect_timeout(std::time::Duration::from_secs(15))
            .build()
            .expect("reqwest client");
        let (ws_tx, _) = broadcast::channel(256);

        let trusted = std::env::var("DISPATCHARR_TRUSTED_PROXIES")
            .unwrap_or_else(|_| "127.0.0.1/32,::1/128".to_string());
        let max_hls = std::env::var("DISPATCHARR_MAX_HLS_SESSIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2);

        Self {
            db,
            http,
            data_dir,
            jwt_secret,
            port,
            trusted_proxies: Arc::new(crate::net::parse_cidr_list(&trusted)),
            profile_slots: Arc::new(DashMap::new()),
            active_viewers: Arc::new(DashMap::new()),
            channel_streams: Arc::new(DashMap::new()),
            channel_start_locks: Arc::new(DashMap::new()),
            hls_sessions: Arc::new(DashMap::new()),
            hls_start_lock: Arc::new(Mutex::new(())),
            max_hls_sessions: max_hls,
            ws_tx,
            hash_semaphore: Arc::new(Semaphore::new(2)),
            xc_auth_cache: Arc::new(DashMap::new()),
            auth_failures: Arc::new(DashMap::new()),
            download_tokens: Arc::new(DashMap::new()),
            network_access: Arc::new(RwLock::new(None)),
            relays: Arc::new(DashMap::new()),
            busy: Arc::new(DashMap::new()),
            tasks: Arc::new(DashMap::new()),
        }
    }

    /// Send an event to the web UI, which reads the type from inside `data`.
    pub fn emit_ws_event(&self, event_type: &str, payload: Value) {
        let mut data = if payload.is_object() { payload } else { serde_json::json!({ "value": payload }) };
        data["type"] = Value::String(event_type.to_string());
        let _ = self.ws_tx.send(serde_json::json!({ "type": "update", "data": data }));
    }

    /// `None` when a job with this name is already running.
    pub fn begin(&self, name: &str) -> Option<Busy> {
        self.busy.insert(name.to_string(), ()).is_none().then(|| Busy(self.busy.clone(), name.to_string()))
    }

    /// Start a write transaction. Taking the write lock up front lets SQLite
    /// wait for other writers instead of failing half-way with "locked".
    pub async fn write(&self) -> Result<sqlx::Transaction<'static, sqlx::Sqlite>, sqlx::Error> {
        self.db.begin_with("BEGIN IMMEDIATE").await
    }

    /// Reserve one upstream connection on an M3U account. `max_streams <= 0` means unlimited.
    pub fn reserve_profile_slot(&self, profile_id: i64, max_streams: i64) -> bool {
        let mut entry = self.profile_slots.entry(profile_id).or_insert(0);
        if max_streams <= 0 || (*entry as i64) < max_streams {
            *entry += 1;
            true
        } else {
            false
        }
    }

    pub fn release_profile_slot(&self, profile_id: i64) {
        if let Some(mut entry) = self.profile_slots.get_mut(&profile_id) {
            if *entry > 0 {
                *entry -= 1;
            }
        }
    }

    /// `true` if this username has too many recent failed password attempts.
    pub fn auth_locked(&self, username: &str) -> bool {
        match self.auth_failures.get(username) {
            Some(e) => e.1.elapsed() < AUTH_FAILURE_WINDOW && e.0 >= MAX_AUTH_FAILURES,
            None => false,
        }
    }

    pub fn record_auth_failure(&self, username: &str) {
        let mut e = self
            .auth_failures
            .entry(username.to_string())
            .or_insert((0, Instant::now()));
        if e.1.elapsed() >= AUTH_FAILURE_WINDOW {
            *e = (0, Instant::now());
        }
        e.0 += 1;
    }

    pub fn clear_auth_failures(&self, username: &str) {
        self.auth_failures.remove(username);
    }

    /// The stored `network_access` setting, cached for 10 seconds.
    pub async fn network_access_setting(&self) -> Option<Value> {
        if let Some(c) = self.network_access.read().await.as_ref() {
            if c.fetched.elapsed() < Duration::from_secs(10) {
                return c.value.clone();
            }
        }
        let value: Option<Value> =
            sqlx::query_as::<_, (String,)>("SELECT value FROM core_coresettings WHERE key = 'network_access'")
                .fetch_optional(&self.db)
                .await
                .ok()
                .flatten()
                .and_then(|(v,)| serde_json::from_str(&v).ok());
        *self.network_access.write().await = Some(CachedSetting {
            value: value.clone(),
            fetched: Instant::now(),
        });
        value
    }

    pub fn invalidate_network_access(&self) {
        if let Ok(mut w) = self.network_access.try_write() {
            *w = None;
        }
    }
}
