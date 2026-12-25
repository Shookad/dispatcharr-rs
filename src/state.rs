use dashmap::DashMap;
use serde_json::Value;
use sqlx::SqlitePool;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub struct ActiveViewer {
    pub client_id: String,
    pub channel_id: i64,
    pub stream_id: Option<i64>,
    pub m3u_profile_id: Option<i64>,
    pub client_ip: String,
    pub user_agent: String,
    pub started_at: i64,
    pub bytes_sent: Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Clone)]
pub struct HlsSession {
    pub dir: PathBuf,
    pub last_access: Arc<std::sync::atomic::AtomicI64>,
}

#[derive(Clone)]
pub struct AppState {
    pub db: SqlitePool,
    pub http: reqwest::Client,
    pub data_dir: PathBuf,
    pub jwt_secret: String,
    /// Active stream connection count per M3U account profile ID.
    pub profile_slots: Arc<DashMap<i64, usize>>,
    /// Active client sessions keyed by client_id.
    pub active_viewers: Arc<DashMap<String, ActiveViewer>>,
    /// Active HLS transcode sessions keyed by channel_id (for Safari/iOS).
    pub hls_sessions: Arc<DashMap<i64, HlsSession>>,
    /// WebSocket event broadcaster.
    pub ws_tx: broadcast::Sender<Value>,
}

impl AppState {
    pub fn new(db: SqlitePool, data_dir: PathBuf, jwt_secret: String) -> Self {
        let http = reqwest::Client::builder()
            .user_agent("Dispatcharr/0.35.1")
            .connect_timeout(std::time::Duration::from_secs(15))
            .build()
            .expect("reqwest client");
        let (ws_tx, _) = broadcast::channel(256);
        Self {
            db,
            http,
            data_dir,
            jwt_secret,
            profile_slots: Arc::new(DashMap::new()),
            active_viewers: Arc::new(DashMap::new()),
            hls_sessions: Arc::new(DashMap::new()),
            ws_tx,
        }
    }

    pub fn emit_ws_event(&self, event_type: &str, payload: Value) {
        let msg = serde_json::json!({
            "type": event_type,
            "data": payload,
            "timestamp": chrono::Utc::now().to_rfc3339(),
        });
        let _ = self.ws_tx.send(msg);
    }

    pub fn reserve_profile_slot(&self, profile_id: i64, max_streams: i64) -> bool {
        if max_streams <= 0 {
            let mut entry = self.profile_slots.entry(profile_id).or_insert(0);
            *entry += 1;
            return true;
        }
        let mut entry = self.profile_slots.entry(profile_id).or_insert(0);
        if (*entry as i64) < max_streams {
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
}
