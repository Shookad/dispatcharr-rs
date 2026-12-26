//! Grouped settings (`stream_settings`, `dvr_settings`, ...) with defaults.

use serde_json::{json, Value};

use crate::sqlj::{exec, row};
use crate::state::AppState;

pub const GROUPS: &[(&str, &str)] = &[
    ("stream_settings", "Stream Settings"),
    ("dvr_settings", "DVR Settings"),
    ("backup_settings", "Backup Settings"),
    ("proxy_settings", "Proxy Settings"),
    ("network_access", "Network Access"),
    ("system_settings", "System Settings"),
    ("epg_settings", "EPG Settings"),
    ("user_limit_settings", "User Limit Settings"),
    ("reverse_proxy_auth", "Reverse Proxy Auth"),
];

pub fn defaults(key: &str) -> Value {
    match key {
        "stream_settings" => json!({
            "default_user_agent": 1, "default_stream_profile": 1, "m3u_hash_key": "name,url",
            "default_output_format": "mpegts", "hdhr_output_profile_id": null,
            "hdhr_output_format": "mpegts", "hdhr_tuner_count": 0
        }),
        "dvr_settings" => json!({
            "tv_template": "TV_Shows/{show}/S{season:02d}E{episode:02d}.mkv",
            "movie_template": "Movies/{title} ({year}).mkv",
            "tv_fallback_dir": "TV_Shows",
            "tv_fallback_template": "TV_Shows/{show}/{start}.mkv",
            "movie_fallback_template": "Movies/{start}.mkv",
            "comskip_enabled": false, "comskip_custom_path": "", "comskip_mode": "cut",
            "comskip_hw_accel": "none", "pre_offset_minutes": 0, "post_offset_minutes": 0,
            "series_rules": [], "output_profile_id": null
        }),
        "proxy_settings" => json!({
            "buffering_timeout": 15, "buffering_speed": 1.0, "advanced_stream_analysis": true,
            "redis_chunk_ttl": 60, "channel_shutdown_delay": 5, "channel_init_grace_period": 60,
            "channel_client_wait_period": 5, "new_client_behind_seconds": 6,
            "init_min_buffer_seconds": 2, "init_buffer_max_wait_seconds": 3,
            "stream_startup_timeout": 8, "connection_timeout": 10,
            "validate_redirect_urls": true, "max_retries": 3, "stream_retry_timeout": 3
        }),
        "system_settings" => json!({
            "time_zone": std::env::var("TZ").ok().filter(|t| t.parse::<chrono_tz::Tz>().is_ok()).unwrap_or_else(|| "UTC".into()),
            "max_system_events": 100, "preferred_region": null, "auto_import_mapped_files": true,
            "enable_ip_lookup": false, "catchup_enabled": true, "log_max_mb": 10, "log_keep": 5,
            "log_persist": true, "log_redact": true
        }),
        "epg_settings" => json!({
            "epg_match_mode": "default", "epg_match_ignore_prefixes": [],
            "epg_match_ignore_suffixes": [], "epg_match_ignore_custom": [],
            "epg_history_min_days": 0, "epg_history_max_days": 7,
            "epg_default_prev_days": 0, "epg_default_days": 0
        }),
        "user_limit_settings" => json!({
            "terminate_on_limit_exceeded": true, "prioritize_single_client_channels": true,
            "ignore_same_channel_connections": false, "terminate_oldest": true
        }),
        "reverse_proxy_auth" => json!({ "enabled": false, "header": "" }),
        _ => json!({}),
    }
}

/// A settings group with defaults filled in for missing keys.
pub async fn group(state: &AppState, key: &str) -> Value {
    let mut out = defaults(key);
    if let Ok(Some(v)) = row(&state.db, "SELECT value AS \"j:value\" FROM core_coresettings WHERE key=?", &[json!(key)]).await {
        if let (Some(o), Some(s)) = (out.as_object_mut(), v["value"].as_object()) {
            o.extend(s.clone());
        }
    }
    out
}

pub async fn save(state: &AppState, key: &str, value: &Value) -> Result<(), sqlx::Error> {
    exec(
        &state.db,
        "INSERT INTO core_coresettings (key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        &[json!(key), json!(value.to_string())],
    )
    .await?;
    if key == "network_access" {
        state.invalidate_network_access();
    }
    Ok(())
}

pub async fn set_field(state: &AppState, key: &str, field: &str, value: Value) -> Result<(), sqlx::Error> {
    let mut g = group(state, key).await;
    g[field] = value;
    save(state, key, &g).await
}
