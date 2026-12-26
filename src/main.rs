mod api;
mod auth;
mod core_logic;
mod db;
mod gate;
mod net;
mod state;
mod static_ui;
mod workers;

use axum::{
    middleware,
    routing::{delete, get, patch, post},
    Router,
};
use std::net::SocketAddr;
use std::path::PathBuf;
use tower_http::{compression::CompressionLayer, trace::TraceLayer};

use crate::api::{
    channels_api, core_api, dvr_api, epg_api, hdhr_api, m3u_api, output_api,
    platform_api, proxy_api, vod_api,
};
use crate::state::AppState;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "dispatcharr_rs=info,tower_http=info".into()),
        )
        .init();

    let port: u16 = std::env::var("DISPATCHARR_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9191);

    let data_dir = PathBuf::from(
        std::env::var("DISPATCHARR_DATA_DIR").unwrap_or_else(|_| "/data".to_string()),
    );

    // CLI: `dispatcharr-rs set-password <username> [--create-admin]`
    let args: Vec<String> = std::env::args().collect();
    let is_cli = args.get(1).map(String::as_str) == Some("set-password");

    let pool = db::init_db(&data_dir, !is_cli)
        .await
        .expect("Failed to initialize SQLite database");

    if is_cli {
        std::process::exit(cli_set_password(&pool, &args[2..]).await);
    }

    let jwt_secret = load_or_create_jwt_secret(&data_dir);
    let state = AppState::new(pool, data_dir, jwt_secret, port);

    // Background workers: DVR FFmpeg recorder, XC VOD sync, and periodic M3U refresh
    workers::spawn_all(state.clone());
    let sched_state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(300));
        loop {
            interval.tick().await;
            if let Ok(ids) = sqlx::query_as::<_, (i64,)>(
                "SELECT id FROM m3u_m3uaccount WHERE is_active = 1 AND locked = 0 AND refresh_interval > 0 AND (updated_at IS NULL OR datetime(updated_at, '+' || refresh_interval || ' hours') <= datetime('now'))",
            )
            .fetch_all(&sched_state.db)
            .await
            {
                for (id,) in ids {
                    let st = sched_state.clone();
                    tokio::spawn(async move {
                        let _ = m3u_api::refresh_single_account_inner(&st, id).await;
                    });
                }
            }
        }
    });

    let app = build_router(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("Dispatcharr-Rust listening on http://{}", addr);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Failed to bind port");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .expect("Server error");
}

/// Set (or create) a user's password from the terminal, without it ever
/// appearing in shell history, process lists or the API.
async fn cli_set_password(pool: &sqlx::SqlitePool, args: &[String]) -> i32 {
    use std::io::{BufRead, IsTerminal};
    let Some(username) = args.first() else {
        eprintln!("usage: dispatcharr-rs set-password <username> [--create-admin]");
        return 2;
    };
    let create_admin = args.iter().any(|a| a == "--create-admin");

    let password = if std::io::stdin().is_terminal() {
        let a = rpassword::prompt_password(format!("New password for {username}: ")).unwrap_or_default();
        let b = rpassword::prompt_password("Repeat password: ").unwrap_or_default();
        if a != b {
            eprintln!("Passwords do not match.");
            return 1;
        }
        a
    } else {
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
        line.trim_end_matches(['\r', '\n']).to_string()
    };
    if password.len() < 8 {
        eprintln!("Password must be at least 8 characters.");
        return 1;
    }

    let hashed = auth::hash_django_password(&password);
    let updated = sqlx::query("UPDATE accounts_user SET password = ? WHERE username = ?")
        .bind(&hashed)
        .bind(username)
        .execute(pool)
        .await
        .map(|r| r.rows_affected())
        .unwrap_or(0);
    if updated == 1 {
        println!("Password updated for {username}. Existing sessions stay valid until their tokens expire.");
        return 0;
    }
    if !create_admin {
        eprintln!("No user named {username}. Pass --create-admin to create it as an admin.");
        return 1;
    }
    match sqlx::query(
        "INSERT INTO accounts_user (username, password, is_superuser, is_staff, is_active, user_level) VALUES (?, ?, 1, 1, 1, 10)",
    )
    .bind(username)
    .bind(&hashed)
    .execute(pool)
    .await
    {
        Ok(_) => {
            println!("Created admin user {username}.");
            0
        }
        Err(e) => {
            eprintln!("Could not create user: {e}");
            1
        }
    }
}

fn load_or_create_jwt_secret(data_dir: &PathBuf) -> String {
    let jwt_path = data_dir.join("jwt");
    if let Ok(existing) = std::fs::read_to_string(&jwt_path) {
        let trimmed = existing.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let secret = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    let _ = std::fs::write(&jwt_path, &secret);
    secret
}

pub fn build_router(state: AppState) -> Router {
    let api_accounts = Router::new()
        .route("/auth/login/", post(auth::login_handler))
        .route("/auth/logout/", post(auth::logout_handler))
        .route("/token/", post(auth::login_handler))
        .route("/token/refresh/", post(auth::token_refresh_handler))
        .route(
            "/initialize-superuser/",
            get(auth::initialize_superuser_status).post(auth::initialize_superuser_handler),
        )
        .route("/permissions/", get(auth::list_permissions))
        .route("/users/", get(auth::list_users))
        .route("/users/me/", get(auth::current_user_me))
        .route("/groups/", get(auth::list_groups))
        .route("/api-keys/generate/", post(auth::generate_api_key))
        .route("/api-keys/revoke/", post(auth::revoke_api_key))
        .route("/users/me/app-data/", get(auth::get_app_data_collection))
        .route(
            "/users/me/app-data/{key}/",
            get(auth::get_app_data_key).put(auth::put_app_data_key),
        );

    let api_core = Router::new()
        .route("/version/", get(core_api::version_handler))
        .route("/upstream-update/", get(workers::upstream_update_handler))
        .route("/settings/env/", get(core_api::environment_handler))
        .route("/settings/", get(core_api::list_settings))
        .route(
            "/settings/{key}/",
            get(core_api::get_setting)
                .put(core_api::update_setting)
                .patch(core_api::update_setting),
        )
        .route(
            "/streamprofiles/",
            get(core_api::list_stream_profiles).post(core_api::create_stream_profile),
        )
        .route(
            "/streamprofiles/{id}/",
            patch(core_api::update_stream_profile)
                .put(core_api::update_stream_profile)
                .delete(core_api::delete_stream_profile),
        )
        .route("/outputprofiles/", get(core_api::list_output_profiles))
        .route("/useragents/", get(core_api::list_user_agents))
        .route("/notifications/", get(core_api::list_notifications))
        .route("/notifications/{id}/dismiss/", post(core_api::dismiss_notification))
        .route("/system-events/", get(core_api::list_system_events))
        .route("/timezones/", get(core_api::list_timezones))
        .route("/logs/", get(core_api::list_log_files))
        .route("/logs/{name}/", get(core_api::get_log_file))
        .route("/logs/{name}/download/", get(core_api::get_log_file))
        .route("/rehash-streams/", post(core_api::rehash_streams));

    let api_m3u = Router::new()
        .route(
            "/accounts/",
            get(m3u_api::list_m3u_accounts).post(m3u_api::create_m3u_account),
        )
        .route(
            "/accounts/{id}/",
            patch(m3u_api::update_m3u_account)
                .put(m3u_api::update_m3u_account)
                .delete(m3u_api::delete_m3u_account),
        )
        .route("/server-groups/", get(m3u_api::list_server_groups))
        .route("/refresh/", post(m3u_api::refresh_all_m3u))
        .route("/refresh/{account_id}/", post(m3u_api::refresh_single_m3u));

    let api_channels = Router::new()
        .route(
            "/channels/",
            get(channels_api::list_channels).post(channels_api::create_channel),
        )
        .route(
            "/channels/{id}/",
            get(channels_api::get_channel)
                .put(channels_api::update_channel)
                .patch(channels_api::update_channel)
                .delete(channels_api::delete_channel),
        )
        .route(
            "/channels/{channel_id}/streams/",
            get(channels_api::get_channel_streams),
        )
        .route("/channels/bulk-delete/", post(channels_api::bulk_delete_channels))
        .route("/streams/", get(channels_api::list_streams))
        .route("/streams/bulk-delete/", post(channels_api::bulk_delete_streams))
        .route(
            "/groups/",
            get(channels_api::list_groups).post(channels_api::create_group),
        )
        .route("/groups/{id}/", delete(channels_api::delete_group))
        .route(
            "/profiles/",
            get(channels_api::list_profiles).post(channels_api::create_profile),
        )
        .route("/logos/", get(channels_api::list_logos))
        .route("/logos/{id}/cache", get(channels_api::serve_logo_cache))
        .route("/logos/{id}/cache/", get(channels_api::serve_logo_cache))
        .route(
            "/recordings/",
            get(dvr_api::list_recordings).post(dvr_api::create_recording),
        )
        .route("/recordings/{id}/", delete(dvr_api::delete_recording))
        .route("/recordings/bulk-delete-upcoming/", post(dvr_api::bulk_delete_upcoming))
        .route("/recordings/{id}/hls/{seg_path}", get(dvr_api::serve_recording_hls))
        .route(
            "/recurring-rules/",
            get(dvr_api::list_recurring_rules).post(dvr_api::create_recurring_rule),
        )
        .route("/series-rules/", get(dvr_api::list_series_rules))
        .route("/series-rules/preview/", get(dvr_api::series_rules_preview).post(dvr_api::series_rules_preview))
        .route("/series-rules/evaluate/", post(dvr_api::series_rules_evaluate))
        .route("/dvr/comskip-config/", get(dvr_api::comskip_config));

    let api_epg = Router::new()
        .route(
            "/sources/",
            get(epg_api::list_epg_sources).post(epg_api::create_epg_source),
        )
        .route("/sources/{id}/", delete(epg_api::delete_epg_source))
        .route("/epgdata/", get(epg_api::list_epg_data))
        .route("/grid/", get(epg_api::epg_grid))
        .route("/current-programs/", get(epg_api::current_programs))
        .route("/auto-match/", post(workers::auto_match_epg))
        .route("/import/", post(epg_api::import_epg));

    let api_vod = Router::new()
        .route("/categories/", get(vod_api::list_vod_categories))
        .route("/movies/", get(vod_api::list_movies))
        .route("/series/", get(vod_api::list_series))
        .route("/episodes/", get(vod_api::list_episodes))
        .route("/all/", get(vod_api::list_unified_content))
        .route("/sync/", post(workers::trigger_vod_sync));

    let api_backups = Router::new()
        .route("/", get(platform_api::list_backups))
        .route("/create/", post(platform_api::create_backup))
        .route(
            "/schedule/",
            get(platform_api::get_backup_schedule),
        )
        .route("/schedule/update/", post(platform_api::update_backup_schedule).put(platform_api::update_backup_schedule))
        .route("/{filename}/download-token/", post(platform_api::download_token).get(platform_api::download_token))
        .route("/{filename}/download/", get(platform_api::download_backup))
        .route("/{filename}/delete/", delete(platform_api::delete_backup).post(platform_api::delete_backup))
        .route("/{filename}/restore/", post(platform_api::restore_backup));

    let api_connect = Router::new()
        .route(
            "/integrations/",
            get(platform_api::list_integrations).post(platform_api::create_integration),
        )
        .route("/integrations/{id}/", delete(platform_api::delete_integration))
        .route("/subscriptions/", get(platform_api::list_subscriptions))
        .route("/logs/", get(platform_api::list_delivery_logs));

    let api_plugins = Router::new()
        .route("/plugins/", get(platform_api::list_plugins))
        .route("/repos/", get(platform_api::list_plugin_repos))
        .route("/repos/available/", get(platform_api::available_plugins))
        .route("/repos/messages/", get(platform_api::plugin_manifest_messages));

    let api_catchup = Router::new()
        .route("/sessions/", post(platform_api::create_catchup_session))
        .route("/sessions/{session_id}/position/", post(platform_api::update_catchup_position).put(platform_api::update_catchup_position))
        .route("/sessions/{session_id}/", delete(platform_api::delete_catchup_session));

    let api_router = Router::new()
        .nest("/accounts", api_accounts)
        .nest("/core", api_core)
        .nest("/m3u", api_m3u)
        .nest("/channels", api_channels)
        .nest("/epg", api_epg)
        .nest("/vod", api_vod)
        .nest("/backups", api_backups)
        .nest("/connect", api_connect)
        .nest("/plugins", api_plugins)
        .nest("/catchup", api_catchup)
        .route("/hdhr/devices/", get(hdhr_api::list_devices));

    Router::new()
        .nest("/api", api_router)
        // Output endpoints
        .route("/output/m3u", get(output_api::m3u_output_bare))
        .route("/output/m3u/", get(output_api::m3u_output_bare))
        .route("/output/m3u/{profile_name}", get(output_api::m3u_output_profile))
        .route("/output/epg", get(output_api::epg_output_bare))
        .route("/output/epg/", get(output_api::epg_output_bare))
        .route("/output/epg/{profile_name}", get(output_api::epg_output_profile))
        // Xtream Codes endpoints
        .route("/get.php", get(output_api::xc_get))
        .route("/xmltv.php", get(output_api::xc_xmltv))
        .route("/player_api.php", get(output_api::xc_player_api))
        .route("/panel_api.php", get(output_api::xc_player_api))
        .route("/live/{username}/{password}/{channel_id}", get(proxy_api::stream_xc))
        .route("/movie/{username}/{password}/{stream_file}", get(vod_api::stream_xc_movie))
        .route("/series/{username}/{password}/{stream_file}", get(vod_api::stream_xc_episode))
        .route("/proxy/catchup/stats/", get(platform_api::catchup_stats))
        .route("/{username}/{password}/{channel_id}", get(proxy_api::stream_xc))
        // HDHomeRun endpoints
        .route("/hdhr/discover.json", get(hdhr_api::discover_bare))
        .route("/hdhr/lineup.json", get(hdhr_api::lineup_bare))
        .route("/hdhr/lineup_status.json", get(hdhr_api::lineup_status))
        .route("/hdhr/device.xml", get(hdhr_api::device_xml))
        .route("/hdhr/{channel_profile}/discover.json", get(hdhr_api::discover_profile))
        .route("/hdhr/{channel_profile}/lineup.json", get(hdhr_api::lineup_profile))
        .route("/hdhr/{channel_profile}/lineup_status.json", get(hdhr_api::lineup_status))
        .route(
            "/hdhr/{channel_profile}/output_profile/{output_profile_id}/discover.json",
            get(hdhr_api::discover_profile_output),
        )
        // Live proxy, Safari HLS & stats
        .route("/proxy/ts/stream/{channel_id}", get(proxy_api::stream_ts))
        .route("/proxy/hls/live/{channel_id}/index.m3u8", get(proxy_api::hls_live_playlist))
        .route("/proxy/hls/live/{channel_id}/{seg}", get(proxy_api::hls_live_segment))
        .route("/proxy/ts/status", get(proxy_api::channel_status))
        .route("/proxy/ts/stop/{channel_id}", post(proxy_api::stop_channel))
        .route("/proxy/stats/", get(proxy_api::combined_stats))
        // WebSocket
        .route("/ws/", get(proxy_api::ws_handler))
        // Embedded React SPA
        .fallback(static_ui::serve_static_or_spa)
        .layer(middleware::from_fn_with_state(state.clone(), gate::gatekeeper))
        .layer(CompressionLayer::new())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}
