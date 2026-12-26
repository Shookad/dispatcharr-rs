mod api;
mod auth;
mod core_logic;
mod db;
mod dvr;
mod epg_import;
mod events;
mod gate;
mod m3u_refresh;
mod net;
mod provider;
mod relay;
mod schedule;
mod settings;
mod sqlj;
mod state;
mod static_ui;
mod vod_sync;
mod workers;
mod xmltv;

use axum::{
    extract::DefaultBodyLimit,
    middleware,
    routing::{delete, get, patch, post, put},
    Router,
};
use std::net::SocketAddr;
use std::path::PathBuf;
use tower_http::{
    compression::{predicate::{DefaultPredicate, NotForContentType, Predicate}, CompressionLayer},
    trace::TraceLayer,
};

use crate::api::{
    accounts_api as users, channels_api as ch, core_api as core, dvr_api as rec, epg_api as epg, groups_api as grp, hdhr_api, m3u_api as m3u, output_api as out, platform_api as plat, proxy_api as proxy,
    streams_api as st, vod_api as vod,
};
use crate::state::AppState;

#[tokio::main]
async fn main() {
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

    let log = LogFile::default();
    init_logging(if is_cli { None } else { Some(log.clone()) });
    if !is_cli {
        log.open(&data_dir);
    }

    let pool = db::init_db(&data_dir, !is_cli)
        .await
        .expect("Failed to initialize SQLite database");

    if is_cli {
        std::process::exit(cli_set_password(&pool, &args[2..]).await);
    }

    let jwt_secret = load_or_create_jwt_secret(&data_dir);
    let state = AppState::new(pool, data_dir, jwt_secret, port);

    workers::spawn_all(state.clone());
    tokio::spawn(log.keep_small(state.clone()));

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

/// Log lines go to the console and to `<data>/logs/dispatcharr.log`, which the
/// web UI shows.
#[derive(Clone, Default)]
struct LogFile(std::sync::Arc<std::sync::Mutex<Option<(PathBuf, std::fs::File)>>>);

impl LogFile {
    fn open(&self, data: &std::path::Path) {
        let dir = data.join("logs");
        let path = dir.join("dispatcharr.log");
        let file = std::fs::create_dir_all(&dir).and_then(|_| std::fs::OpenOptions::new().create(true).append(true).open(&path));
        match file {
            Ok(f) => *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some((path, f)),
            Err(e) => eprintln!("No log file: {e}"),
        }
    }

    /// Start a new file once the current one reaches the configured size.
    async fn keep_small(self, state: AppState) {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            let set = settings::group(&state, "system_settings").await;
            let max = sqlj::as_int(&set["log_max_mb"]).unwrap_or(10).clamp(1, 1000) as u64 * 1024 * 1024;
            let keep = sqlj::as_int(&set["log_keep"]).unwrap_or(5).clamp(1, 100);
            let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let Some((path, _)) = g.as_ref().filter(|(_, f)| f.metadata().is_ok_and(|m| m.len() > max)) else { continue };
            let path = path.clone();
            let nth = |n: i64| path.with_extension(format!("log.{n}"));
            for n in (1..keep).rev() {
                let _ = std::fs::rename(nth(n), nth(n + 1));
            }
            let _ = std::fs::rename(&path, nth(1));
            *g = std::fs::OpenOptions::new().create(true).append(true).open(&path).ok().map(|f| (path, f));
        }
    }
}

impl std::io::Write for LogFile {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if let Some((_, f)) = self.0.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            let _ = f.write_all(b);
        }
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn init_logging(file: Option<LogFile>) {
    use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, Layer};
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "dispatcharr_rs=info,tower_http=info".into());
    let to_file = file.map(|f| tracing_subscriber::fmt::layer().with_ansi(false).with_writer(move || f.clone()).boxed());
    tracing_subscriber::registry().with(tracing_subscriber::EnvFilter::new(filter)).with(tracing_subscriber::fmt::layer()).with(to_file).init();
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
        .route("/auth/proxy-login/", post(users::proxy_login))
        .route("/token/", post(auth::login_handler))
        .route("/token/refresh/", post(auth::token_refresh_handler))
        .route("/initialize-superuser/", get(auth::initialize_superuser_status).post(auth::initialize_superuser_handler))
        .route("/users/", get(users::list).post(users::create))
        .route("/users/me/", get(users::me).patch(users::edit_me))
        .route("/users/me/app-data/", get(users::my_apps).delete(users::clear_my_apps))
        .route("/users/me/app-data/{key}/", get(users::get_app).put(users::put_app).delete(users::delete_app))
        .route("/users/{id}/", get(users::get).patch(users::edit).put(users::edit).delete(users::delete))
        .route("/users/{id}/app-data/", get(users::user_apps).delete(users::clear_user_apps))
        .route("/api-keys/generate/", post(users::generate_key))
        .route("/api-keys/revoke/", post(users::revoke_key));

    let api_core = Router::new()
        .route("/version/", get(core::version))
        .route("/upstream-update/", get(workers::upstream_update))
        .route("/settings/", get(core::list_settings).post(core::create_setting))
        .route("/settings/env/", get(core::environment))
        .route("/settings/check/", post(core::check_setting))
        .route("/settings/{id}/", get(core::get_setting).put(core::edit_setting).patch(core::edit_setting))
        .route("/streamprofiles/", get(core::list_stream_profiles).post(core::add_stream_profile))
        .route("/streamprofiles/{id}/", get(core::get_stream_profile).put(core::edit_stream_profile).patch(core::edit_stream_profile).delete(core::delete_stream_profile))
        .route("/outputprofiles/", get(core::list_output_profiles).post(core::add_output_profile))
        .route("/outputprofiles/{id}/", get(core::get_output_profile).put(core::edit_output_profile).patch(core::edit_output_profile).delete(core::delete_output_profile))
        .route("/useragents/", get(core::list_agents).post(core::add_agent))
        .route("/useragents/{id}/", get(core::get_agent).put(core::edit_agent).patch(core::edit_agent).delete(core::delete_agent))
        .route("/notifications/", get(core::notifications))
        .route("/notifications/count/", get(core::notification_count))
        .route("/notifications/dismiss-all/", post(core::dismiss_all))
        .route("/notifications/{id}/dismiss/", post(core::dismiss))
        .route("/system-events/", get(core::system_events))
        .route("/timezones/", get(core::timezones))
        .route("/logs/", get(core::log_files))
        .route("/logs/{name}/", get(core::log_file))
        .route("/logs/{name}/download/", get(core::log_download))
        .route("/rehash-streams/", post(core::rehash));

    let api_m3u = Router::new()
        .route("/accounts/", get(m3u::list).post(m3u::create))
        .route("/accounts/{id}/", get(m3u::get).patch(m3u::edit).put(m3u::edit).delete(m3u::delete))
        .route("/accounts/{id}/auto-created-channels-count/", get(m3u::auto_channel_count))
        .route("/accounts/{id}/filters/", get(m3u::list_filters).post(m3u::create_filter))
        .route("/accounts/{id}/filters/{fid}/", put(m3u::edit_filter).patch(m3u::edit_filter).delete(m3u::delete_filter))
        .route("/accounts/{id}/group-settings/", patch(m3u::group_settings))
        .route("/accounts/{id}/profiles/", get(m3u::list_profiles).post(m3u::create_profile))
        .route("/accounts/{id}/profiles/{pid}/", put(m3u::edit_profile).patch(m3u::edit_profile).delete(m3u::delete_profile))
        .route("/accounts/{id}/refresh-vod/", post(m3u::refresh_vod))
        .route("/accounts/{id}/repack-group/", post(m3u::repack))
        .route("/refresh-account-info/{id}/", post(m3u::refresh_info))
        .route("/server-groups/", get(m3u::list_server_groups).post(m3u::create_server_group))
        .route("/server-groups/{id}/", put(m3u::edit_server_group).patch(m3u::edit_server_group).delete(m3u::delete_server_group))
        .route("/refresh/", post(m3u::refresh_all))
        .route("/refresh/{account_id}/", post(m3u::refresh_one))
        .layer(DefaultBodyLimit::max(256 << 20));

    let api_channels = Router::new()
        .route("/channels/", get(ch::list).post(ch::create))
        .route("/channels/ids/", get(ch::list_ids))
        .route("/channels/summary/", get(ch::summary))
        .route("/channels/numbers-in-range/", get(ch::numbers_in_range))
        .route("/channels/by-uuids/", post(ch::by_uuids))
        .route("/channels/assign/", post(ch::assign))
        .route("/channels/edit/bulk/", patch(ch::edit_bulk))
        .route("/channels/edit/bulk-regex/", post(ch::bulk_regex))
        .route("/channels/bulk-delete/", post(ch::bulk_delete).delete(ch::bulk_delete))
        .route("/channels/from-stream/", post(ch::from_stream))
        .route("/channels/from-stream/bulk/", post(ch::from_stream_bulk))
        .route("/channels/batch-set-epg/", post(ch::batch_set_epg))
        .route("/channels/match-epg/", post(ch::match_epg))
        .route("/channels/set-logos-from-epg/", post(ch::logos_from_epg))
        .route("/channels/set-names-from-epg/", post(ch::names_from_epg))
        .route("/channels/set-tvg-ids-from-epg/", post(ch::tvg_ids_from_epg))
        .route("/channels/{id}/", get(ch::get).put(ch::edit).patch(ch::edit).delete(ch::delete))
        .route("/channels/{id}/streams/", get(ch::channel_streams))
        .route("/channels/{id}/streams/stats/", get(ch::stream_stats))
        .route("/channels/{id}/match-epg/", post(ch::match_one))
        .route("/channels/{id}/reorder/", post(ch::reorder))
        .route("/channels/{id}/set-epg/", post(ch::set_epg))
        .route("/streams/", get(st::list).post(st::create))
        .route("/streams/ids/", get(st::list_ids))
        .route("/streams/by-ids/", post(st::by_ids))
        .route("/streams/groups/", get(st::groups))
        .route("/streams/filter-options/", get(st::filter_options))
        .route("/streams/regex-preview/", get(st::regex_preview))
        .route("/streams/bulk-delete/", post(st::bulk_delete).delete(st::bulk_delete))
        .route("/streams/{id}/", get(st::get).put(st::edit).patch(st::edit).delete(st::delete))
        .route("/groups/", get(grp::list_groups).post(grp::create_group))
        .route("/groups/reorder/", post(grp::reorder_groups))
        .route("/groups/cleanup/", post(grp::cleanup_groups))
        .route("/groups/{id}/", get(grp::get_group).put(grp::edit_group).patch(grp::edit_group).delete(grp::delete_group))
        .route("/groups/{id}/claim-custom/", post(grp::claim_group))
        .route("/groups/{id}/unclaim-custom/", post(grp::unclaim_group))
        .route("/profiles/", get(grp::list_profiles).post(grp::create_profile))
        .route("/profiles/{id}/", get(grp::get_profile).put(grp::edit_profile).patch(grp::edit_profile).delete(grp::delete_profile))
        .route("/profiles/{id}/duplicate/", post(grp::duplicate_profile))
        .route("/profiles/{id}/channels/bulk-update/", patch(grp::bulk_members))
        .route("/profiles/{id}/channels/{cid}/", patch(grp::set_member))
        .route("/logos/", get(grp::list_logos).post(grp::create_logo))
        .route("/logos/upload/", post(grp::upload_logo))
        .route("/logos/cleanup/", post(grp::cleanup_logos))
        .route("/logos/bulk-delete/", delete(grp::bulk_delete_logos))
        .route("/logos/{id}/", get(grp::get_logo).put(grp::edit_logo).patch(grp::edit_logo).delete(grp::delete_logo))
        .route("/logos/{id}/cache", get(grp::logo_image))
        .route("/logos/{id}/cache/", get(grp::logo_image))
        .route("/recordings/", get(rec::list).post(rec::create))
        .route("/recordings/bulk-delete-upcoming/", post(rec::bulk_delete_upcoming))
        .route("/recordings/{id}/", get(rec::get).patch(rec::edit).put(rec::edit).delete(rec::delete))
        .route("/recordings/{id}/stop/", post(rec::stop))
        .route("/recordings/{id}/extend/", post(rec::extend))
        .route("/recordings/{id}/update-metadata/", post(rec::update_metadata))
        .route("/recordings/{id}/refresh-artwork/", post(rec::refresh_artwork))
        .route("/recordings/{id}/comskip/", post(rec::comskip))
        .route("/recordings/{id}/file/", get(rec::file))
        .route("/recordings/{id}/hls/{seg_path}", get(rec::hls))
        .route("/recurring-rules/", get(rec::list_rules).post(rec::create_rule))
        .route("/recurring-rules/{id}/", patch(rec::edit_rule).put(rec::edit_rule).delete(rec::delete_rule))
        .route("/series-rules/", get(rec::list_series).post(rec::create_series).delete(rec::delete_series))
        .route("/series-rules/preview/", post(rec::preview))
        .route("/series-rules/evaluate/", post(rec::evaluate))
        .route("/series-rules/bulk-remove/", post(rec::bulk_remove))
        .route("/dvr/comskip-config/", get(rec::comskip_config).post(rec::upload_comskip))
        .layer(DefaultBodyLimit::max(16 << 20));

    let api_epg = Router::new()
        .route("/sources/", get(epg::list_sources).post(epg::create_source))
        .route("/sources/upload/", post(epg::upload_source))
        .route("/sources/{id}/", get(epg::get_source).put(epg::edit_source).patch(epg::edit_source).delete(epg::delete_source))
        .route("/sources/{id}/sd-lineups/", get(epg::sd_unsupported).post(epg::sd_unsupported).delete(epg::sd_unsupported))
        .route("/sources/{id}/sd-lineups/search/", post(epg::sd_unsupported))
        .route("/epgdata/", get(epg::list_data))
        .route("/epgdata/{id}/", get(epg::get_data))
        .route("/grid/", get(epg::grid))
        .route("/current-programs/", post(epg::current))
        .route("/programs/search/", get(epg::search))
        .route("/programs/{id}/", get(epg::program))
        .route("/import/", post(epg::import))
        .layer(DefaultBodyLimit::max(512 << 20));

    let api_vod = Router::new()
        .route("/categories/", get(vod::categories))
        .route("/movies/", get(vod::movies))
        .route("/movies/{id}/", get(vod::movie))
        .route("/movies/{id}/providers/", get(vod::movie_providers))
        .route("/movies/{id}/provider-info/", get(vod::movie_info))
        .route("/series/", get(vod::series))
        .route("/series/{id}/", get(vod::one_series))
        .route("/series/{id}/providers/", get(vod::series_providers))
        .route("/series/{id}/provider-info/", get(vod::series_info))
        .route("/series/{id}/episodes/", get(vod::series_episodes))
        .route("/episodes/", get(vod::episodes))
        .route("/all/", get(vod::all))
        .route("/vodlogos/", get(vod::logos))
        .route("/vodlogos/cleanup/", post(vod::cleanup_logos))
        .route("/vodlogos/bulk-delete/", delete(vod::delete_logos))
        .route("/vodlogos/{id}/", delete(vod::delete_logo))
        .route("/vodlogos/{id}/cache/", get(vod::logo_image))
        .route("/sync/", post(vod::sync_all));

    let api_backups = Router::new()
        .route("/create/", post(plat::create_backup))
        .route("/upload/", post(plat::upload_backup))
        .route("/status/{task}/", get(plat::backup_status))
        .route("/schedule/", get(plat::get_schedule))
        .route("/schedule/update/", put(plat::put_schedule).post(plat::put_schedule))
        .route("/{filename}/download-token/", get(plat::download_token))
        .route("/{filename}/download/", get(plat::download_backup))
        .route("/{filename}/delete/", delete(plat::delete_backup))
        .route("/{filename}/restore/", post(plat::restore_backup))
        .layer(DefaultBodyLimit::max(1 << 30));

    let api_connect = Router::new()
        .route("/integrations/", get(plat::list_integrations).post(plat::create_integration))
        .route("/integrations/{id}/", get(plat::get_integration).put(plat::edit_integration).patch(plat::edit_integration).delete(plat::delete_integration))
        .route("/integrations/{id}/test/", post(plat::test_integration))
        .route("/integrations/{id}/subscriptions/", get(plat::integration_subscriptions))
        .route("/integrations/{id}/subscriptions/set/", put(plat::set_subscriptions))
        .route("/subscriptions/", get(plat::list_subscriptions).post(plat::create_subscription))
        .route("/logs/", get(plat::delivery_logs));

    let api_plugins = Router::new()
        .route("/plugins/", get(plat::list_plugins))
        .route("/plugins/import/", post(plat::no_plugins))
        .route("/plugins/reload/", post(plat::list_plugins))
        .route("/plugins/{key}/delete/", delete(plat::no_plugins))
        .route("/plugins/{key}/enabled/", post(plat::no_plugins))
        .route("/plugins/{key}/fields/{field}/upload/", post(plat::no_plugins))
        .route("/plugins/{key}/reload/", post(plat::no_plugins))
        .route("/plugins/{key}/run/", post(plat::no_plugins))
        .route("/plugins/{key}/settings/", post(plat::no_plugins))
        .route("/plugins/{key}/tasks/", get(plat::no_plugins))
        .route("/repos/", get(plat::plugin_repos).post(plat::no_plugins))
        .route("/repos/available/", get(plat::plugins_available))
        .route("/repos/install/", post(plat::no_plugins))
        .route("/repos/messages/", get(plat::plugin_messages))
        .route("/repos/messages/{id}/dismiss/", post(plat::no_plugins))
        .route("/repos/plugin-detail/", post(plat::no_plugins))
        .route("/repos/preview/", post(plat::no_plugins))
        .route("/repos/settings/", get(plat::plugin_settings).put(plat::no_plugins))
        .route("/repos/{id}/", put(plat::no_plugins).delete(plat::no_plugins))
        .route("/repos/{id}/refresh/", post(plat::no_plugins));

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
        .route("/backups/", get(plat::list_backups))
        .route("/hdhr/devices/", get(hdhr_api::list_devices).post(hdhr_api::create_device))
        .route("/hdhr/devices/{id}/", put(hdhr_api::edit_device).patch(hdhr_api::edit_device).delete(hdhr_api::delete_device))
        // Unknown API paths must not answer with the web page.
        .fallback(api_not_found);

    // Video is compressed already; buffering it for gzip would only delay it.
    let compress = CompressionLayer::new().compress_when(
        DefaultPredicate::new()
            .and(NotForContentType::const_new("video/"))
            .and(NotForContentType::const_new("audio/mp"))
            .and(NotForContentType::const_new("application/octet-stream")),
    );

    Router::new()
        .nest("/api", api_router)
        // Playlists and guide
        .route("/output/m3u", get(out::m3u))
        .route("/output/m3u/", get(out::m3u))
        .route("/output/m3u/{profile_name}", get(out::m3u_profile))
        .route("/output/m3u/{profile_name}/", get(out::m3u_profile))
        .route("/output/epg", get(out::epg))
        .route("/output/epg/", get(out::epg))
        .route("/output/epg/{profile_name}", get(out::epg_profile))
        .route("/output/epg/{profile_name}/", get(out::epg_profile))
        // Xtream Codes
        .route("/get.php", get(out::xc_get))
        .route("/xmltv.php", get(out::xc_xmltv))
        .route("/player_api.php", get(out::player_api).post(out::player_api))
        .route("/panel_api.php", get(out::panel_api).post(out::panel_api))
        .route("/live/{username}/{password}/{channel_id}", get(proxy::stream_xc))
        .route("/movie/{username}/{password}/{stream_file}", get(vod::xc_movie))
        .route("/series/{username}/{password}/{stream_file}", get(vod::xc_episode))
        .route("/timeshift/{username}/{password}/{duration}/{start}/{channel}", get(proxy::timeshift_path))
        .route("/streaming/timeshift.php", get(proxy::timeshift_query))
        .route("/{username}/{password}/{channel_id}", get(proxy::stream_xc))
        // HDHomeRun
        .route("/hdhr", get(hdhr_api::root))
        .route("/hdhr/", get(hdhr_api::root))
        .route("/hdhr/{*path}", get(hdhr_api::serve).post(hdhr_api::serve))
        // Live streams, films and statistics
        .route("/proxy/ts/stream/{channel_id}", get(proxy::stream_ts))
        .route("/proxy/hls/live/{channel_id}/index.m3u8", get(proxy::hls_live_playlist))
        .route("/proxy/hls/live/{channel_id}/{seg}", get(proxy::hls_live_segment))
        .route("/proxy/ts/status", get(proxy::status))
        .route("/proxy/ts/status/{channel_id}", get(proxy::channel_status))
        .route("/proxy/ts/stop/{channel_id}", post(proxy::stop_channel))
        .route("/proxy/ts/stop_client/{channel_id}", post(proxy::stop_client))
        .route("/proxy/ts/change_stream/{channel_id}", post(proxy::change_stream))
        .route("/proxy/ts/next_stream/{channel_id}", post(proxy::next_stream))
        .route("/proxy/vod/stats/", get(vod::stats))
        .route("/proxy/vod/stop_client/", post(vod::stop_client))
        .route("/proxy/vod/{kind}/{uuid}", get(vod::stream))
        .route("/proxy/catchup/stats/", get(proxy::catchup_stats))
        .route("/proxy/catchup/programs/", post(proxy::catchup_programs))
        .route("/proxy/catchup/stop_client/", post(proxy::catchup_stop))
        .route("/proxy/stats/", get(proxy::combined_stats))
        .route("/ws/", get(proxy::ws_handler))
        // Embedded React SPA
        .fallback(static_ui::serve_static_or_spa)
        .layer(middleware::from_fn_with_state(state.clone(), gate::gatekeeper))
        .layer(compress)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn api_not_found() -> sqlj::ApiErr {
    sqlj::ApiErr::not_found("Not found")
}
