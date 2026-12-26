use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::SqlitePool;
use std::path::Path;
use std::str::FromStr;

pub const PENDING_RESTORE: &str = "dispatcharr.db.restore-pending";

/// Swap in a staged backup before the pool opens. The old database and its
/// WAL/SHM files are kept side by side with a `.pre-restore-<time>` suffix.
fn apply_pending_restore(data_dir: &Path, db_path: &Path) {
    let pending = data_dir.join(PENDING_RESTORE);
    if !pending.exists() {
        return;
    }
    let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    for suffix in ["", "-wal", "-shm"] {
        let cur = data_dir.join(format!("dispatcharr.db{suffix}"));
        if cur.exists() {
            let keep = data_dir.join(format!("dispatcharr.db.pre-restore-{ts}{suffix}"));
            if let Err(e) = std::fs::rename(&cur, &keep) {
                tracing::error!("restore: could not move {cur:?} aside: {e}; restore skipped");
                return;
            }
        }
    }
    match std::fs::rename(&pending, db_path) {
        Ok(_) => tracing::warn!("restore: database replaced from staged backup (previous kept as pre-restore-{ts})"),
        Err(e) => tracing::error!("restore: failed to move staged backup into place: {e}"),
    }
}

/// `apply_restore` must be true only for the server process: the CLI runs next to
/// a live server (e.g. `docker exec`) and must never swap the database file.
pub async fn init_db(data_dir: &Path, apply_restore: bool) -> Result<SqlitePool, sqlx::Error> {
    std::fs::create_dir_all(data_dir).ok();
    for sub in ["db", "m3us", "epgs", "logos", "recordings", "backups", "logs", "plugins", "uploads/m3us", "uploads/epgs"] {
        std::fs::create_dir_all(data_dir.join(sub)).ok();
    }

    let db_path = data_dir.join("dispatcharr.db");
    if apply_restore {
        apply_pending_restore(data_dir, &db_path);
    }
    let dsn = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let opts = SqliteConnectOptions::from_str(&dsn)?
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(std::time::Duration::from_secs(30))
        .with_regexp();

    let pool = SqlitePoolOptions::new()
        .max_connections(16)
        .connect_with(opts)
        .await?;

    run_migrations(&pool).await?;
    upgrade_schema(&pool).await?;
    seed_defaults(&pool).await?;
    seed_settings(&pool).await?;
    Ok(pool)
}

async fn run_migrations(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let schema = r#"
    CREATE TABLE IF NOT EXISTS accounts_user (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT NOT NULL UNIQUE,
        password TEXT NOT NULL,
        email TEXT NOT NULL DEFAULT '',
        is_superuser INTEGER NOT NULL DEFAULT 0,
        is_staff INTEGER NOT NULL DEFAULT 0,
        is_active INTEGER NOT NULL DEFAULT 1,
        user_level INTEGER NOT NULL DEFAULT 10,
        stream_limit INTEGER NOT NULL DEFAULT 0,
        api_key TEXT,
        custom_properties TEXT NOT NULL DEFAULT '{}',
        date_joined TEXT NOT NULL DEFAULT (datetime('now')),
        last_login TEXT
    );

    CREATE TABLE IF NOT EXISTS accounts_userappdata (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL REFERENCES accounts_user(id) ON DELETE CASCADE,
        key TEXT NOT NULL,
        value TEXT NOT NULL DEFAULT '{}',
        updated_at TEXT NOT NULL DEFAULT (datetime('now')),
        UNIQUE(user_id, key)
    );

    CREATE TABLE IF NOT EXISTS core_useragent (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        user_agent TEXT NOT NULL UNIQUE,
        description TEXT NOT NULL DEFAULT '',
        is_active INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS core_streamprofile (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        command TEXT NOT NULL DEFAULT '',
        parameters TEXT NOT NULL DEFAULT '',
        locked INTEGER NOT NULL DEFAULT 0,
        is_active INTEGER NOT NULL DEFAULT 1,
        user_agent_id INTEGER REFERENCES core_useragent(id) ON DELETE SET NULL
    );

    CREATE TABLE IF NOT EXISTS core_outputprofile (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        command TEXT NOT NULL DEFAULT '',
        parameters TEXT NOT NULL DEFAULT '',
        content_type TEXT NOT NULL DEFAULT 'video/mp2t',
        locked INTEGER NOT NULL DEFAULT 0,
        is_active INTEGER NOT NULL DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS core_coresettings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL DEFAULT 'null'
    );

    CREATE TABLE IF NOT EXISTS core_systemevent (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        message TEXT NOT NULL DEFAULT '',
        metadata TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS core_systemnotification (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        title TEXT NOT NULL,
        message TEXT NOT NULL DEFAULT '',
        level TEXT NOT NULL DEFAULT 'info',
        dismissed INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS m3u_servergroup (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE
    );

    CREATE TABLE IF NOT EXISTS m3u_m3uaccount (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        server_url TEXT,
        file_path TEXT,
        server_group_id INTEGER REFERENCES m3u_servergroup(id) ON DELETE SET NULL,
        max_streams INTEGER NOT NULL DEFAULT 0,
        is_active INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        updated_at TEXT,
        status TEXT NOT NULL DEFAULT 'idle',
        last_message TEXT,
        user_agent_id INTEGER REFERENCES core_useragent(id) ON DELETE SET NULL,
        locked INTEGER NOT NULL DEFAULT 0,
        stream_profile_id INTEGER REFERENCES core_streamprofile(id) ON DELETE SET NULL,
        account_type TEXT NOT NULL DEFAULT 'STD',
        username TEXT,
        password TEXT,
        custom_properties TEXT NOT NULL DEFAULT '{}',
        refresh_interval INTEGER NOT NULL DEFAULT 0,
        stale_stream_days INTEGER NOT NULL DEFAULT 7,
        priority INTEGER NOT NULL DEFAULT 0,
        active_streams INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS m3u_m3uaccountprofile (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        m3u_account_id INTEGER NOT NULL REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        max_streams INTEGER NOT NULL DEFAULT 0,
        is_active INTEGER NOT NULL DEFAULT 1,
        is_default INTEGER NOT NULL DEFAULT 0,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS m3u_m3ufilter (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        m3u_account_id INTEGER NOT NULL REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        filter_type TEXT NOT NULL,
        regex_pattern TEXT NOT NULL,
        exclude INTEGER NOT NULL DEFAULT 0,
        order_index INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS channels_logo (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        url TEXT NOT NULL DEFAULT '',
        cache_url TEXT NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS channels_channelgroup (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        sort_order INTEGER
    );

    CREATE TABLE IF NOT EXISTS channels_channelprofile (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE
    );

    CREATE TABLE IF NOT EXISTS epg_epgsource (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        source_type TEXT NOT NULL DEFAULT 'xmltv',
        url TEXT,
        file_path TEXT,
        is_active INTEGER NOT NULL DEFAULT 1,
        status TEXT NOT NULL DEFAULT 'idle',
        last_message TEXT,
        updated_at TEXT,
        refresh_interval INTEGER NOT NULL DEFAULT 0,
        priority INTEGER NOT NULL DEFAULT 0,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS epg_epgdata (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        epg_source_id INTEGER NOT NULL REFERENCES epg_epgsource(id) ON DELETE CASCADE,
        tvg_id TEXT NOT NULL,
        name TEXT NOT NULL DEFAULT '',
        icon_url TEXT,
        UNIQUE(epg_source_id, tvg_id)
    );

    CREATE TABLE IF NOT EXISTS epg_programdata (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        epg_id INTEGER NOT NULL REFERENCES epg_epgdata(id) ON DELETE CASCADE,
        start_time TEXT NOT NULL,
        end_time TEXT NOT NULL,
        title TEXT NOT NULL DEFAULT '',
        sub_title TEXT NOT NULL DEFAULT '',
        description TEXT NOT NULL DEFAULT '',
        category TEXT NOT NULL DEFAULT '',
        icon_url TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_program_epg_time ON epg_programdata(epg_id, start_time, end_time);

    CREATE TABLE IF NOT EXISTS channels_stream (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL DEFAULT 'Default Stream',
        url TEXT,
        m3u_account_id INTEGER REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        logo_url TEXT,
        tvg_id TEXT,
        current_viewers INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL DEFAULT (datetime('now')),
        channel_group_id INTEGER REFERENCES channels_channelgroup(id) ON DELETE SET NULL,
        stream_profile_id INTEGER REFERENCES core_streamprofile(id) ON DELETE SET NULL,
        stream_hash TEXT UNIQUE,
        is_custom INTEGER NOT NULL DEFAULT 0,
        is_catchup INTEGER NOT NULL DEFAULT 0,
        catchup_days INTEGER NOT NULL DEFAULT 0,
        is_adult INTEGER NOT NULL DEFAULT 0,
        is_radio INTEGER NOT NULL DEFAULT 0,
        stream_stats TEXT NOT NULL DEFAULT '{}',
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_stream_hash ON channels_stream(stream_hash);
    CREATE INDEX IF NOT EXISTS idx_stream_account ON channels_stream(m3u_account_id);

    CREATE TABLE IF NOT EXISTS channels_channel (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        uuid TEXT NOT NULL UNIQUE,
        channel_number REAL,
        name TEXT NOT NULL,
        channel_group_id INTEGER REFERENCES channels_channelgroup(id) ON DELETE SET NULL,
        logo_id INTEGER REFERENCES channels_logo(id) ON DELETE SET NULL,
        tvg_id TEXT,
        epg_data_id INTEGER REFERENCES epg_epgdata(id) ON DELETE SET NULL,
        stream_profile_id INTEGER REFERENCES core_streamprofile(id) ON DELETE SET NULL,
        user_level INTEGER NOT NULL DEFAULT 0,
        auto_created INTEGER NOT NULL DEFAULT 0,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS channels_channelstream (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        channel_id INTEGER NOT NULL REFERENCES channels_channel(id) ON DELETE CASCADE,
        stream_id INTEGER NOT NULL REFERENCES channels_stream(id) ON DELETE CASCADE,
        "order" INTEGER NOT NULL DEFAULT 0,
        UNIQUE(channel_id, stream_id)
    );

    CREATE TABLE IF NOT EXISTS channels_channelprofile_membership (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        channel_profile_id INTEGER NOT NULL REFERENCES channels_channelprofile(id) ON DELETE CASCADE,
        channel_id INTEGER NOT NULL REFERENCES channels_channel(id) ON DELETE CASCADE,
        enabled INTEGER NOT NULL DEFAULT 1,
        UNIQUE(channel_profile_id, channel_id)
    );

    CREATE TABLE IF NOT EXISTS hdhr_hdhrdevice (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        friendly_name TEXT NOT NULL DEFAULT 'Dispatcharr HDHomeRun',
        device_id TEXT NOT NULL DEFAULT '12345678',
        tuner_count INTEGER NOT NULL DEFAULT 10
    );

    CREATE TABLE IF NOT EXISTS channels_recording (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        channel_id INTEGER REFERENCES channels_channel(id) ON DELETE SET NULL,
        title TEXT NOT NULL DEFAULT '',
        start_time TEXT NOT NULL,
        end_time TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'scheduled',
        file_path TEXT,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS vod_vodcategory (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        category_type TEXT NOT NULL DEFAULT 'movie',
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS vod_movie (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        url TEXT,
        category_id INTEGER REFERENCES vod_vodcategory(id) ON DELETE SET NULL,
        m3u_account_id INTEGER REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        stream_id TEXT,
        logo_url TEXT,
        is_adult INTEGER NOT NULL DEFAULT 0,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS vod_series (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        category_id INTEGER REFERENCES vod_vodcategory(id) ON DELETE SET NULL,
        m3u_account_id INTEGER REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        series_id TEXT,
        logo_url TEXT,
        is_adult INTEGER NOT NULL DEFAULT 0,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS vod_episode (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        series_id INTEGER NOT NULL REFERENCES vod_series(id) ON DELETE CASCADE,
        season INTEGER NOT NULL DEFAULT 1,
        episode INTEGER NOT NULL DEFAULT 1,
        name TEXT NOT NULL,
        url TEXT,
        stream_id TEXT,
        custom_properties TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS channels_recurringrecordingrule (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        channel_id INTEGER REFERENCES channels_channel(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        start_time TEXT NOT NULL DEFAULT '00:00',
        end_time TEXT NOT NULL DEFAULT '01:00',
        days_of_week TEXT NOT NULL DEFAULT '[]',
        enabled INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS channels_seriesrule (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        title_pattern TEXT NOT NULL,
        channel_id INTEGER REFERENCES channels_channel(id) ON DELETE SET NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        keep_count INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS connect_integration (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        integration_type TEXT NOT NULL DEFAULT 'webhook',
        url TEXT NOT NULL DEFAULT '',
        secret TEXT NOT NULL DEFAULT '',
        is_active INTEGER NOT NULL DEFAULT 1,
        config TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS connect_eventsubscription (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        integration_id INTEGER NOT NULL REFERENCES connect_integration(id) ON DELETE CASCADE,
        event_type TEXT NOT NULL,
        is_active INTEGER NOT NULL DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS connect_deliverylog (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        integration_id INTEGER REFERENCES connect_integration(id) ON DELETE SET NULL,
        event_type TEXT NOT NULL,
        status_code INTEGER,
        success INTEGER NOT NULL DEFAULT 0,
        payload TEXT NOT NULL DEFAULT '{}',
        error TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS plugins_pluginrepo (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        url TEXT NOT NULL UNIQUE,
        is_active INTEGER NOT NULL DEFAULT 1,
        last_refreshed TEXT
    );

    CREATE TABLE IF NOT EXISTS plugins_plugin (
        key TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        version TEXT NOT NULL DEFAULT '0.1.0',
        description TEXT NOT NULL DEFAULT '',
        enabled INTEGER NOT NULL DEFAULT 0,
        settings TEXT NOT NULL DEFAULT '{}'
    );

    CREATE TABLE IF NOT EXISTS backups_schedule (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        enabled INTEGER NOT NULL DEFAULT 0,
        cron TEXT NOT NULL DEFAULT '0 3 * * *',
        retain_count INTEGER NOT NULL DEFAULT 7
    );

    CREATE TABLE IF NOT EXISTS timeshift_session (
        session_id TEXT PRIMARY KEY,
        channel_id TEXT NOT NULL,
        user_id INTEGER,
        position REAL NOT NULL DEFAULT 0.0,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    "#;

    for stmt in schema.split(';') {
        let trimmed = stmt.trim();
        if !trimmed.is_empty() {
            sqlx::query(trimmed).execute(pool).await?;
        }
    }
    Ok(())
}

async fn seed_defaults(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    // Default UserAgents
    sqlx::query("INSERT OR IGNORE INTO core_useragent (id, name, user_agent, description) VALUES (1, 'Dispatcharr', 'Dispatcharr/0.35.1', 'Default Dispatcharr User-Agent')")
        .execute(pool).await?;
    sqlx::query("INSERT OR IGNORE INTO core_useragent (id, name, user_agent, description) VALUES (2, 'VLC', 'VLC/3.0.20 LibVLC/3.0.20', 'VLC Media Player')")
        .execute(pool).await?;
    sqlx::query("INSERT OR IGNORE INTO core_useragent (id, name, user_agent, description) VALUES (3, 'Chrome', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36', 'Chrome Browser')")
        .execute(pool).await?;

    // Default locked StreamProfiles: Proxy, Redirect, FFmpeg
    let sp_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM core_streamprofile").fetch_one(pool).await?;
    if sp_count.0 == 0 {
        sqlx::query("INSERT INTO core_streamprofile (id, name, command, parameters, locked, is_active) VALUES (1, 'Proxy', '', '', 1, 1)")
            .execute(pool).await?;
        sqlx::query("INSERT INTO core_streamprofile (id, name, command, parameters, locked, is_active) VALUES (2, 'Redirect', '', '', 1, 1)")
            .execute(pool).await?;
        sqlx::query("INSERT INTO core_streamprofile (id, name, command, parameters, locked, is_active) VALUES (3, 'FFmpeg', 'ffmpeg', '-user_agent {userAgent} -i {streamUrl} -c copy -f mpegts pipe:1', 1, 1)")
            .execute(pool).await?;
    }

    // Default OutputProfile
    sqlx::query("INSERT OR IGNORE INTO core_outputprofile (id, name, command, parameters, content_type, locked, is_active) VALUES (1, 'Pass-through', '', '', 'video/mp2t', 1, 1)")
        .execute(pool).await?;

    // Default locked custom M3UAccount
    sqlx::query("INSERT OR IGNORE INTO m3u_m3uaccount (id, name, locked, is_active, account_type) VALUES (1, 'custom', 1, 1, 'STD')")
        .execute(pool).await?;
    sqlx::query("INSERT OR IGNORE INTO m3u_m3uaccountprofile (id, m3u_account_id, name, max_streams, is_active, is_default) VALUES (1, 1, 'custom Default', 0, 1, 1)")
        .execute(pool).await?;

    // Default ChannelProfile
    sqlx::query("INSERT OR IGNORE INTO channels_channelprofile (id, name) VALUES (1, 'Default')")
        .execute(pool).await?;

    // Default CoreSettings
    let defaults = [
        ("m3u_hash_key", "\"name,url\""),
        ("default_stream_profile_id", "1"),
        ("epg_default_days", "3"),
        ("epg_default_prev_days", "1"),
        ("epg_max_days", "14"),
        ("stream_retry_timeout", "5"),
        ("hdhr_tuner_count", "0"),
        ("network_access_m3u_epg", "\"all\""),
    ];
    for (k, v) in defaults {
        sqlx::query("INSERT OR IGNORE INTO core_coresettings (key, value) VALUES (?, ?)")
            .bind(k)
            .bind(v)
            .execute(pool)
            .await?;
    }

    Ok(())
}

/// Columns added since the first release: (table, column, definition).
const ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    ("accounts_user", "avatar_config", "TEXT NOT NULL DEFAULT '{}'"),
    ("accounts_user", "first_name", "TEXT NOT NULL DEFAULT ''"),
    ("accounts_user", "last_name", "TEXT NOT NULL DEFAULT ''"),
    ("core_systemevent", "channel_uuid", "TEXT"),
    ("core_systemevent", "channel_name", "TEXT"),
    ("core_systemnotification", "notification_key", "TEXT"),
    ("core_systemnotification", "action_data", "TEXT NOT NULL DEFAULT '{}'"),
    ("core_systemnotification", "admin_only", "INTEGER NOT NULL DEFAULT 1"),
    ("m3u_m3uaccount", "cron_expression", "TEXT NOT NULL DEFAULT ''"),
    ("m3u_m3uaccount", "last_attempt", "TEXT"),
    ("m3u_m3uaccountprofile", "search_pattern", "TEXT NOT NULL DEFAULT ''"),
    ("m3u_m3uaccountprofile", "replace_pattern", "TEXT NOT NULL DEFAULT ''"),
    ("m3u_m3uaccountprofile", "exp_date", "TEXT"),
    ("m3u_m3ufilter", "custom_properties", "TEXT NOT NULL DEFAULT '{}'"),
    ("epg_epgsource", "username", "TEXT"),
    ("epg_epgsource", "password", "TEXT"),
    ("epg_epgsource", "created_at", "TEXT"),
    ("epg_epgsource", "cron_expression", "TEXT NOT NULL DEFAULT ''"),
    ("epg_epgsource", "last_attempt", "TEXT"),
    ("epg_epgdata", "programs_at", "TEXT"),
    ("epg_programdata", "custom_properties", "TEXT NOT NULL DEFAULT '{}'"),
    ("channels_stream", "is_stale", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_stream", "last_seen", "TEXT"),
    ("channels_stream", "stream_id", "INTEGER"),
    ("channels_stream", "stream_chno", "REAL"),
    ("channels_stream", "stream_stats_updated_at", "TEXT"),
    ("channels_channel", "tvc_guide_stationid", "TEXT"),
    ("channels_channel", "is_adult", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_channel", "is_catchup", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_channel", "catchup_days", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_channel", "is_radio", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_channel", "hidden_from_output", "INTEGER NOT NULL DEFAULT 0"),
    ("channels_channel", "auto_created_by_id", "INTEGER REFERENCES m3u_m3uaccount(id) ON DELETE SET NULL"),
    ("channels_recurringrecordingrule", "start_date", "TEXT"),
    ("channels_recurringrecordingrule", "end_date", "TEXT"),
    ("channels_recurringrecordingrule", "updated_at", "TEXT"),
    ("connect_eventsubscription", "payload_template", "TEXT"),
    ("connect_deliverylog", "response_payload", "TEXT"),
    ("vod_movie", "uuid", "TEXT"),
    ("vod_movie", "description", "TEXT"),
    ("vod_movie", "year", "INTEGER"),
    ("vod_movie", "rating", "TEXT"),
    ("vod_movie", "genre", "TEXT"),
    ("vod_movie", "duration_secs", "INTEGER"),
    ("vod_movie", "tmdb_id", "TEXT"),
    ("vod_movie", "imdb_id", "TEXT"),
    ("vod_movie", "container_extension", "TEXT"),
    ("vod_movie", "created_at", "TEXT"),
    ("vod_movie", "updated_at", "TEXT"),
    ("vod_series", "uuid", "TEXT"),
    ("vod_series", "description", "TEXT"),
    ("vod_series", "year", "INTEGER"),
    ("vod_series", "rating", "TEXT"),
    ("vod_series", "genre", "TEXT"),
    ("vod_series", "tmdb_id", "TEXT"),
    ("vod_series", "imdb_id", "TEXT"),
    ("vod_series", "created_at", "TEXT"),
    ("vod_series", "updated_at", "TEXT"),
    ("vod_episode", "uuid", "TEXT"),
    ("vod_episode", "description", "TEXT"),
    ("vod_episode", "air_date", "TEXT"),
    ("vod_episode", "rating", "TEXT"),
    ("vod_episode", "duration_secs", "INTEGER"),
    ("vod_episode", "logo_url", "TEXT"),
    ("vod_episode", "container_extension", "TEXT"),
];

const ADDED_OBJECTS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS accounts_user_channel_profiles (
        user_id INTEGER NOT NULL REFERENCES accounts_user(id) ON DELETE CASCADE,
        channelprofile_id INTEGER NOT NULL REFERENCES channels_channelprofile(id) ON DELETE CASCADE,
        PRIMARY KEY (user_id, channelprofile_id))",
    "CREATE TABLE IF NOT EXISTS core_notificationdismissal (
        user_id INTEGER NOT NULL REFERENCES accounts_user(id) ON DELETE CASCADE,
        notification_id INTEGER NOT NULL REFERENCES core_systemnotification(id) ON DELETE CASCADE,
        action_taken TEXT, dismissed_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (user_id, notification_id))",
    "CREATE TABLE IF NOT EXISTS channels_channeloverride (
        channel_id INTEGER PRIMARY KEY REFERENCES channels_channel(id) ON DELETE CASCADE,
        name TEXT, channel_number REAL,
        channel_group_id INTEGER REFERENCES channels_channelgroup(id) ON DELETE SET NULL,
        logo_id INTEGER REFERENCES channels_logo(id) ON DELETE SET NULL,
        tvg_id TEXT, tvc_guide_stationid TEXT,
        epg_data_id INTEGER REFERENCES epg_epgdata(id) ON DELETE SET NULL,
        stream_profile_id INTEGER REFERENCES core_streamprofile(id) ON DELETE SET NULL,
        is_radio INTEGER)",
    "CREATE TABLE IF NOT EXISTS channels_channelgroupm3uaccount (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        channel_group_id INTEGER NOT NULL REFERENCES channels_channelgroup(id) ON DELETE CASCADE,
        m3u_account_id INTEGER NOT NULL REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        enabled INTEGER NOT NULL DEFAULT 1, auto_channel_sync INTEGER NOT NULL DEFAULT 0,
        auto_sync_channel_start REAL, auto_sync_channel_end REAL,
        custom_properties TEXT NOT NULL DEFAULT '{}',
        last_seen TEXT, is_stale INTEGER NOT NULL DEFAULT 0,
        UNIQUE(channel_group_id, m3u_account_id))",
    "CREATE TABLE IF NOT EXISTS vod_vodcategoryrelation (
        category_id INTEGER NOT NULL REFERENCES vod_vodcategory(id) ON DELETE CASCADE,
        m3u_account_id INTEGER NOT NULL REFERENCES m3u_m3uaccount(id) ON DELETE CASCADE,
        enabled INTEGER NOT NULL DEFAULT 1, custom_properties TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY (category_id, m3u_account_id))",
    "CREATE INDEX IF NOT EXISTS idx_channelstream_stream ON channels_channelstream(stream_id)",
    "CREATE INDEX IF NOT EXISTS idx_channel_group ON channels_channel(channel_group_id)",
    "CREATE INDEX IF NOT EXISTS idx_channel_logo ON channels_channel(logo_id)",
    "CREATE INDEX IF NOT EXISTS idx_channel_epg ON channels_channel(epg_data_id)",
    "CREATE INDEX IF NOT EXISTS idx_channel_number ON channels_channel(channel_number)",
    "CREATE INDEX IF NOT EXISTS idx_stream_group ON channels_stream(channel_group_id)",
    "CREATE INDEX IF NOT EXISTS idx_membership_channel ON channels_channelprofile_membership(channel_id)",
    "CREATE INDEX IF NOT EXISTS idx_program_start ON epg_programdata(start_time)",
    "CREATE INDEX IF NOT EXISTS idx_epgdata_tvg ON epg_epgdata(tvg_id)",
    // Earlier versions inserted the whole VOD catalogue again on every sync.
    "DELETE FROM vod_movie WHERE stream_id IS NOT NULL AND id NOT IN (SELECT MIN(id) FROM vod_movie GROUP BY m3u_account_id, stream_id)",
    "DELETE FROM vod_series WHERE series_id IS NOT NULL AND id NOT IN (SELECT MIN(id) FROM vod_series GROUP BY m3u_account_id, series_id)",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_vod_movie ON vod_movie(m3u_account_id, stream_id)",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_vod_series ON vod_series(m3u_account_id, series_id)",
    "DROP VIEW IF EXISTS v_channel",
    // Every channel with the user's overrides applied (the `e_` columns).
    "CREATE VIEW v_channel AS SELECT c.*,
        COALESCE(o.name, c.name) AS e_name,
        COALESCE(o.channel_number, c.channel_number) AS e_number,
        COALESCE(o.channel_group_id, c.channel_group_id) AS e_group_id,
        COALESCE(o.logo_id, c.logo_id) AS e_logo_id,
        COALESCE(o.tvg_id, c.tvg_id) AS e_tvg_id,
        COALESCE(o.tvc_guide_stationid, c.tvc_guide_stationid) AS e_tvc,
        COALESCE(o.epg_data_id, c.epg_data_id) AS e_epg_id,
        COALESCE(o.stream_profile_id, c.stream_profile_id) AS e_profile_id,
        COALESCE(o.is_radio, c.is_radio) AS e_is_radio,
        o.channel_id IS NOT NULL AS has_override,
        o.channel_number IS NOT NULL AS number_overridden
      FROM channels_channel c LEFT JOIN channels_channeloverride o ON o.channel_id = c.id",
];

/// Bring an existing database up to date. Only adds; safe to run repeatedly.
async fn upgrade_schema(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    // The view must not refer to a table while its columns change.
    sqlx::query("DROP VIEW IF EXISTS v_channel").execute(&mut *tx).await?;
    let mut added = std::collections::HashSet::new();
    for (table, column, def) in ADDED_COLUMNS {
        let has: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?")
            .bind(table)
            .bind(column)
            .fetch_one(&mut *tx)
            .await?;
        if has == 0 {
            sqlx::query(&format!("ALTER TABLE {table} ADD COLUMN {column} {def}")).execute(&mut *tx).await?;
            added.insert(format!("{table}.{column}"));
        }
    }
    for sql in ADDED_OBJECTS {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    // Link provider groups to their accounts, as a refresh now does.
    sqlx::query(
        "INSERT OR IGNORE INTO channels_channelgroupm3uaccount (channel_group_id, m3u_account_id, last_seen)
         SELECT DISTINCT channel_group_id, m3u_account_id, datetime('now') FROM channels_stream
         WHERE channel_group_id IS NOT NULL AND m3u_account_id IS NOT NULL",
    )
    .execute(&mut *tx)
    .await?;
    if added.contains("channels_stream.last_seen") {
        sqlx::query("UPDATE channels_stream SET last_seen = updated_at").execute(&mut *tx).await?;
    }
    if added.contains("epg_programdata.custom_properties") {
        // Rows from before this version hold raw XMLTV times and never matched a lookup.
        sqlx::query("DELETE FROM epg_programdata WHERE start_time NOT LIKE '____-__-__ __:__:__'").execute(&mut *tx).await?;
        sqlx::query("UPDATE epg_epgsource SET updated_at = NULL").execute(&mut *tx).await?;
    }
    if added.contains("m3u_m3uaccount.cron_expression") {
        // A refresh interrupted by a restart must not stay "in progress".
        sqlx::query("UPDATE m3u_m3uaccount SET status = 'idle' WHERE locked = 1").execute(&mut *tx).await?;
    }
    tx.commit().await?;
    for sql in [
        "UPDATE m3u_m3uaccount SET status = 'idle' WHERE status IN ('fetching','parsing')",
        "UPDATE epg_epgsource SET status = 'idle' WHERE status IN ('fetching','parsing')",
        // Provider connections are counted per account profile.
        "INSERT INTO m3u_m3uaccountprofile (m3u_account_id, name, max_streams, is_active, is_default)
         SELECT id, name || ' Default', max_streams, 1, 1 FROM m3u_m3uaccount a WHERE NOT EXISTS (SELECT 1 FROM m3u_m3uaccountprofile p WHERE p.m3u_account_id=a.id AND p.is_default=1)",
        "UPDATE vod_movie SET uuid = lower(hex(randomblob(16))) WHERE uuid IS NULL",
        "UPDATE vod_series SET uuid = lower(hex(randomblob(16))) WHERE uuid IS NULL",
        "UPDATE vod_episode SET uuid = lower(hex(randomblob(16))) WHERE uuid IS NULL",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    Ok(())
}

/// Create the grouped settings rows the web UI edits, carrying over the
/// single-value settings older versions used.
async fn seed_settings(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let old: std::collections::HashMap<String, serde_json::Value> =
        sqlx::query_as::<_, (String, String)>("SELECT key, value FROM core_coresettings")
            .fetch_all(pool)
            .await?
            .into_iter()
            .filter_map(|(k, v)| Some((k, serde_json::from_str(&v).ok()?)))
            .collect();
    for (key, _) in crate::settings::GROUPS {
        if old.contains_key(*key) || *key == "network_access" {
            continue;
        }
        let mut v = crate::settings::defaults(key);
        let mut carry = |field: &str, from: &str| {
            if let Some(x) = old.get(from).filter(|x| !x.is_null()) {
                v[field] = x.clone();
            }
        };
        match *key {
            "stream_settings" => {
                carry("default_stream_profile", "default_stream_profile_id");
                carry("m3u_hash_key", "m3u_hash_key");
                carry("hdhr_tuner_count", "hdhr_tuner_count");
            }
            "proxy_settings" => carry("stream_retry_timeout", "stream_retry_timeout"),
            _ => {}
        }
        sqlx::query("INSERT OR IGNORE INTO core_coresettings (key, value) VALUES (?, ?)")
            .bind(key)
            .bind(v.to_string())
            .execute(pool)
            .await?;
    }
    sqlx::query("INSERT OR IGNORE INTO core_coresettings (key, value) VALUES ('network_access', '{}')").execute(pool).await?;
    Ok(())
}
