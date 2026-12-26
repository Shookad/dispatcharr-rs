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
        .foreign_keys(true);

    let pool = SqlitePoolOptions::new()
        .max_connections(16)
        .connect_with(opts)
        .await?;

    run_migrations(&pool).await?;
    seed_defaults(&pool).await?;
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
