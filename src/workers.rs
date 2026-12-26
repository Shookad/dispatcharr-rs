//! Background work: refreshes, scheduled backups, recordings, live statistics.

use axum::extract::State;
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use std::time::Duration as Wait;

use crate::api::{platform_api, proxy_api, vod_api};
use crate::auth::AuthUser;
use crate::sqlj::*;
use crate::state::AppState;
use crate::{dvr, epg_import, events, m3u_refresh, relay, schedule};

pub fn spawn_all(state: AppState) {
    tokio::spawn(dvr::run(state.clone()));

    let s = state.clone();
    tokio::spawn(async move {
        let mut t = tokio::time::interval(Wait::from_secs(5));
        let mut busy = false;
        loop {
            t.tick().await;
            relay::reap(&s);
            let now = !s.channel_streams.is_empty() || !s.relays.is_empty();
            // One more message after the last stream ends clears the page.
            if now || busy {
                proxy_api::push_stats(&s).await;
            }
            busy = now;
        }
    });

    let s = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Wait::from_secs(20)).await;
        let mut last_minute = 0;
        loop {
            let now = Utc::now();
            let minute = now.timestamp() / 60;
            if minute != last_minute {
                last_minute = minute;
                minute_tick(&s, now).await;
            }
            tokio::time::sleep(Wait::from_secs(10)).await;
        }
    });

    let s = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Wait::from_secs(60)).await;
        loop {
            check_upstream(&s).await;
            vod_api::sync_enabled(&s).await;
            tokio::time::sleep(Wait::from_secs(24 * 3600)).await;
        }
    });
}

/// Is a source due? A cron expression wins over the interval in hours.
/// `last_attempt` keeps a failing source from being retried every minute.
fn due(r: &Value, now: chrono::DateTime<Utc>, tz: chrono_tz::Tz) -> bool {
    let cron = text(r, "cron").trim();
    if !cron.is_empty() {
        return schedule::due(cron, now, tz);
    }
    let h = r["hours"].as_i64().unwrap_or(0);
    if h <= 0 {
        return false;
    }
    let t = |k: &str| parse_time(text(r, k));
    let done = t("done").is_none_or(|t| now - t >= Duration::hours(h));
    done && t("tried").is_none_or(|t| now - t >= Duration::hours(h).min(Duration::hours(1)))
}

async fn minute_tick(s: &AppState, now: chrono::DateTime<Utc>) {
    let tz = schedule::time_zone(s).await;
    for r in rows(&s.db, "SELECT id, cron_expression AS cron, refresh_interval AS hours, updated_at AS done, last_attempt AS tried FROM m3u_m3uaccount WHERE is_active=1 AND locked=0", &[]).await.unwrap_or_default() {
        if due(&r, now, tz) {
            let (s, id) = (s.clone(), r["id"].as_i64().unwrap_or(0));
            tokio::spawn(async move { let _ = m3u_refresh::refresh(&s, id).await; });
        }
    }
    for r in rows(&s.db, "SELECT id, cron_expression AS cron, refresh_interval AS hours, updated_at AS done, last_attempt AS tried FROM epg_epgsource WHERE is_active=1 AND source_type='xmltv'", &[]).await.unwrap_or_default() {
        if due(&r, now, tz) {
            let (s, id) = (s.clone(), r["id"].as_i64().unwrap_or(0));
            tokio::spawn(async move { let _ = epg_import::import(&s, id).await; });
        }
    }
    let b = platform_api::schedule(s).await;
    if truthy(&b["enabled"]) && schedule::due(text(&b, "cron"), now, tz) {
        match platform_api::backup_now(s).await {
            Ok((name, _)) => {
                tracing::info!("scheduled backup written: {name}");
                if let Some(keep) = b["retain_count"].as_i64().filter(|k| *k > 0) {
                    platform_api::prune_backups(s, keep as usize).await;
                }
            }
            Err(e) => events::notify(s, "backup-failed", "error", "Scheduled backup failed", &e).await,
        }
    }
    drop_folders(s).await;
    epg_import::load_missing_later(s);
}

/// Playlists and guides placed in `<data>/m3us` and `<data>/epgs` become
/// sources; a changed file is imported again.
async fn drop_folders(s: &AppState) {
    let auto = truthy(&crate::settings::group(s, "system_settings").await["auto_import_mapped_files"]);
    for (dir, table, ends, extra) in [
        ("m3us", "m3u_m3uaccount", &[".m3u", ".m3u8"][..], ("account_type", "STD")),
        ("epgs", "epg_epgsource", &[".xml", ".gz"], ("source_type", "xmltv")),
    ] {
        let dir = s.data_dir.join(dir);
        let Ok(mut l) = tokio::fs::read_dir(&dir).await else {
            let _ = tokio::fs::create_dir_all(&dir).await;
            continue;
        };
        while let Ok(Some(f)) = l.next_entry().await {
            let name = f.file_name().to_string_lossy().into_owned();
            let Ok(m) = f.metadata().await else { continue };
            let Ok(changed) = m.modified().map(chrono::DateTime::<Utc>::from) else { continue };
            // A file changed moments ago may still be being written.
            if !m.is_file() || !ends.iter().any(|e| name.ends_with(e)) || Utc::now() - changed < Duration::seconds(6) {
                continue;
            }
            let path = json!(f.path().to_string_lossy());
            let known = match row(&s.db, &format!("SELECT id, is_active, COALESCE(last_attempt, updated_at) AS at FROM {table} WHERE file_path=?"), &[path.clone()]).await {
                Ok(k) => k,
                Err(_) => continue,
            };
            let id = match known {
                Some(k) if !truthy(&k["is_active"]) || parse_time(text(&k, "at")).is_some_and(|t| t > changed) => continue,
                Some(k) => k["id"].as_i64().unwrap_or(0),
                None => {
                    let new = exec(&s.db, &format!("INSERT INTO {table} (name, file_path, is_active, {}) VALUES (?,?,?,?)", extra.0), &[json!(name), path, json!(auto as i64), json!(extra.1)]).await;
                    let Ok((_, id)) = new else { continue };
                    if table == "m3u_m3uaccount" {
                        let _ = exec(&s.db, "INSERT INTO m3u_m3uaccountprofile (m3u_account_id, name, is_default) VALUES (?,?,1)", &[json!(id), json!(format!("{name} Default"))]).await;
                    }
                    if !auto {
                        continue;
                    }
                    id
                }
            };
            let s = s.clone();
            if table == "m3u_m3uaccount" {
                s.emit_ws_event("m3u_file", json!({ "filename": name }));
                tokio::spawn(async move { let _ = m3u_refresh::refresh(&s, id).await; });
            } else {
                s.emit_ws_event("epg_file", json!({ "filename": name }));
                tokio::spawn(async move { let _ = epg_import::import(&s, id).await; });
            }
        }
    }
}

/// Tell admins about a new release of the original project.
pub async fn check_upstream(state: &AppState) -> Value {
    let current = "0.35.1";
    let get = async {
        let r = state.http.get("https://api.github.com/repos/Dispatcharr/Dispatcharr/releases/latest").timeout(Wait::from_secs(20)).header("Accept", "application/vnd.github+json").send().await.map_err(|e| e.without_url().to_string())?;
        if !r.status().is_success() {
            return Err(format!("GitHub answered {}", r.status()));
        }
        r.json::<Value>().await.map_err(|e| e.without_url().to_string())
    };
    let v = match get.await {
        Ok(v) => v,
        Err(e) => return json!({ "current": current, "update_available": false, "error": e }),
    };
    let latest = text(&v, "tag_name").trim_start_matches('v').to_string();
    let num = |s: &str| s.split('.').map(|p| p.parse::<u32>().unwrap_or(0)).collect::<Vec<_>>();
    let newer = !latest.is_empty() && num(&latest) > num(current);
    let url = v["html_url"].as_str().unwrap_or("https://github.com/Dispatcharr/Dispatcharr/releases");
    if newer {
        events::notify(state, "upstream-release", "info", &format!("Dispatcharr v{latest} has been released"), &format!("This server follows v{current} of the original. Release notes: {url}")).await;
    }
    json!({ "current": current, "latest": latest, "update_available": newer, "url": url })
}
pub async fn upstream_update(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    ok(check_upstream(&state).await)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refresh_times() {
        let now = parse_time("2026-12-25T12:00:00Z").unwrap();
        let d = |v: Value| due(&v, now, chrono_tz::Tz::UTC);
        assert!(d(json!({ "hours": 6 })));
        assert!(!d(json!({ "hours": 0 })));
        assert!(!d(json!({ "hours": 6, "done": "2026-12-25 08:00:00" })));
        assert!(d(json!({ "hours": 6, "done": "2026-12-25 05:00:00", "tried": "2026-12-25 10:00:00" })));
        assert!(!d(json!({ "hours": 6, "done": "2026-12-25 05:00:00", "tried": "2026-12-25 11:50:00" })));
        assert!(d(json!({ "hours": 0, "cron": "0 12 * * *" })));
        assert!(!d(json!({ "hours": 6, "cron": "0 13 * * *" })));
    }
}
