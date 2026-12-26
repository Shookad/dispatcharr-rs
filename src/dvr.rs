//! Recording engine: starts due recordings, turns recurring and series rules
//! into recordings, and stores the results.

use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::process::Command;

use crate::sqlj::*;
use crate::state::AppState;
use crate::{events, schedule, settings};

/// While recording, HLS parts are kept here; they can be watched meanwhile.
pub fn work_dir(state: &AppState, id: i64) -> PathBuf {
    state.data_dir.join("recordings").join(format!(".rec_{id}"))
}

fn channel_of(r: &Value) -> Option<(String, String)> {
    Some((r["uuid"].as_str()?.to_string(), r["channel_name"].as_str().unwrap_or("").to_string()))
}

const REC: &str = r#"SELECT r.id, r.title, r.start_time, r.end_time, r.status, r.custom_properties AS "j:cp", v.uuid, v.e_name AS channel_name
  FROM channels_recording r LEFT JOIN v_channel v ON v.id=r.channel_id"#;

pub async fn run(state: AppState) {
    // Recordings cut off by a restart go on if their time is not over.
    let _ = exec(&state.db, "UPDATE channels_recording SET status='scheduled' WHERE status='recording' AND end_time>?", &[json!(now_db())]).await;
    for r in rows(&state.db, &format!("{REC} WHERE r.status='recording'"), &[]).await.unwrap_or_default() {
        let st = state.clone();
        tokio::spawn(async move { finish(&st, &r, "interrupted", Some("The server was restarted during the recording")).await });
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
    let mut last_rules: Option<DateTime<Utc>> = None;
    loop {
        tick.tick().await;
        let now = json!(now_db());
        let _ = exec(&state.db, "UPDATE channels_recording SET status='failed', custom_properties=json_set(custom_properties,'$.interrupted_reason','The server was not running at that time') WHERE status='scheduled' AND end_time<=?", &[now.clone()]).await;
        for r in rows(&state.db, &format!("{REC} WHERE r.status='scheduled' AND r.start_time<=? AND r.end_time>?"), &[now.clone(), now]).await.unwrap_or_default() {
            let id = r["id"].as_i64().unwrap_or(0);
            if exec(&state.db, "UPDATE channels_recording SET status='recording' WHERE id=? AND status='scheduled'", &[json!(id)]).await.map(|x| x.0).unwrap_or(0) == 1 {
                let st = state.clone();
                tokio::spawn(async move { record(st, r).await });
            }
        }
        if last_rules.is_none_or(|t| Utc::now() - t > Duration::minutes(30)) {
            last_rules = Some(Utc::now());
            for id in ids(&state.db, "SELECT id FROM channels_recurringrecordingrule WHERE enabled=1", &[]).await.unwrap_or_default() {
                let _ = sync_rule(&state, id, false).await;
            }
            let _ = evaluate(&state, None).await;
        }
    }
}

async fn record(state: AppState, r: Value) {
    let id = r["id"].as_i64().unwrap_or(0);
    let Some(uuid) = r["uuid"].as_str() else {
        return finish(&state, &r, "failed", Some("The channel no longer exists")).await;
    };
    let dir = work_dir(&state, id);
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return finish(&state, &r, "failed", Some("The recordings folder is not writable")).await;
    }
    state.emit_ws_event("recording_started", json!({ "recording_id": id, "channel": r["channel_name"] }));
    events::emit(&state, "recording_start", channel_of(&r), json!({ "recording_id": id, "title": r["title"] }));

    let url = format!("http://127.0.0.1:{}/proxy/ts/stream/{uuid}", state.port);
    let mut outcome = "completed";
    'attempts: loop {
        // Going through our own proxy shares the provider connection with
        // viewers and keeps failover and connection limits.
        let child = Command::new("ffmpeg")
            .args(["-hide_banner", "-loglevel", "error", "-nostdin", "-fflags", "+genpts+discardcorrupt", "-user_agent", "Dispatcharr-DVR", "-i", &url])
            .args(["-map", "0:v?", "-map", "0:a?", "-c", "copy", "-f", "hls", "-hls_time", "6", "-hls_list_size", "0", "-hls_flags", "append_list+omit_endlist", "-hls_segment_filename"])
            .arg(dir.join("seg_%05d.ts"))
            .arg(dir.join("index.m3u8"))
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn();
        let Ok(mut child) = child else {
            return finish(&state, &r, "failed", Some("FFmpeg could not be started")).await;
        };
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            // The end time and status can change while recording (extend, stop, delete).
            let cur = match row(&state.db, "SELECT status, end_time FROM channels_recording WHERE id=?", &[json!(id)]).await {
                Ok(Some(c)) => c,
                Ok(None) => {
                    let _ = child.kill().await;
                    let _ = tokio::fs::remove_dir_all(&dir).await;
                    return;
                }
                Err(_) => continue,
            };
            let stopped = cur["status"] != "recording";
            if stopped || text(&cur, "end_time") <= now_db().as_str() {
                if stopped {
                    outcome = "stopped";
                }
                terminate(&mut child).await;
                break 'attempts;
            }
            if matches!(child.try_wait(), Ok(Some(_)) | Err(_)) {
                tokio::time::sleep(std::time::Duration::from_secs(4)).await;
                continue 'attempts;
            }
        }
    }
    finish(&state, &r, outcome, None).await;
}

/// Ask FFmpeg to stop, so that it completes the last part.
async fn terminate(child: &mut tokio::process::Child) {
    use tokio::io::AsyncWriteExt;
    if let Some(mut i) = child.stdin.take() {
        let _ = i.write_all(b"q").await;
    }
    if let Some(pid) = child.id() {
        let _ = Command::new("kill").args(["-INT", &pid.to_string()]).status().await;
    }
    if tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await.is_err() {
        let _ = child.kill().await;
    }
}

/// Join the parts into one file and record the outcome.
async fn finish(state: &AppState, r: &Value, outcome: &str, reason: Option<&str>) {
    let id = r["id"].as_i64().unwrap_or(0);
    let dir = work_dir(state, id);
    let list = dir.join("index.m3u8");
    let (mut status, mut reason, mut file) = (outcome, reason.map(str::to_string), None);
    if let Ok(mut t) = tokio::fs::read_to_string(&list).await {
        if !t.contains("#EXT-X-ENDLIST") {
            t += "#EXT-X-ENDLIST\n";
            let _ = tokio::fs::write(&list, t).await;
        }
        let out = target(state, r).await;
        let ok = match out.parent() { Some(p) => tokio::fs::create_dir_all(p).await.is_ok(), None => false }
            && Command::new("ffmpeg")
                .args(["-hide_banner", "-loglevel", "error", "-nostdin", "-y", "-fflags", "+genpts+igndts", "-allowed_extensions", "ALL", "-i"])
                .arg(&list)
                .args(["-map", "0:v?", "-map", "0:a?", "-c", "copy"])
                .arg(&out)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .is_ok_and(|s| s.success())
            && tokio::fs::metadata(&out).await.is_ok_and(|m| m.len() > 0);
        if ok {
            file = Some(out.to_string_lossy().into_owned());
            let _ = tokio::fs::remove_dir_all(&dir).await;
        } else {
            let _ = tokio::fs::remove_file(&out).await;
            status = "failed";
            reason = Some(format!("The parts could not be joined; they are kept in {}", dir.display()));
        }
    } else {
        let _ = tokio::fs::remove_dir_all(&dir).await;
        if status != "stopped" {
            status = "failed";
        }
        reason = reason.or(Some("No data was received from the channel".into()));
    }
    let name = file.as_deref().and_then(|f| Path::new(f).file_name()).map(|f| f.to_string_lossy().into_owned());
    let _ = exec(
        &state.db,
        "UPDATE channels_recording SET status=?, file_path=?, custom_properties=json_set(custom_properties,'$.interrupted_reason',?,'$.file_name',?,'$.ended_at',?) WHERE id=?",
        &[json!(status), json!(file), json!(reason), json!(name), json!(iso(Utc::now())), json!(id)],
    )
    .await;
    state.emit_ws_event("recording_ended", json!({ "recording_id": id, "channel": r["channel_name"], "status": status }));
    events::emit(state, "recording_end", channel_of(r), json!({ "recording_id": id, "title": r["title"], "status": status, "reason": reason }));
}

/// Fill a path template such as `TV_Shows/{show}/S{season:02d}E{episode:02d}.mkv`.
pub fn fill(template: &str, vars: &[(&str, String)]) -> String {
    let re = regex::Regex::new(r"\{(\w+)(?::0?(\d+)d)?\}").expect("valid regex");
    let clean = |s: &str| s.chars().map(|c| if c.is_control() || "/\\:*?\"<>|".contains(c) { ' ' } else { c }).collect::<String>().split_whitespace().collect::<Vec<_>>().join(" ");
    let full = re.replace_all(template, |c: &regex::Captures| {
        let v = vars.iter().find(|(k, _)| *k == &c[1]).map(|(_, v)| clean(v)).unwrap_or_default();
        let w: usize = c.get(2).and_then(|w| w.as_str().parse().ok()).unwrap_or(0).min(10);
        if w > 0 && !v.is_empty() { format!("{v:0>w$}") } else { v }
    });
    // No component may be empty, hidden or lead out of the folder.
    full.split('/')
        .map(|p| p.replace("()", "").trim().trim_start_matches(['.', ' ']).chars().take(180).collect::<String>())
        .map(|p| if p == "mkv" { "Recording.mkv".into() } else { p })
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

async fn target(state: &AppState, r: &Value) -> PathBuf {
    let s = settings::group(state, "dvr_settings").await;
    let p = &r["cp"]["program"];
    let pp = &p["custom_properties"];
    let any = |k: &str| [&p[k], &pp[k], &r["cp"][k]].into_iter().find(|v| !v.is_null()).map(|v| v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string())).unwrap_or_default();
    let title = Some(any("title")).filter(|t| !t.is_empty()).unwrap_or_else(|| text(r, "title").to_string());
    let title = if title.is_empty() { text(r, "channel_name").to_string() } else { title };
    let start = parse_time(text(r, "start_time")).unwrap_or_else(Utc::now).with_timezone(&schedule::time_zone(state).await);
    let (season, episode) = (any("season"), any("episode"));
    let year = Some(any("date").chars().take(4).collect::<String>()).filter(|y| y.len() == 4).unwrap_or_else(|| start.format("%Y").to_string());
    let movie = pp["categories"].as_array().into_iter().flatten().filter_map(Value::as_str).any(|c| c.to_lowercase().contains("movie") || c.eq_ignore_ascii_case("film"));
    let full = !season.is_empty() && !episode.is_empty();
    let vars = [
        ("show", title.clone()), ("title", title), ("season", season), ("episode", episode), ("year", year), ("sub_title", any("sub_title")), ("channel", text(r, "channel_name").to_string()),
        ("start", start.format("%Y%m%d_%H%M%S").to_string()), ("end", parse_time(text(r, "end_time")).map(|e| e.with_timezone(&start.timezone()).format("%Y%m%d_%H%M%S").to_string()).unwrap_or_default()),
    ];
    let key = match (movie, full) { (true, _) => "movie_template", (_, true) => "tv_template", _ => "tv_fallback_template" };
    let mut rel = fill(s[key].as_str().unwrap_or(""), &vars);
    if rel.is_empty() { rel = format!("recording_{}", r["id"]); }
    if ![".mkv", ".ts", ".mp4"].iter().any(|e| rel.ends_with(e)) { rel += ".mkv"; }
    let base = state.data_dir.join("recordings").join(rel);
    let (stem, ext) = (base.with_extension(""), base.extension().map(|e| e.to_string_lossy().into_owned()).unwrap_or_default());
    let mut out = base;
    let mut n = 2;
    while out.exists() {
        out = PathBuf::from(format!("{} ({n}).{ext}", stem.display()));
        n += 1;
    }
    out
}

/// Create a recording. Guide-based ones get the configured extra minutes.
pub async fn add(state: &AppState, channel: i64, start: DateTime<Utc>, end: DateTime<Utc>, cp: Value) -> Result<i64, ApiErr> {
    let title = cp["program"]["title"].as_str().or(cp["rule"]["name"].as_str()).unwrap_or("").to_string();
    let (mut start, mut end) = (start, end);
    if cp["program"].is_object() && cp["rule"]["type"] != "recurring" {
        let s = settings::group(state, "dvr_settings").await;
        let m = |k: &str| Duration::minutes(as_int(&s[k]).unwrap_or(0).clamp(0, 240));
        start -= m("pre_offset_minutes");
        end += m("post_offset_minutes");
    }
    let id = exec(&state.db, "INSERT INTO channels_recording (channel_id, title, start_time, end_time, status, custom_properties) VALUES (?,?,?,?,'scheduled',?)",
        &[json!(channel), json!(title), json!(db_time(start)), json!(db_time(end)), cp]).await?.1;
    Ok(id)
}

// ---------------------------------------------------------- recurring rules

pub fn times(rule: &Value) -> Option<(NaiveTime, NaiveTime)> {
    let t = |k: &str| { let s = text(rule, k); NaiveTime::parse_from_str(s, "%H:%M:%S").or_else(|_| NaiveTime::parse_from_str(s, "%H:%M")).ok() };
    Some((t("start_time")?, t("end_time")?))
}

/// Upcoming (start, end) pairs for a rule. An end before the start is the next day.
fn occurrences(rule: &Value, now: DateTime<Utc>, tz: chrono_tz::Tz, days: i64) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let Some((a, b)) = times(rule) else { return vec![] };
    let wanted = int_list(rule.get("days"));
    let date = |k: &str| NaiveDate::parse_from_str(text(rule, k).get(..10).unwrap_or(""), "%Y-%m-%d").ok();
    let (from, to) = (date("start_date"), date("end_date"));
    let today = now.with_timezone(&tz).date_naive();
    (-1..days)
        .filter_map(|i| {
            let d = today + Duration::days(i);
            if !wanted.contains(&(d.weekday().num_days_from_monday() as i64)) || from.is_some_and(|f| d < f) || to.is_some_and(|t| d > t) {
                return None;
            }
            let end_day = if b <= a { d + Duration::days(1) } else { d };
            let s = tz.from_local_datetime(&d.and_time(a)).earliest()?.with_timezone(&Utc);
            let e = tz.from_local_datetime(&end_day.and_time(b)).earliest()?.with_timezone(&Utc);
            (e > now).then_some((s, e))
        })
        .collect()
}

/// Bring the future recordings of a rule in line with it.
pub async fn sync_rule(state: &AppState, id: i64, reset: bool) -> Result<usize, ApiErr> {
    if reset {
        exec(&state.db, "DELETE FROM channels_recording WHERE status='scheduled' AND json_extract(custom_properties,'$.rule.type')='recurring' AND json_extract(custom_properties,'$.rule.id')=?", &[json!(id)]).await?;
    }
    let Some(rule) = row(&state.db, r#"SELECT id, channel_id, name, start_time, end_time, days_of_week AS "j:days", start_date, end_date FROM channels_recurringrecordingrule WHERE id=? AND enabled=1"#, &[json!(id)]).await? else { return Ok(0) };
    let Some(ch) = rule["channel_id"].as_i64() else { return Ok(0) };
    let mut n = 0;
    for (s, e) in occurrences(&rule, Utc::now(), schedule::time_zone(state).await, 14) {
        if int(&state.db, "SELECT COUNT(*) FROM channels_recording WHERE start_time=? AND json_extract(custom_properties,'$.rule.type')='recurring' AND json_extract(custom_properties,'$.rule.id')=?", &[json!(db_time(s)), json!(id)]).await? == 0 {
            let name = if text(&rule, "name").is_empty() { "Recurring recording" } else { text(&rule, "name") };
            add(state, ch, s, e, json!({ "rule": { "type": "recurring", "id": id, "name": name }, "program": { "title": name } })).await?;
            n += 1;
        }
    }
    if n > 0 || reset {
        state.emit_ws_event("recordings_refreshed", json!({ "scheduled": n }));
    }
    Ok(n)
}

// ------------------------------------------------------------- series rules

pub async fn rules(state: &AppState) -> Vec<Value> {
    settings::group(state, "dvr_settings").await["series_rules"].as_array().cloned().unwrap_or_default()
}

fn is_new(cp: &Value, untagged: bool) -> bool {
    truthy(&cp["new"]) || truthy(&cp["premiere"]) || (untagged && !truthy(&cp["previously_shown"]))
}

/// Upcoming programmes (7 days) that a series rule selects.
pub async fn matches(state: &AppState, rule: &Value, limit: usize) -> Result<Vec<Value>, ApiErr> {
    let now = Utc::now();
    let (mut w, mut p) = (vec!["p.end_time>? AND p.start_time<=?".to_string()], vec![json!(db_time(now)), json!(db_time(now + Duration::days(7)))]);
    let (title, desc, tvg) = (text(rule, "title").trim(), text(rule, "description").trim(), text(rule, "tvg_id").trim());
    if title.is_empty() && desc.is_empty() {
        return Err(ApiErr::bad("A title or description is required"));
    }
    if !tvg.is_empty() {
        w.push("d.tvg_id=?".into());
        p.push(json!(tvg));
    }
    if let Some(s) = rule.get("epg_source_id").and_then(as_int) {
        w.push(format!("d.epg_source_id={s}"));
    }
    for (col, v, mode) in [("p.title", title, rule["title_mode"].as_str().unwrap_or("exact")), ("p.description", desc, rule["description_mode"].as_str().unwrap_or("contains"))] {
        if v.is_empty() { continue; }
        if mode == "exact" {
            w.push(format!("{col}=? COLLATE NOCASE"));
            p.push(json!(v));
        } else {
            let (s, x) = crate::api::epg_api::text_query(col, v, mode == "regex", mode == "search").map_err(|e| ApiErr::bad(format!("Invalid pattern: {e}")))?;
            w.push(s);
            p.extend(x);
        }
    }
    let mut out = rows(
        &state.db,
        &format!(
            r#"SELECT p.id, p.epg_id, d.tvg_id, d.epg_source_id, p.title, p.sub_title, p.description, p.start_time AS "t:start_time", p.end_time AS "t:end_time", p.custom_properties AS "j:cp"
             FROM epg_programdata p JOIN epg_epgdata d ON d.id=p.epg_id WHERE {} ORDER BY p.start_time, p.id LIMIT {}"#,
            w.join(" AND "),
            limit * 4
        ),
        &p,
    )
    .await?;
    let new_only = rule["mode"] == "new";
    let untagged = new_only && truthy(&rule["untagged_is_new"]);
    for m in &mut out {
        m["season"] = m["cp"]["season"].clone();
        m["episode"] = m["cp"]["episode"].clone();
        m["is_new"] = json!(is_new(&m["cp"], untagged));
    }
    out.retain(|m| !new_only || m["is_new"] == true);
    Ok(out)
}

/// The same episode is recorded once, whichever airing comes first.
fn identity(p: &Value) -> Option<String> {
    let cp = if p["cp"].is_object() { &p["cp"] } else { &p["custom_properties"] };
    let show = text(p, "title").trim().to_lowercase();
    let part = match (&cp["season"], &cp["episode"]) {
        (s, e) if !s.is_null() && !e.is_null() => format!("s{s}e{e}"),
        _ => [text(cp, "onscreen_episode"), text(p, "sub_title")].into_iter().find(|t| !t.trim().is_empty())?.trim().to_lowercase(),
    };
    Some(format!("{show}|{part}"))
}

pub async fn evaluate(state: &AppState, tvg: Option<&str>) -> Result<usize, ApiErr> {
    let list: Vec<Value> = rules(state).await.into_iter().filter(|r| tvg.is_none_or(|t| text(r, "tvg_id") == t)).collect();
    if list.is_empty() {
        return Ok(0);
    }
    let Some(_busy) = state.begin("series-rules") else { return Ok(0) };
    let old = rows(&state.db, r#"SELECT custom_properties AS "j:cp" FROM channels_recording WHERE status<>'failed'"#, &[]).await?;
    let mut have: std::collections::HashSet<String> = old.iter().filter_map(|r| identity(&r["cp"]["program"])).collect();
    let mut airings: std::collections::HashSet<String> = old.iter().map(|r| format!("{}|{}", text(&r["cp"]["program"], "tvg_id"), text(&r["cp"]["program"], "start_time"))).collect();
    let mut n = 0;
    for rule in list {
        for m in matches(state, &rule, 250).await.unwrap_or_default() {
            let (Some(s), Some(e)) = (parse_time(text(&m, "start_time")), parse_time(text(&m, "end_time"))) else { continue };
            let air = format!("{}|{}", text(&m, "tvg_id"), text(&m, "start_time"));
            let ep = identity(&m);
            if airings.contains(&air) || ep.as_ref().is_some_and(|i| have.contains(i)) {
                continue;
            }
            let ch = match rule.get("channel_id").and_then(as_int) {
                Some(c) => Some(c),
                None => ids(&state.db, "SELECT id FROM v_channel WHERE e_epg_id=? AND hidden_from_output=0 ORDER BY e_number NULLS LAST, id LIMIT 1", &[m["epg_id"].clone()]).await?.pop(),
            };
            let Some(ch) = ch else { continue };
            let cp = json!({
                "program": { "id": m["id"], "tvg_id": m["tvg_id"], "epg_source_id": m["epg_source_id"], "title": m["title"], "sub_title": m["sub_title"], "description": m["description"],
                             "start_time": m["start_time"], "end_time": m["end_time"], "custom_properties": m["cp"] },
                "rule": { "type": "series", "mode": rule["mode"], "tvg_id": rule["tvg_id"], "title": rule["title"] },
                "season": m["season"], "episode": m["episode"], "poster_url": m["cp"]["icon"],
            });
            if add(state, ch, s, e, cp).await.is_ok() {
                n += 1;
                airings.insert(air);
                have.extend(ep);
            }
        }
    }
    if n > 0 {
        state.emit_ws_event("recordings_refreshed", json!({ "scheduled": n }));
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn templates() {
        let v = [("show", "A/B: ../C".to_string()), ("season", "2".into()), ("episode", "11".into()), ("year", String::new())];
        assert_eq!(fill("TV_Shows/{show}/S{season:02d}E{episode:02d}.mkv", &v), "TV_Shows/A B .. C/S02E11.mkv");
        assert_eq!(fill("../../{show} ({year}).mkv", &[("show", "..".into())]), "Recording.mkv");
        assert_eq!(fill("Movies/{nope}/x.mkv", &v), "Movies/x.mkv");
    }

    #[test]
    fn rule_times() {
        let tz: chrono_tz::Tz = "Asia/Beirut".parse().unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 25, 0, 0, 0).unwrap(); // Friday
        let r = json!({ "days": [4, 5], "start_time": "23:30", "end_time": "00:30:00", "start_date": "2026-12-25", "end_date": "2026-12-31" });
        let o = occurrences(&r, now, tz, 14);
        assert_eq!(o.len(), 2);
        assert_eq!(iso(o[0].0), "2026-12-25T21:30:00Z");
        assert_eq!((o[0].1 - o[0].0).num_minutes(), 60);
    }

    #[test]
    fn episodes() {
        assert_eq!(identity(&json!({ "title": "X", "cp": { "season": 1, "episode": 2 } })), Some("x|s1e2".into()));
        assert_eq!(identity(&json!({ "title": "X", "sub_title": "Pilot", "cp": {} })), Some("x|pilot".into()));
        assert_eq!(identity(&json!({ "title": "News" })), None);
    }
}
