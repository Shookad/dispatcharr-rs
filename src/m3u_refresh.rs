//! Download a provider's playlist and bring streams, groups and auto-created
//! channels in line with it.

use chrono::{Duration as Days, Utc};
use regex::Regex;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use crate::api::channels_api::{self as ch, Numbers};
use crate::core_logic::{generate_hash_key, parse_is_adult, parse_m3u_hash_keys, parse_m3u_playlist, ParsedM3uEntry};
use crate::sqlj::*;
use crate::state::AppState;
use crate::{events, settings};

const MAX_PLAYLIST: usize = 256 << 20;

fn err(e: impl std::fmt::Debug) -> String {
    tracing::error!("m3u refresh: {e:?}");
    "Database error during refresh".into()
}

pub async fn refresh(state: &AppState, id: i64) -> Result<usize, String> {
    let Some(_busy) = state.begin(&format!("m3u:{id}")) else {
        return Err("A refresh is already running".into());
    };
    let acc = row(
        &state.db,
        r#"SELECT a.id, a.name, a.server_url, a.file_path, a.account_type, a.username, a.password, a.stale_stream_days, a.locked, a.is_active,
         a.custom_properties AS "j:cp", u.user_agent AS ua FROM m3u_m3uaccount a LEFT JOIN core_useragent u ON u.id=a.user_agent_id WHERE a.id=?"#,
        &[json!(id)],
    )
    .await
    .map_err(err)?
    .ok_or("Account not found")?;
    if truthy(&acc["locked"]) || !truthy(&acc["is_active"]) {
        return Err("This account is locked or disabled".into());
    }
    let _ = exec(&state.db, "UPDATE m3u_m3uaccount SET last_attempt=? WHERE id=?", &[json!(now_db()), json!(id)]).await;
    let started = std::time::Instant::now();
    match run(state, &acc).await {
        Ok((n, msg)) => {
            let msg = format!("{msg} in {:.1}s", started.elapsed().as_secs_f32());
            status(state, id, "success", &msg).await;
            let _ = exec(&state.db, "UPDATE m3u_m3uaccount SET updated_at=? WHERE id=?", &[json!(now_db()), json!(id)]).await;
            state.emit_ws_event("m3u_refresh", json!({ "account": id, "action": "parsing", "progress": 100, "status": "success", "message": msg, "streams_processed": n }));
            events::emit(state, "m3u_refresh", None, json!({ "account_name": acc["name"], "streams": n, "message": msg }));
            if truthy(&acc["cp"]["enable_vod"]) && acc["account_type"] == "XC" {
                crate::vod_sync::sync_account(state, id).await;
            }
            Ok(n)
        }
        Err(e) => {
            status(state, id, "error", &e).await;
            state.emit_ws_event("m3u_refresh", json!({ "account": id, "action": "downloading", "progress": 100, "status": "error", "error": e, "message": e }));
            events::emit(state, "m3u_error", None, json!({ "account_name": acc["name"], "error": e }));
            Err(e)
        }
    }
}

async fn status(state: &AppState, id: i64, s: &str, msg: &str) {
    let _ = exec(&state.db, "UPDATE m3u_m3uaccount SET status=?, last_message=? WHERE id=?", &[json!(s), json!(msg), json!(id)]).await;
}

async fn get(state: &AppState, url: &str, ua: Option<&str>) -> Result<reqwest::Response, String> {
    let mut req = state.http.get(url).timeout(Duration::from_secs(600));
    if let Some(ua) = ua {
        req = req.header("User-Agent", ua);
    }
    let r = req.send().await.map_err(|e| format!("Download failed: {}", root(e.without_url())))?;
    if !r.status().is_success() {
        return Err(format!("The server answered {}", r.status()));
    }
    Ok(r)
}

/// Download into memory, unpacking gzip files. Errors never contain the URL,
/// because it can hold credentials.
pub async fn download(state: &AppState, url: &str, ua: Option<&str>, limit: usize) -> Result<Vec<u8>, String> {
    use futures::StreamExt;
    let (mut out, mut s) = (Vec::new(), get(state, url, ua).await?.bytes_stream());
    while let Some(c) = s.next().await {
        out.extend_from_slice(&c.map_err(|e| format!("Download interrupted: {}", root(e.without_url())))?);
        if out.len() > limit {
            return Err("The download is too large".into());
        }
    }
    gunzip(out, limit)
}

/// Download to a file as it is, without holding it in memory.
pub async fn download_to(state: &AppState, url: &str, ua: Option<&str>, limit: usize, path: &std::path::Path) -> Result<(), String> {
    use futures::StreamExt;
    use tokio::io::AsyncWriteExt;
    let io = |e: std::io::Error| format!("Could not store the download: {e}");
    let mut s = get(state, url, ua).await?.bytes_stream();
    let mut f = tokio::fs::File::create(path).await.map_err(io)?;
    let mut n = 0;
    while let Some(c) = s.next().await {
        let c = c.map_err(|e| format!("Download interrupted: {}", root(e.without_url())))?;
        n += c.len();
        if n > limit {
            return Err("The download is too large".into());
        }
        f.write_all(&c).await.map_err(io)?;
    }
    f.flush().await.map_err(io)
}

fn root(e: reqwest::Error) -> String {
    let mut src: &dyn std::error::Error = &e;
    while let Some(s) = src.source() {
        src = s;
    }
    src.to_string()
}

pub fn gunzip(b: Vec<u8>, limit: usize) -> Result<Vec<u8>, String> {
    if !b.starts_with(&[0x1f, 0x8b]) {
        return Ok(b);
    }
    use std::io::Read;
    let mut out = Vec::new();
    flate2::read::MultiGzDecoder::new(&b[..]).take(limit as u64 * 8).read_to_end(&mut out).map_err(|e| format!("Not a valid gzip file: {e}"))?;
    Ok(out)
}

struct Entry {
    e: ParsedM3uEntry,
    stream_id: Option<i64>,
    adult: bool,
}

fn sval(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

pub fn api_url(base: &str, user: &str, pass: &str, action: &str) -> String {
    let mut u = format!("{}/player_api.php?", xc_base(base));
    let mut q = url::form_urlencoded::Serializer::new(String::new());
    q.append_pair("username", user).append_pair("password", pass);
    if !action.is_empty() {
        q.append_pair("action", action);
    }
    u += &q.finish();
    u
}

/// Scheme, host, port and any sub-path, without a pasted `get.php?...`.
pub fn xc_base(url: &str) -> String {
    let u = url.split('?').next().unwrap_or(url);
    let u = u.strip_suffix("/get.php").or(u.strip_suffix("/player_api.php")).or(u.strip_suffix("/xmltv.php")).unwrap_or(u);
    u.trim_end_matches('/').to_string()
}

pub async fn api_json(state: &AppState, url: &str, ua: Option<&str>) -> Result<Value, String> {
    let b = download(state, url, ua, MAX_PLAYLIST).await?;
    serde_json::from_slice(&b).map_err(|_| "The provider sent an answer that is not JSON".into())
}

async fn xc_entries(state: &AppState, acc: &Value) -> Result<Vec<Entry>, String> {
    let (base, u, p) = (xc_base(text(acc, "server_url")), text(acc, "username"), text(acc, "password"));
    let ua = acc["ua"].as_str();
    let info = api_json(state, &api_url(&base, u, p, ""), ua).await?;
    if !truthy(&info["user_info"]["auth"]) {
        return Err("The provider rejected the username or password".into());
    }
    let cats = api_json(state, &api_url(&base, u, p, "get_live_categories"), ua).await?;
    let cats: HashMap<String, String> = cats.as_array().into_iter().flatten().filter_map(|c| Some((sval(&c["category_id"])?, sval(&c["category_name"])?))).collect();
    let list = api_json(state, &api_url(&base, u, p, "get_live_streams"), ua).await?;
    let list = list.as_array().ok_or("The provider sent no channel list")?;
    Ok(list
        .iter()
        .filter_map(|s| {
            let sid = as_int(&s["stream_id"])?;
            let days = as_int(&s["tv_archive_duration"]).unwrap_or(0);
            Some(Entry {
                e: ParsedM3uEntry {
                    name: sval(&s["name"]).unwrap_or_else(|| "Unnamed Stream".into()),
                    url: format!("{base}/live/{u}/{p}/{sid}.ts"),
                    tvg_id: sval(&s["epg_channel_id"]),
                    tvg_name: None,
                    logo_url: sval(&s["stream_icon"]),
                    group: sval(&s["category_id"]).and_then(|c| cats.get(&c).cloned()),
                    channel_number: as_float(&s["num"]),
                    is_catchup: truthy(&s["tv_archive"]),
                    catchup_days: Some(days),
                    custom_properties: json!({}),
                },
                stream_id: Some(sid),
                adult: parse_is_adult(Some(&s["is_adult"])),
            })
        })
        .collect())
}

async fn load(state: &AppState, acc: &Value) -> Result<Vec<Entry>, String> {
    let m3u = |b: Vec<u8>| -> Result<Vec<Entry>, String> {
        let t = String::from_utf8_lossy(&b).into_owned();
        if !t.contains("#EXTINF") {
            return Err("The file is not an M3U playlist".into());
        }
        Ok(parse_m3u_playlist(&t).into_iter().map(|e| { let adult = truthy(&e.custom_properties["is-adult"]); Entry { e, stream_id: None, adult } }).collect())
    };
    let ua = acc["ua"].as_str();
    if let Some(f) = acc["file_path"].as_str().filter(|f| !f.is_empty()) {
        return m3u(gunzip(tokio::fs::read(f).await.map_err(|e| format!("Could not read the uploaded playlist: {e}"))?, MAX_PLAYLIST)?);
    }
    let url = acc["server_url"].as_str().filter(|u| !u.is_empty()).ok_or("No playlist URL or file is set")?;
    if acc["account_type"] != "XC" {
        return m3u(download(state, url, ua, MAX_PLAYLIST).await?);
    }
    match xc_entries(state, acc).await {
        Ok(l) if !l.is_empty() => Ok(l),
        first => {
            // Some panels only serve the playlist.
            let query = {
                let mut q = url::form_urlencoded::Serializer::new(String::new());
                q.append_pair("username", text(acc, "username")).append_pair("password", text(acc, "password")).append_pair("type", "m3u_plus").append_pair("output", "ts");
                q.finish()
            };
            match download(state, &format!("{}/get.php?{}", xc_base(url), query), ua, MAX_PLAYLIST).await.and_then(m3u) {
                Ok(l) => Ok(l),
                Err(e) => Err(first.err().unwrap_or(e)),
            }
        }
    }
}

struct Filter {
    kind: String,
    re: Regex,
    exclude: bool,
}

/// The first filter that matches decides; streams no filter matches are kept.
fn allowed(filters: &[Filter], e: &ParsedM3uEntry) -> bool {
    for f in filters {
        let t = match f.kind.as_str() {
            "url" => &e.url,
            "name" => &e.name,
            _ => e.group.as_deref().unwrap_or(""),
        };
        if f.re.is_match(t) {
            return !f.exclude;
        }
    }
    true
}

async fn run(state: &AppState, acc: &Value) -> Result<(usize, String), String> {
    let id = acc["id"].as_i64().unwrap_or(0);
    let step = |action: &str, p: usize, msg: String| state.emit_ws_event("m3u_refresh", json!({ "account": id, "action": action, "progress": p, "status": "in_progress", "message": msg }));
    status(state, id, "fetching", "Downloading the playlist").await;
    step("downloading", 0, "Downloading the playlist".into());
    let entries = load(state, acc).await?;
    if entries.is_empty() {
        // Keep what is there: an empty answer is nearly always a provider fault.
        return Err("The playlist has no streams; nothing was changed".into());
    }
    status(state, id, "parsing", &format!("Processing {} streams", entries.len())).await;
    step("parsing", 0, format!("Processing {} streams", entries.len()));

    let filters: Vec<Filter> = rows(&state.db, r#"SELECT filter_type AS kind, regex_pattern AS re, exclude, custom_properties AS "j:cp" FROM m3u_m3ufilter WHERE m3u_account_id=? ORDER BY order_index, id"#, &[json!(id)])
        .await
        .map_err(err)?
        .into_iter()
        .filter_map(|f| {
            let insensitive = f["cp"]["case_sensitive"] == json!(false);
            let re = regex::RegexBuilder::new(text(&f, "re")).case_insensitive(insensitive).build().ok()?;
            Some(Filter { kind: text(&f, "kind").into(), re, exclude: truthy(&f["exclude"]) })
        })
        .collect();

    // Groups first, so that disabled ones can be skipped.
    let now = now_db();
    let new_on = acc["cp"].get("auto_enable_new_groups_live").is_none_or(truthy);
    let mut group: HashMap<String, (i64, bool)> = HashMap::new();
    let mut tx = state.write().await.map_err(err)?;
    for e in &entries {
        let name = e.e.group.clone().unwrap_or_else(|| "Default Group".into());
        if group.contains_key(&name) || !allowed(&filters, &e.e) {
            continue;
        }
        let gid = ch::group_id(&mut tx, &name).await.map_err(err)?;
        exec(
            &mut *tx,
            "INSERT INTO channels_channelgroupm3uaccount (channel_group_id, m3u_account_id, enabled, last_seen) VALUES (?,?,?,?)
             ON CONFLICT(channel_group_id, m3u_account_id) DO UPDATE SET last_seen=excluded.last_seen, is_stale=0",
            &[json!(gid), json!(id), json!(new_on), json!(now)],
        )
        .await
        .map_err(err)?;
        let on = int(&mut *tx, "SELECT enabled FROM channels_channelgroupm3uaccount WHERE channel_group_id=? AND m3u_account_id=?", &[json!(gid), json!(id)]).await.map_err(err)? != 0;
        group.insert(name, (gid, on));
    }
    tx.commit().await.map_err(err)?;

    let hash_setting = settings::group(state, "stream_settings").await["m3u_hash_key"].as_str().unwrap_or("").to_string();
    let mut keys = parse_m3u_hash_keys(Some(&hash_setting), false).unwrap_or_default();
    if keys.is_empty() {
        keys = vec!["name".into(), "url".into()];
    }
    let typ = acc["account_type"].as_str();
    let (total, mut seen) = (entries.len(), HashSet::new());
    for (n, chunk) in entries.chunks(1000).enumerate() {
        let mut tx = state.write().await.map_err(err)?;
        for Entry { e, stream_id, adult } in chunk {
            if !allowed(&filters, e) {
                continue;
            }
            let gname = e.group.as_deref().unwrap_or("Default Group");
            let Some((gid, true)) = group.get(gname) else { continue };
            let sid = stream_id.map(|s| s.to_string());
            let hash = generate_hash_key(Some(&e.name), Some(&e.url), e.tvg_id.as_deref(), &keys, Some(id), e.group.as_deref(), typ, sid.as_deref())?;
            if !seen.insert(hash.clone()) {
                continue;
            }
            exec(
                &mut *tx,
                "INSERT INTO channels_stream (name, url, m3u_account_id, logo_url, tvg_id, channel_group_id, stream_hash, is_catchup, catchup_days, is_adult, is_radio, custom_properties, stream_id, stream_chno, last_seen, updated_at)
                 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                 ON CONFLICT(stream_hash) DO UPDATE SET name=excluded.name, url=excluded.url, logo_url=excluded.logo_url, tvg_id=excluded.tvg_id, channel_group_id=excluded.channel_group_id,
                 is_catchup=excluded.is_catchup, catchup_days=excluded.catchup_days, is_adult=excluded.is_adult, is_radio=excluded.is_radio, custom_properties=excluded.custom_properties,
                 stream_id=excluded.stream_id, stream_chno=excluded.stream_chno, last_seen=excluded.last_seen, updated_at=excluded.updated_at, is_stale=0",
                &[
                    json!(e.name.chars().take(255).collect::<String>()), json!(e.url), json!(id), json!(e.logo_url), json!(e.tvg_id), json!(gid), json!(hash), json!(e.is_catchup),
                    json!(e.catchup_days.unwrap_or(0)), json!(adult), json!(truthy(&e.custom_properties["radio"])), json!(e.custom_properties.to_string()),
                    json!(stream_id), json!(e.channel_number), json!(now), json!(now),
                ],
            )
            .await
            .map_err(err)?;
        }
        tx.commit().await.map_err(err)?;
        step("parsing", ((n + 1) * 1000).min(total) * 90 / total, format!("Processed {} of {total} streams", ((n + 1) * 1000).min(total)));
    }

    // What the provider no longer lists turns stale, and goes after some days.
    let limit = db_time(Utc::now() - Days::days(acc["stale_stream_days"].as_i64().unwrap_or(7)));
    let mut tx = state.write().await.map_err(err)?;
    let mut gone = 0;
    for (table, col, own) in [("channels_stream", "m3u_account_id", "AND is_custom=0"), ("channels_channelgroupm3uaccount", "m3u_account_id", "")] {
        exec(&mut *tx, &format!("UPDATE {table} SET is_stale=1 WHERE {col}=? {own} AND (last_seen IS NULL OR last_seen<?)"), &[json!(id), json!(now)]).await.map_err(err)?;
        let n = exec(&mut *tx, &format!("DELETE FROM {table} WHERE {col}=? {own} AND is_stale=1 AND (last_seen IS NULL OR last_seen<=?)"), &[json!(id), json!(limit)]).await.map_err(err)?.0;
        if table == "channels_stream" {
            gone = n;
        }
    }
    tx.commit().await.map_err(err)?;

    step("parsing", 92, "Updating channels".into());
    let auto = sync_channels(state, id, &now).await.map_err(err)?;
    let mut c = state.write().await.map_err(err)?;
    ch::sync_catchup(&mut c, &format!("id IN (SELECT cs.channel_id FROM channels_channelstream cs JOIN channels_stream s ON s.id=cs.stream_id WHERE s.m3u_account_id={id})")).await.map_err(err)?;
    c.commit().await.map_err(err)?;
    if typ == Some("XC") {
        for pid in ids(&state.db, "SELECT id FROM m3u_m3uaccountprofile WHERE m3u_account_id=? AND is_active=1", &[json!(id)]).await.map_err(err)? {
            let _ = refresh_profile_info(state, pid).await;
        }
    }
    let mut msg = format!("Processed {} streams", seen.len());
    if gone > 0 {
        msg += &format!(", removed {gone} old ones");
    }
    if auto != (0, 0, 0) {
        msg += &format!(", channels: {} new, {} updated, {} removed", auto.0, auto.1, auto.2);
    }
    Ok((seen.len(), msg))
}

/// Numbers inside names sort by value: "Ch 2" before "Ch 10".
fn natural(s: &str) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    let mut it = s.chars().peekable();
    while it.peek().is_some() {
        let (mut t, mut d) = (String::new(), String::new());
        while let Some(c) = it.next_if(|c| !c.is_ascii_digit()) {
            t.extend(c.to_lowercase());
        }
        while let Some(c) = it.next_if(char::is_ascii_digit) {
            d.push(c);
        }
        out.push((0, t));
        out.push((d.parse().unwrap_or(0), String::new()));
    }
    out
}

async fn existing(c: &mut sqlx::SqliteConnection, table: &str, id: &Value) -> Result<Option<i64>, sqlx::Error> {
    Ok(ids(c, &format!("SELECT id FROM {table} WHERE id=?"), &[json!(as_int(id))]).await?.pop())
}

/// Create, update and remove channels for groups with automatic sync.
/// Returns (created, updated, removed). User overrides and hidden channels stay.
async fn sync_channels(state: &AppState, acc: i64, since: &str) -> Result<(usize, usize, u64), ApiErr> {
    let mut tx = state.write().await?;
    let rels = rows(
        &mut *tx,
        r#"SELECT channel_group_id AS gid, auto_sync_channel_start AS s, auto_sync_channel_end AS e, custom_properties AS "j:cp" FROM channels_channelgroupm3uaccount
         WHERE m3u_account_id=? AND enabled=1 AND auto_channel_sync=1 ORDER BY auto_sync_channel_start NULLS LAST, id"#,
        &[json!(acc)],
    )
    .await?;
    let have = rows(
        &mut *tx,
        "SELECT c.id, c.channel_number AS n, c.hidden_from_output AS hidden, (SELECT stream_id FROM channels_channelstream WHERE channel_id=c.id ORDER BY \"order\", id LIMIT 1) AS sid
         FROM channels_channel c WHERE c.auto_created=1 AND c.auto_created_by_id=?",
        &[json!(acc)],
    )
    .await?;
    if rels.is_empty() && have.is_empty() {
        return Ok((0, 0, 0));
    }
    let mut nums = Numbers::load(&mut tx).await?;
    for c in &have {
        if let (Some(n), false) = (as_float(&c["n"]), truthy(&c["hidden"])) {
            nums.release(n);
        }
    }
    for n in rows(&mut *tx, "SELECT channel_number AS n FROM channels_channeloverride WHERE channel_number IS NOT NULL", &[]).await? {
        nums.reserve(as_float(&n["n"]).unwrap_or(0.0));
    }
    let by_stream: HashMap<i64, &Value> = have.iter().filter_map(|c| Some((c["sid"].as_i64()?, c))).collect();
    let mut keep: HashSet<i64> = have.iter().filter(|c| truthy(&c["hidden"])).filter_map(|c| c["id"].as_i64()).collect();
    let (mut made, mut changed) = (0, 0);

    for r in rels {
        let cp = &r["cp"];
        let gid = r["gid"].as_i64().unwrap_or(0);
        let mut list = rows(&mut *tx, &format!("{} WHERE m3u_account_id=? AND channel_group_id=? AND last_seen>=? ORDER BY id", ch::STREAM_ROW), &[json!(acc), json!(gid), json!(since)]).await?;
        let re = |k: &str| cp[k].as_str().filter(|p| !p.is_empty()).and_then(|p| regex::RegexBuilder::new(p).case_insensitive(true).build().ok());
        if let Some(m) = re("name_match_regex") {
            list.retain(|s| m.is_match(text(s, "name")));
        }
        if let Some(m) = re("name_match_exclude_regex") {
            list.retain(|s| !m.is_match(text(s, "name")));
        }
        match cp["channel_sort_order"].as_str() {
            Some("name") => list.sort_by_cached_key(|s| natural(text(s, "name"))),
            Some("tvg_id") => list.sort_by_cached_key(|s| text(s, "tvg_id").to_string()),
            _ => {}
        }
        if truthy(&cp["channel_sort_reverse"]) {
            list.reverse();
        }
        let rename = cp["name_regex_pattern"].as_str().filter(|p| !p.is_empty()).and_then(|p| ch::js_regex(p, cp["name_replace_pattern"].as_str().unwrap_or(""), "").ok());
        let group = existing(&mut tx, "channels_channelgroup", &cp["group_override"]).await?.unwrap_or(gid);
        let logo = existing(&mut tx, "channels_logo", &cp["custom_logo_id"]).await?;
        let profile = existing(&mut tx, "core_streamprofile", &cp["stream_profile_id"]).await?;
        let source = match as_int(&cp["custom_epg_id"]) {
            Some(s) => row(&mut *tx, "SELECT id, source_type FROM epg_epgsource WHERE id=?", &[json!(s)]).await?,
            None => None,
        };
        let shared_epg = match &source {
            Some(s) if s["source_type"] == "dummy" => ids(&mut *tx, "SELECT id FROM epg_epgdata WHERE epg_source_id=? ORDER BY id LIMIT 1", &[s["id"].clone()]).await?.pop(),
            _ => None,
        };
        let members = if truthy(&cp["skip_channel_profile_memberships"]) { json!([]) } else {
            match int_list(cp.get("channel_profile_ids")) { l if l.is_empty() => Value::Null, l => json!(l) }
        };
        let mode = cp["channel_numbering_mode"].as_str().unwrap_or("fixed");
        let start = as_float(&r["s"]).unwrap_or(1.0);
        let end = as_float(&r["e"]).unwrap_or(f64::MAX);
        let mut next = start;

        for s in list {
            let sid = s["id"].as_i64().unwrap_or(0);
            let old = by_stream.get(&sid).copied();
            let hidden = old.is_some_and(|c| truthy(&c["hidden"]));
            let number = if hidden {
                old.and_then(|c| as_float(&c["n"]))
            } else {
                let n = nums.take(match mode {
                    "provider" => as_float(&s["stream_chno"]).unwrap_or_else(|| as_float(&cp["channel_numbering_fallback"]).unwrap_or(1.0)),
                    "next_available" => 1.0,
                    _ => next,
                });
                if mode == "fixed" {
                    next = n.floor() + 1.0;
                }
                if n > end && mode != "next_available" {
                    nums.release(n);
                    continue; // The range is full: such channels are removed below.
                }
                Some(n)
            };
            let mut name = text(&s, "name").to_string();
            if let Some((re, rep)) = &rename {
                let new = re.replace_all(&name, rep.as_str()).trim().to_string();
                if !new.is_empty() {
                    name = new;
                }
            }
            let tvg = text(&s, "tvg_id");
            let epg = match &source {
                Some(x) if x["source_type"] == "dummy" => shared_epg,
                Some(x) => ids(&mut *tx, "SELECT id FROM epg_epgdata WHERE epg_source_id=? AND tvg_id=? COLLATE NOCASE LIMIT 1", &[x["id"].clone(), json!(tvg)]).await?.pop(),
                None if truthy(&cp["force_dummy_epg"]) => None,
                None => ch::epg_for(&mut tx, tvg).await?,
            };
            let logo = match logo {
                Some(l) => Some(l),
                None => ch::logo_for(&mut tx, &name, text(&s, "logo_url")).await?,
            };
            let body = json!({
                "uuid": uuid::Uuid::new_v4().to_string(), "number": number, "name": name, "group": group, "tvg_id": s["tvg_id"],
                "tvc": s["custom_properties"]["tvc-guide-stationid"], "epg": epg, "logo": logo, "adult": s["is_adult"], "radio": s["is_radio"],
                "profile": profile, "auto": 1, "by": acc,
            });
            const F: &[(&str, &str)] = &[
                ("number", "channel_number"), ("name", "name"), ("group", "channel_group_id"), ("tvg_id", "tvg_id"), ("tvc", "tvc_guide_stationid"), ("epg", "epg_data_id"),
                ("logo", "logo_id"), ("adult", "is_adult"), ("radio", "is_radio"), ("profile", "stream_profile_id"), ("uuid", "uuid"), ("auto", "auto_created"), ("by", "auto_created_by_id"),
            ];
            if let Some(cid) = old.and_then(|c| c["id"].as_i64()) {
                update(&mut *tx, "channels_channel", cid, &body, &F[..10]).await?;
                keep.insert(cid);
                changed += 1;
            } else {
                let cid = insert(&mut *tx, "channels_channel", &body, F).await?;
                exec(&mut *tx, "INSERT INTO channels_channelstream (channel_id, stream_id, \"order\") VALUES (?,?,0)", &[json!(cid), json!(sid)]).await?;
                ch::join_profiles(&mut tx, cid, Some(&members)).await?;
                keep.insert(cid);
                made += 1;
            }
        }
    }
    let drop: Vec<i64> = have.iter().filter_map(|c| c["id"].as_i64()).filter(|i| !keep.contains(i)).collect();
    let gone = exec(&mut *tx, &format!("DELETE FROM channels_channel WHERE id IN ({})", in_list(&drop)), &[]).await?.0;
    tx.commit().await?;
    Ok((made, changed, gone))
}

/// Ask an Xtream Codes server for the subscription state of one profile.
pub async fn refresh_profile_info(state: &AppState, pid: i64) -> Result<(), String> {
    let p = row(
        &state.db,
        r#"SELECT p.search_pattern AS s, p.replace_pattern AS r, p.is_default AS d, p.custom_properties AS "j:cp", a.server_url AS base, a.username AS u, a.password AS pw, x.user_agent AS ua
         FROM m3u_m3uaccountprofile p JOIN m3u_m3uaccount a ON a.id=p.m3u_account_id LEFT JOIN core_useragent x ON x.id=a.user_agent_id WHERE p.id=?"#,
        &[json!(pid)],
    )
    .await
    .map_err(err)?
    .ok_or("Profile not found")?;
    let base = xc_base(text(&p, "base"));
    let probe = apply_pattern(&format!("{base}/live/{}/{}/1.ts", text(&p, "u"), text(&p, "pw")), text(&p, "s"), text(&p, "r"));
    let (b, rest) = probe.split_once("/live/").ok_or("The profile pattern does not produce a usable URL")?;
    let mut parts = rest.split('/');
    let (u, w) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    let info = api_json(state, &api_url(b, u, w, ""), p["ua"].as_str()).await?;
    if !truthy(&info["user_info"]["auth"]) {
        return Err("Authentication failed with the provided credentials".into());
    }
    let mut cp = p["cp"].as_object().cloned().unwrap_or_default();
    let mut user = info["user_info"].clone();
    if let Some(o) = user.as_object_mut() {
        o.remove("password");
    }
    cp.insert("user_info".into(), user);
    cp.insert("server_info".into(), info["server_info"].clone());
    cp.insert("last_refresh".into(), json!(iso(Utc::now())));
    let exp = as_int(&info["user_info"]["exp_date"]).and_then(|t| chrono::DateTime::from_timestamp(t, 0)).map(db_time);
    exec(&state.db, "UPDATE m3u_m3uaccountprofile SET custom_properties=?, exp_date=? WHERE id=?", &[Value::Object(cp), json!(exp), json!(pid)]).await.map_err(err)?;
    Ok(())
}

/// Rewrite a stream URL for a provider profile.
pub fn apply_pattern(url: &str, search: &str, replace: &str) -> String {
    if search.is_empty() {
        return url.to_string();
    }
    match ch::js_regex(search, replace, "") {
        Ok((re, rep)) => re.replace_all(url, rep.as_str()).into_owned(),
        Err(_) => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordering_and_urls() {
        let mut v = vec!["Ch 10", "ch 2", "Ch 1"];
        v.sort_by_cached_key(|s| natural(s));
        assert_eq!(v, ["Ch 1", "ch 2", "Ch 10"]);
        assert_eq!(xc_base("http://h:80/get.php?username=a"), "http://h:80");
        assert_eq!(api_url("http://h/", "a&b", "c", "x"), "http://h/player_api.php?username=a%26b&password=c&action=x");
        assert_eq!(apply_pattern("http://h/live/u1/p1/3.ts", "u1/p1", "u2/p2"), "http://h/live/u2/p2/3.ts");
    }

    #[test]
    fn filter_order() {
        let e = parse_m3u_playlist("#EXTM3U\n#EXTINF:-1 group-title=\"Sports\",One HD\nhttp://x/1").remove(0);
        let f = |kind: &str, re: &str, exclude| Filter { kind: kind.into(), re: Regex::new(re).unwrap(), exclude };
        assert!(allowed(&[], &e));
        assert!(!allowed(&[f("group", "Sports", true)], &e));
        assert!(allowed(&[f("name", "HD", false), f("group", "Sports", true)], &e));
    }
}
