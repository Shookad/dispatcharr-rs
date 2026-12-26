//! Guide sources: download, channel list, and programmes for mapped channels.
//!
//! As in the original, programmes are stored only for guide entries that a
//! channel uses. The downloaded file is kept, so a newly mapped channel gets
//! its programmes without another download.

use chrono::{Duration, Utc};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufReader, Read};
use std::path::PathBuf;

use crate::sqlj::*;
use crate::state::AppState;
use crate::xmltv::{self, Item};
use crate::{events, settings};

const MAX_GUIDE: usize = 512 << 20;

fn cache(state: &AppState, id: i64) -> PathBuf {
    state.data_dir.join("cache/epg").join(format!("{id}.xmltv"))
}
fn dberr(e: sqlx::Error) -> String {
    tracing::error!("epg import: {e}");
    "Database error during import".into()
}
async fn status(state: &AppState, id: i64, s: &str, msg: &str) {
    let _ = exec(&state.db, "UPDATE epg_epgsource SET status=?, last_message=? WHERE id=?", &[json!(s), json!(msg), json!(id)]).await;
}

/// Open a stored guide, unpacking gzip on the fly.
fn open(path: &PathBuf) -> Result<BufReader<Box<dyn Read>>, String> {
    let e = |e: std::io::Error| format!("Could not read the guide: {e}");
    let mut f = std::fs::File::open(path).map_err(e)?;
    let mut magic = [0u8; 2];
    let n = f.read(&mut magic).map_err(e)?;
    let f = std::fs::File::open(path).map_err(e)?;
    Ok(BufReader::with_capacity(1 << 18, if n == 2 && magic == [0x1f, 0x8b] { Box::new(flate2::read::MultiGzDecoder::new(BufReader::new(f))) } else { Box::new(f) }))
}

pub async fn import(state: &AppState, id: i64) -> Result<usize, String> {
    let Some(_busy) = state.begin(&format!("epg:{id}")) else { return Err("An import is already running".into()) };
    let src = row(&state.db, "SELECT id, name, url, file_path, source_type, is_active FROM epg_epgsource WHERE id=?", &[json!(id)]).await.map_err(dberr)?.ok_or("Source not found")?;
    if src["source_type"] != "xmltv" || !truthy(&src["is_active"]) {
        return Err("This source is disabled or cannot be refreshed".into());
    }
    let _ = exec(&state.db, "UPDATE epg_epgsource SET last_attempt=? WHERE id=?", &[json!(now_db()), json!(id)]).await;
    match run(state, &src).await {
        Ok((channels, programs)) => {
            let msg = format!("{channels} channels, {programs} programmes for the channels in use");
            status(state, id, "success", &msg).await;
            let now = Utc::now();
            let _ = exec(&state.db, "UPDATE epg_epgsource SET updated_at=? WHERE id=?", &[json!(db_time(now)), json!(id)]).await;
            state.emit_ws_event("epg_refresh", json!({ "source": id, "action": "parsing_programs", "progress": 100, "status": "success", "message": msg, "updated_at": iso(now) }));
            state.emit_ws_event("epg_sources_changed", json!({}));
            events::emit(state, "epg_refresh", None, json!({ "source_name": src["name"], "channels": channels, "programs": programs }));
            Ok(programs)
        }
        Err(e) => {
            status(state, id, "error", &e).await;
            state.emit_ws_event("epg_refresh", json!({ "source": id, "action": "downloading", "progress": 100, "status": "error", "error": e, "message": e }));
            events::emit(state, "epg_error", None, json!({ "source_name": src["name"], "error": e }));
            Err(e)
        }
    }
}

async fn run(state: &AppState, src: &Value) -> Result<(usize, usize), String> {
    let id = src["id"].as_i64().unwrap_or(0);
    let step = |a: &str, p: usize| state.emit_ws_event("epg_refresh", json!({ "source": id, "action": a, "progress": p, "status": "in_progress" }));
    status(state, id, "fetching", "Downloading the guide").await;
    step("downloading", 0);
    let path = cache(state, id);
    let io = |e: std::io::Error| format!("Could not store the guide: {e}");
    tokio::fs::create_dir_all(path.parent().unwrap_or(&state.data_dir)).await.map_err(io)?;
    let part = path.with_extension("part");
    match (src["file_path"].as_str().filter(|f| !f.is_empty()), src["url"].as_str().filter(|u| !u.is_empty())) {
        (Some(f), _) => { tokio::fs::copy(f, &part).await.map_err(io)?; }
        (None, Some(u)) => crate::m3u_refresh::download_to(state, u, None, MAX_GUIDE, &part).await?,
        _ => return Err("No guide URL or file is set".into()),
    }
    step("downloading", 100);

    status(state, id, "parsing", "Reading the channel list").await;
    step("parsing_channels", 0);
    let p2 = part.clone();
    let chans = tokio::task::spawn_blocking(move || {
        let mut m: HashMap<String, (String, Option<String>)> = HashMap::new();
        xmltv::read(open(&p2)?, None, |i| {
            match i {
                Item::Channel { id, name, icon } => { m.insert(id, (name, icon)); }
                Item::Mention(c) => { m.entry(c.clone()).or_insert((c, None)); }
                _ => {}
            }
            true
        })?;
        Ok::<_, String>(m)
    })
    .await
    .map_err(|e| e.to_string())??;
    if chans.is_empty() {
        return Err("The guide has no channels; nothing was changed".into());
    }
    // Only a guide that could be read replaces the previous one.
    tokio::fs::rename(&part, &path).await.map_err(io)?;

    let mut tx = state.write().await.map_err(dberr)?;
    for (tvg, (name, icon)) in &chans {
        exec(
            &mut *tx,
            "INSERT INTO epg_epgdata (epg_source_id, tvg_id, name, icon_url) VALUES (?,?,?,?)
             ON CONFLICT(epg_source_id, tvg_id) DO UPDATE SET name=excluded.name, icon_url=excluded.icon_url",
            &[json!(id), json!(tvg), json!(name), json!(icon)],
        )
        .await
        .map_err(dberr)?;
    }
    // Entries that disappeared stay only while a channel still uses them.
    let keep = json!(chans.keys().collect::<Vec<_>>()).to_string();
    exec(
        &mut *tx,
        "DELETE FROM epg_epgdata WHERE epg_source_id=? AND tvg_id NOT IN (SELECT value FROM json_each(?)) AND id NOT IN (SELECT e_epg_id FROM v_channel WHERE e_epg_id IS NOT NULL)",
        &[json!(id), json!(keep)],
    )
    .await
    .map_err(dberr)?;
    exec(&mut *tx, "UPDATE epg_epgdata SET programs_at=NULL WHERE epg_source_id=?", &[json!(id)]).await.map_err(dberr)?;
    tx.commit().await.map_err(dberr)?;
    state.emit_ws_event("epg_channels", json!({ "source": id, "count": chans.len() }));
    step("parsing_channels", 100);

    crate::api::epg_match::by_tvg_id(state, id).await;
    step("parsing_programs", 0);
    let n = load_programs(state, id).await?;
    Ok((chans.len(), n))
}

/// Read programmes for entries in use that have none loaded yet.
async fn load_programs(state: &AppState, source: i64) -> Result<usize, String> {
    let path = cache(state, source);
    if !path.exists() {
        return Ok(0);
    }
    let want: HashMap<String, i64> = rows(
        &state.db,
        "SELECT id, tvg_id FROM epg_epgdata WHERE epg_source_id=? AND programs_at IS NULL AND id IN (SELECT e_epg_id FROM v_channel WHERE e_epg_id IS NOT NULL)",
        &[json!(source)],
    )
    .await
    .map_err(dberr)?
    .into_iter()
    .filter_map(|r| Some((r["tvg_id"].as_str()?.to_string(), r["id"].as_i64()?)))
    .collect();
    if want.is_empty() {
        return Ok(0);
    }
    let history = settings::group(state, "epg_settings").await["epg_history_max_days"].as_i64().unwrap_or(7).clamp(0, 60);
    let oldest = Utc::now() - Duration::days(history.max(1));
    let before = int(&state.db, "SELECT COALESCE(MAX(id),0) FROM epg_programdata", &[]).await.map_err(dberr)?;
    let list = in_list(&want.values().copied().collect::<Vec<_>>());

    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<(i64, Box<xmltv::Program>)>>(4);
    let reader = tokio::task::spawn_blocking(move || {
        let wanted = |c: &str| want.contains_key(c);
        let mut batch = Vec::with_capacity(1000);
        xmltv::read(open(&path)?, Some(&wanted), |i| {
            if let Item::Program(p) = i {
                if p.end > oldest {
                    batch.push((want[&p.channel], p));
                }
                if batch.len() == 1000 {
                    return tx.blocking_send(std::mem::replace(&mut batch, Vec::with_capacity(1000))).is_ok();
                }
            }
            true
        })?;
        let _ = tx.blocking_send(batch);
        Ok::<_, String>(())
    });
    let mut n = 0;
    let mut failed = None;
    while let Some(batch) = rx.recv().await {
        n += batch.len();
        if let Err(e) = store(state, batch).await {
            failed = Some(dberr(e));
            break;
        }
        state.emit_ws_event("epg_refresh", json!({ "source": source, "action": "parsing_programs", "progress": 50, "status": "in_progress", "programs": n }));
    }
    drop(rx);
    if let Some(e) = failed.or(reader.await.map_err(|e| e.to_string())?.err()) {
        let _ = exec(&state.db, &format!("DELETE FROM epg_programdata WHERE id>? AND epg_id IN ({list})"), &[json!(before)]).await;
        return Err(e);
    }
    // Replace old rows from where the new guide starts; keep recent history before it.
    let mut c = state.write().await.map_err(dberr)?;
    exec(
        &mut *c,
        &format!(
            "DELETE FROM epg_programdata WHERE epg_id IN ({list}) AND id<=? AND (end_time<? OR end_time>COALESCE((SELECT MIN(n.start_time) FROM epg_programdata n WHERE n.epg_id=epg_programdata.epg_id AND n.id>?), '9999'))"
        ),
        &[json!(before), json!(db_time(oldest)), json!(before)],
    )
    .await
    .map_err(dberr)?;
    exec(&mut *c, &format!("UPDATE epg_epgdata SET programs_at=? WHERE id IN ({list})"), &[json!(now_db())]).await.map_err(dberr)?;
    c.commit().await.map_err(dberr)?;
    Ok(n)
}

async fn store(state: &AppState, batch: Vec<(i64, Box<xmltv::Program>)>) -> Result<(), sqlx::Error> {
    let mut tx = state.write().await?;
    for (epg, p) in batch {
        sqlx::query("INSERT INTO epg_programdata (epg_id, start_time, end_time, title, sub_title, description, category, icon_url, custom_properties) VALUES (?,?,?,?,?,?,?,?,?)")
            .bind(epg)
            .bind(db_time(p.start))
            .bind(db_time(p.end))
            .bind(p.title)
            .bind(p.sub_title)
            .bind(p.description)
            .bind(p.category)
            .bind(p.icon)
            .bind(p.props.to_string())
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await
}

/// Fill in programmes for channels that were mapped since the last import.
pub async fn load_missing(state: &AppState) {
    let sources = ids(
        &state.db,
        "SELECT DISTINCT d.epg_source_id FROM epg_epgdata d JOIN epg_epgsource s ON s.id=d.epg_source_id AND s.source_type='xmltv' AND s.is_active=1
         WHERE d.programs_at IS NULL AND d.id IN (SELECT e_epg_id FROM v_channel WHERE e_epg_id IS NOT NULL)",
        &[],
    )
    .await
    .unwrap_or_default();
    for id in sources {
        let Some(_busy) = state.begin(&format!("epg:{id}")) else { continue };
        match load_programs(state, id).await {
            Ok(n) if n > 0 => state.emit_ws_event("epg_refresh", json!({ "source": id, "action": "parsing_programs", "progress": 100, "status": "success", "message": format!("Loaded {n} programmes") })),
            Ok(_) => {}
            Err(e) => tracing::warn!("guide source {id}: {e}"),
        }
    }
}

pub fn load_missing_later(state: &AppState) {
    let s = state.clone();
    tokio::spawn(async move { load_missing(&s).await });
}

pub async fn forget(state: &AppState, id: i64) {
    let _ = tokio::fs::remove_file(cache(state, id)).await;
}
