//! Films and series from Xtream Codes accounts.

use serde_json::{json, Value};
use std::collections::HashMap;

use crate::m3u_refresh::{api_json, api_url, xc_base};
use crate::sqlj::*;
use crate::state::AppState;

fn s(v: &Value) -> Option<String> {
    match v {
        Value::String(t) if !t.trim().is_empty() && t != "null" => Some(t.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
fn first(v: &Value, keys: &[&str]) -> Value {
    keys.iter().find_map(|k| s(&v[*k])).map(|t| json!(t)).unwrap_or(Value::Null)
}
/// A year from a field, a date, or "(1999)" at the end of the name.
fn year(v: &Value) -> Value {
    let y = |t: &str| t.get(..4).and_then(|y| y.parse::<i64>().ok()).filter(|y| (1880..2100).contains(y));
    let from = ["year", "releaseDate", "release_date", "releasedate"].iter().find_map(|k| s(&v[*k]).and_then(|t| y(&t)));
    let name = || s(&v["name"]).and_then(|n| { let i = n.rfind('(')?; y(&n[i + 1..]) });
    json!(from.or_else(name))
}
/// "01:42:10" or a number of seconds.
fn seconds(v: &Value) -> Value {
    let t = as_int(&v["duration_secs"]).filter(|n| *n > 0).or_else(|| {
        let p: Vec<i64> = v["duration"].as_str()?.split(':').map(|x| x.trim().parse().ok()).collect::<Option<_>>()?;
        (p.len() == 3).then(|| p[0] * 3600 + p[1] * 60 + p[2])
    });
    json!(t)
}

struct Account { base: String, user: String, pass: String, ua: Option<String>, name: String }

async fn account(state: &AppState, id: i64) -> Option<Account> {
    let a = row(
        &state.db,
        "SELECT a.server_url, a.username, a.password, a.name, u.user_agent AS ua FROM m3u_m3uaccount a LEFT JOIN core_useragent u ON u.id=a.user_agent_id WHERE a.id=? AND a.account_type='XC' AND a.is_active=1",
        &[json!(id)],
    )
    .await
    .ok()??;
    Some(Account { base: xc_base(text(&a, "server_url")), user: text(&a, "username").into(), pass: text(&a, "password").into(), ua: a["ua"].as_str().map(str::to_string), name: text(&a, "name").into() })
}
impl Account {
    async fn call(&self, state: &AppState, action: &str, extra: &str) -> Result<Value, String> {
        api_json(state, &format!("{}{extra}", api_url(&self.base, &self.user, &self.pass, action)), self.ua.as_deref()).await
    }
}

pub async fn sync_account(state: &AppState, id: i64) {
    let Some(_busy) = state.begin(&format!("vod:{id}")) else { return };
    let Some(a) = account(state, id).await else { return };
    let send = |p: i64, st: &str, m: String| state.emit_ws_event("m3u_refresh", json!({ "account": id, "account_name": a.name, "action": "vod_refresh", "progress": p, "status": st, "message": m }));
    send(0, "processing", "Loading films and series".into());
    let mut total = 0;
    for (kind, cats, list) in [("movie", "get_vod_categories", "get_vod_streams"), ("series", "get_series_categories", "get_series")] {
        match sync_kind(state, id, &a, kind, cats, list).await {
            Ok(n) => total += n,
            Err(e) => {
                tracing::warn!("VOD of account {id}: {e}");
                return send(100, "error", e);
            }
        }
        send(50, "processing", "Loading series".into());
    }
    send(100, "success", format!("{total} films and series"));
}

async fn sync_kind(state: &AppState, id: i64, a: &Account, kind: &str, cat_call: &str, list_call: &str) -> Result<usize, String> {
    let db = |e: sqlx::Error| { tracing::error!("vod sync: {e}"); "Database error during the VOD import".to_string() };
    let cats = a.call(state, cat_call, "").await?;
    let list = a.call(state, list_call, "").await?;
    let Some(list) = list.as_array() else { return Err("The provider sent no list of titles".into()) };
    let auto = row(&state.db, r#"SELECT custom_properties AS "j:cp" FROM m3u_m3uaccount WHERE id=?"#, &[json!(id)]).await.map_err(db)?.map(|r| r["cp"].get(if kind == "movie" { "auto_enable_new_groups_vod" } else { "auto_enable_new_groups_series" }).is_none_or(truthy)).unwrap_or(true);

    let mut map: HashMap<String, (i64, bool)> = HashMap::new();
    let mut tx = state.write().await.map_err(db)?;
    let mut names: Vec<(String, String)> = cats.as_array().into_iter().flatten().filter_map(|c| Some((s(&c["category_id"])?, s(&c["category_name"])?))).collect();
    names.push((String::new(), "Uncategorized".into()));
    for (pid, name) in names {
        let cid = match ids(&mut *tx, "SELECT id FROM vod_vodcategory WHERE name=? AND category_type=? ORDER BY id LIMIT 1", &[json!(name), json!(kind)]).await.map_err(db)?.pop() {
            Some(c) => c,
            None => exec(&mut *tx, "INSERT INTO vod_vodcategory (name, category_type) VALUES (?,?)", &[json!(name), json!(kind)]).await.map_err(db)?.1,
        };
        exec(&mut *tx, "INSERT OR IGNORE INTO vod_vodcategoryrelation (category_id, m3u_account_id, enabled) VALUES (?,?,?)", &[json!(cid), json!(id), json!(auto)]).await.map_err(db)?;
        let on = int(&mut *tx, "SELECT enabled FROM vod_vodcategoryrelation WHERE category_id=? AND m3u_account_id=?", &[json!(cid), json!(id)]).await.map_err(db)? != 0;
        map.insert(pid, (cid, on));
    }
    tx.commit().await.map_err(db)?;

    let now = now_db();
    let (table, key) = if kind == "movie" { ("vod_movie", "stream_id") } else { ("vod_series", "series_id") };
    let mut n = 0;
    for chunk in list.chunks(1000) {
        let mut tx = state.write().await.map_err(db)?;
        for m in chunk {
            let Some(sid) = s(&m[key]) else { continue };
            let Some((cat, true)) = s(&m["category_id"]).and_then(|c| map.get(&c)).or(map.get("")) else { continue };
            let name = json!(s(&m["name"]).unwrap_or_else(|| "Untitled".into()));
            let ext = s(&m["container_extension"]).unwrap_or_else(|| "mp4".into());
            let url = if kind == "movie" { json!(format!("{}/movie/{}/{}/{sid}.{ext}", a.base, a.user, a.pass)) } else { Value::Null };
            let mut cp = json!({});
            for (k, from) in [("director", &["director"][..]), ("actors", &["cast", "actors"]), ("release_date", &["releaseDate", "release_date"]), ("youtube_trailer", &["youtube_trailer", "trailer"]), ("episode_run_time", &["episode_run_time"])] {
                let v = first(m, from);
                if !v.is_null() { cp[k] = v; }
            }
            if m["backdrop_path"].is_array() { cp["backdrop_path"] = m["backdrop_path"].clone(); }
            let created = as_int(&m["added"]).or(as_int(&m["last_modified"])).and_then(|t| chrono::DateTime::from_timestamp(t, 0)).map(db_time).unwrap_or_else(|| now.clone());
            // Details loaded later (custom_properties.detail) survive a sync.
            exec(
                &mut *tx,
                &format!(
                    "INSERT INTO {table} (uuid, name, category_id, m3u_account_id, {key}, logo_url, is_adult, custom_properties, description, year, rating, genre, tmdb_id, imdb_id, created_at, updated_at {extra})
                     VALUES (lower(hex(randomblob(16))),?,?,?,?,?,?,?,?,?,?,?,?,?,?,? {q})
                     ON CONFLICT(m3u_account_id, {key}) DO UPDATE SET name=excluded.name, category_id=excluded.category_id, logo_url=COALESCE(excluded.logo_url,logo_url), is_adult=excluded.is_adult,
                       custom_properties=json_patch(custom_properties, excluded.custom_properties), description=COALESCE(excluded.description,description), year=COALESCE(excluded.year,year),
                       rating=COALESCE(excluded.rating,rating), genre=COALESCE(excluded.genre,genre), tmdb_id=COALESCE(excluded.tmdb_id,tmdb_id), imdb_id=COALESCE(excluded.imdb_id,imdb_id), updated_at=excluded.updated_at {set}",
                    extra = if kind == "movie" { ", url, container_extension" } else { "" },
                    q = if kind == "movie" { ",?,?" } else { "" },
                    set = if kind == "movie" { ", url=excluded.url, container_extension=excluded.container_extension" } else { "" },
                ),
                &{
                    let mut p = vec![
                        name, json!(cat), json!(id), json!(sid), first(m, &["stream_icon", "cover"]), json!(crate::core_logic::parse_is_adult(Some(&m["is_adult"]))), cp, first(m, &["plot", "description"]), year(m),
                        first(m, &["rating"]), first(m, &["genre"]), first(m, &["tmdb_id", "tmdb"]), first(m, &["imdb_id"]), json!(created), json!(now),
                    ];
                    if kind == "movie" { p.extend([url, json!(ext)]); }
                    p
                },
            )
            .await
            .map_err(db)?;
            n += 1;
        }
        tx.commit().await.map_err(db)?;
    }
    if !list.is_empty() {
        exec(&state.db, &format!("DELETE FROM {table} WHERE m3u_account_id=? AND (updated_at IS NULL OR updated_at<?)"), &[json!(id), json!(now)]).await.map_err(db)?;
    }
    Ok(n)
}

const FRESH: i64 = 24 * 3600;
fn stale(cp: &Value) -> bool {
    cp["detail_at"].as_i64().is_none_or(|t| chrono::Utc::now().timestamp() - t > FRESH)
}

/// Load a film's details from the provider unless they are recent.
pub async fn movie_detail(state: &AppState, m: &Value) -> Option<()> {
    if !stale(&m["custom_properties"]) { return None; }
    let a = account(state, m["m3u_account_id"].as_i64()?).await?;
    let v = a.call(state, "get_vod_info", &format!("&vod_id={}", url::form_urlencoded::byte_serialize(text(m, "stream_id").as_bytes()).collect::<String>())).await.ok()?;
    let i = &v["info"];
    let mut d = json!({});
    for (k, from) in [
        ("director", &["director"][..]), ("actors", &["actors", "cast"]), ("country", &["country"]), ("release_date", &["release_date", "releasedate"]), ("youtube_trailer", &["youtube_trailer", "trailer"]),
        ("age", &["age", "mpaa_rating"]), ("o_name", &["o_name"]), ("cover_big", &["cover_big", "movie_image"]), ("bitrate", &["bitrate"]),
    ] {
        let x = first(i, from);
        if !x.is_null() { d[k] = x; }
    }
    for k in ["video", "audio"] { if i[k].is_object() { d[k] = i[k].clone(); } }
    if let Some(b) = i["backdrop_path"].as_array().filter(|b| !b.is_empty()) { d["backdrop_path"] = json!(b); }
    d["detail_at"] = json!(chrono::Utc::now().timestamp());
    exec(
        &state.db,
        "UPDATE vod_movie SET custom_properties=json_patch(custom_properties,?), description=COALESCE(?,description), year=COALESCE(?,year), rating=COALESCE(?,rating), genre=COALESCE(?,genre),
         tmdb_id=COALESCE(?,tmdb_id), imdb_id=COALESCE(?,imdb_id), duration_secs=COALESCE(?,duration_secs), logo_url=COALESCE(logo_url,?) WHERE id=?",
        &[d, first(i, &["plot", "description"]), year(i), first(i, &["rating"]), first(i, &["genre"]), first(i, &["tmdb_id"]), first(i, &["imdb_id"]), seconds(i), first(i, &["movie_image", "cover_big"]), m["id"].clone()],
    )
    .await
    .ok()?;
    Some(())
}

/// Load a series' details and episodes unless they are recent.
pub async fn series_detail(state: &AppState, m: &Value, force: bool) -> Result<(), String> {
    if !force && !stale(&m["custom_properties"]) { return Ok(()); }
    let Some(a) = account(state, m["m3u_account_id"].as_i64().unwrap_or(0)).await else { return Ok(()) };
    let v = a.call(state, "get_series_info", &format!("&series_id={}", url::form_urlencoded::byte_serialize(text(m, "series_id").as_bytes()).collect::<String>())).await?;
    let i = &v["info"];
    // Seasons come as an object keyed by number, or as a list of lists.
    let eps: Vec<&Value> = match &v["episodes"] {
        Value::Object(o) => o.values().filter_map(Value::as_array).flatten().collect(),
        Value::Array(l) => l.iter().flat_map(|x| match x { Value::Array(y) => y.iter().collect(), y => vec![y] }).collect(),
        _ => vec![],
    };
    let run = async {
        let sid = &m["id"];
        let mut tx = state.write().await?;
        let mut keep = Vec::new();
        for e in eps {
            let Some(eid) = s(&e["id"]) else { continue };
            let x = &e["info"];
            let ext = s(&e["container_extension"]).unwrap_or_else(|| "mp4".into());
            let p = [
                json!(as_int(&e["season"]).unwrap_or(1)), json!(as_int(&e["episode_num"]).unwrap_or(0)), json!(s(&e["title"]).unwrap_or_else(|| "Episode".into())),
                json!(format!("{}/series/{}/{}/{eid}.{ext}", a.base, a.user, a.pass)), first(x, &["plot", "description"]), first(x, &["releasedate", "release_date", "air_date"]), first(x, &["rating"]), seconds(x),
                first(x, &["movie_image", "cover_big"]), json!(ext), sid.clone(), json!(eid),
            ];
            let n = exec(&mut *tx, "UPDATE vod_episode SET season=?, episode=?, name=?, url=?, description=?, air_date=?, rating=?, duration_secs=?, logo_url=?, container_extension=? WHERE series_id=? AND stream_id=?", &p).await?.0;
            if n == 0 {
                exec(&mut *tx, "INSERT INTO vod_episode (season, episode, name, url, description, air_date, rating, duration_secs, logo_url, container_extension, series_id, stream_id, uuid) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,lower(hex(randomblob(16))))", &p).await?;
            }
            keep.push(json!(eid));
        }
        if !keep.is_empty() {
            exec(&mut *tx, "DELETE FROM vod_episode WHERE series_id=? AND stream_id NOT IN (SELECT value FROM json_each(?))", &[sid.clone(), json!(keep)]).await?;
        }
        let mut d = json!({ "detail_at": chrono::Utc::now().timestamp() });
        for (k, from) in [("director", &["director"][..]), ("cast", &["cast"]), ("actors", &["cast"]), ("release_date", &["releaseDate", "release_date"]), ("youtube_trailer", &["youtube_trailer"]), ("episode_run_time", &["episode_run_time"])] {
            let x = first(i, from);
            if !x.is_null() { d[k] = x; }
        }
        if let Some(b) = i["backdrop_path"].as_array().filter(|b| !b.is_empty()) { d["backdrop_path"] = json!(b); }
        exec(
            &mut *tx,
            "UPDATE vod_series SET custom_properties=json_patch(custom_properties,?), description=COALESCE(?,description), year=COALESCE(?,year), rating=COALESCE(?,rating), genre=COALESCE(?,genre), tmdb_id=COALESCE(?,tmdb_id), logo_url=COALESCE(logo_url,?) WHERE id=?",
            &[d, first(i, &["plot"]), year(i), first(i, &["rating"]), first(i, &["genre"]), first(i, &["tmdb_id", "tmdb"]), first(i, &["cover"]), sid.clone()],
        )
        .await?;
        tx.commit().await
    };
    run.await.map_err(|e: sqlx::Error| { tracing::error!("vod series: {e}"); "Database error".into() })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fields() {
        assert_eq!(year(&json!({ "name": "Heat (1995)" })), json!(1995));
        assert_eq!(year(&json!({ "releaseDate": "2004-05-01" })), json!(2004));
        assert_eq!(year(&json!({ "name": "Émile (é)" })), Value::Null);
        assert_eq!(seconds(&json!({ "duration": "01:02:03" })), json!(3723));
    }
}
