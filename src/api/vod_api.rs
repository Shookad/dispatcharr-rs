//! Films and series for the web UI, and their playback.

use axum::{
    extract::{Extension, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::{json, Value};

use super::input::{Input, Qs};
use crate::auth::{authorize_xc, AuthUser};
use crate::gate::ClientIp;
use crate::sqlj::*;
use crate::state::AppState;
use crate::{provider, relay, vod_sync};

/// Users can be barred from films or series, and from adult titles.
pub async fn scope(state: &AppState, u: &AuthUser, table: &str) -> String {
    if u.is_admin() {
        return "1".into();
    }
    let cp = row(&state.db, r#"SELECT custom_properties AS "j:cp" FROM accounts_user WHERE id=?"#, &[json!(u.id)]).await.ok().flatten().map(|r| r["cp"].clone()).unwrap_or(Value::Null);
    let key = if table == "vod_movie" { "vod_movies_enabled" } else { "vod_series_enabled" };
    if cp.get(key).is_some_and(|v| !truthy(v)) {
        return "0".into();
    }
    if truthy(&cp["hide_adult_content"]) { "x.is_adult=0".into() } else { "1".into() }
}

/// Images live on the title itself, so a logo's number is the title's:
/// films are even, series are odd.
fn logo(v: &Value, odd: i64) -> Value {
    let Some(u) = v["logo_url"].as_str().filter(|u| !u.is_empty()) else { return Value::Null };
    let id = v["id"].as_i64().unwrap_or(0) * 2 + odd;
    json!({ "id": id, "name": v["name"], "url": u, "cache_url": format!("/api/vod/vodlogos/{id}/cache/") })
}

const COLS: &str = r#"x.id, x.uuid, x.name, x.description, x.year, x.rating, x.genre, x.tmdb_id, x.imdb_id, x.logo_url, x.is_adult AS "b:is_adult", x.custom_properties AS "j:custom_properties",
  x.category_id, x.m3u_account_id, x.created_at AS "t:created_at", x.updated_at AS "t:updated_at""#;

fn select(table: &str) -> String {
    if table == "vod_movie" {
        format!("SELECT {COLS}, x.duration_secs, x.stream_id, x.container_extension, x.url FROM vod_movie x")
    } else {
        format!("SELECT {COLS}, NULL AS duration_secs, x.series_id, (SELECT COUNT(*) FROM vod_episode WHERE series_id=x.id) AS episode_count FROM vod_series x")
    }
}
fn shape(mut v: Value, odd: i64) -> Value {
    v["logo"] = logo(&v, odd);
    if let Some(o) = v.as_object_mut() {
        // The URL contains the provider's credentials.
        o.remove("url");
        o.remove("logo_url");
    }
    v
}

async fn conditions(state: &AppState, u: &AuthUser, q: &Qs, table: &str) -> (String, Vec<Value>) {
    let mut w = vec![scope(state, u, table).await];
    let mut p = vec![];
    if let Some(s) = q.s("search").or(q.s("name")) {
        w.push("x.name LIKE ? ESCAPE '\\'".into());
        p.push(like(s));
    }
    if let Some(c) = q.s("category") {
        // The UI sends "Name|movie".
        match c.parse::<i64>() {
            Ok(i) => w.push(format!("x.category_id={i}")),
            Err(_) => {
                let (n, t) = c.rsplit_once('|').unwrap_or((c, if table == "vod_movie" { "movie" } else { "series" }));
                w.push("x.category_id IN (SELECT id FROM vod_vodcategory WHERE name=? AND category_type=?)".into());
                p.extend([json!(n), json!(t)]);
            }
        }
    }
    if let Some(a) = q.int("m3u_account") {
        w.push(format!("x.m3u_account_id={a}"));
    }
    if let Some(y) = q.int("year") {
        w.push(format!("x.year={y}"));
    }
    (w.join(" AND "), p)
}

async fn listing(state: &AppState, u: &AuthUser, q: &Qs, table: &str) -> ApiResult {
    let (w, p) = conditions(state, u, q, table).await;
    let (page, size) = page_of(q, 50, 5000);
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM {table} x WHERE {w}"), &p).await?;
    let l = rows(&state.db, &format!("{} WHERE {w} ORDER BY x.name COLLATE NOCASE, x.id LIMIT {size} OFFSET {}", select(table), (page - 1) * size), &p).await?;
    ok(paginated(n, page, size, l.into_iter().map(|v| shape(v, (table != "vod_movie") as i64)).collect()))
}
pub async fn movies(State(s): State<AppState>, u: AuthUser, q: Qs) -> ApiResult { listing(&s, &u, &q, "vod_movie").await }
pub async fn series(State(s): State<AppState>, u: AuthUser, q: Qs) -> ApiResult { listing(&s, &u, &q, "vod_series").await }

pub async fn all(State(state): State<AppState>, u: AuthUser, q: Qs) -> ApiResult {
    let (wm, pm) = conditions(&state, &u, &q, "vod_movie").await;
    let (ws, ps) = conditions(&state, &u, &q, "vod_series").await;
    let p: Vec<Value> = pm.into_iter().chain(ps).collect();
    let c = "x.id, x.uuid, x.name, x.description, x.year, x.rating, x.genre, x.logo_url, x.custom_properties AS \"j:custom_properties\", x.created_at AS \"t:created_at\", x.updated_at AS \"t:updated_at\"";
    let (page, size) = page_of(&q, 24, 500);
    let n = int(&state.db, &format!("SELECT (SELECT COUNT(*) FROM vod_movie x WHERE {wm})+(SELECT COUNT(*) FROM vod_series x WHERE {ws})"), &p).await?;
    let l = rows(
        &state.db,
        &format!("SELECT * FROM (SELECT {c}, x.duration_secs AS duration, 'movie' AS content_type FROM vod_movie x WHERE {wm} UNION ALL SELECT {c}, NULL, 'series' FROM vod_series x WHERE {ws}) ORDER BY name COLLATE NOCASE, id LIMIT {size} OFFSET {}", (page - 1) * size),
        &p,
    )
    .await?;
    ok(paginated(n, page, size, l.into_iter().map(|v| { let odd = (v["content_type"] == "series") as i64; shape(v, odd) }).collect()))
}

pub async fn categories(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let mut l = rows(&state.db, "SELECT id, name, category_type FROM vod_vodcategory ORDER BY name COLLATE NOCASE", &[]).await?;
    let r = rows(&state.db, r#"SELECT category_id AS category, m3u_account_id AS m3u_account, enabled AS "b:enabled", custom_properties AS "j:custom_properties" FROM vod_vodcategoryrelation"#, &[]).await?;
    for c in &mut l {
        c["category_type_display"] = json!(if c["category_type"] == "movie" { "Movie" } else { "Series" });
        c["m3u_accounts"] = json!(r.iter().filter(|r| r["category"] == c["id"]).collect::<Vec<_>>());
    }
    ok(json!(l))
}

pub async fn raw(state: &AppState, u: &AuthUser, table: &str, id: i64) -> Result<Value, ApiErr> {
    let sc = scope(state, u, table).await;
    row(&state.db, &format!("{} WHERE x.id=? AND {sc}", select(table)), &[json!(id)]).await?.ok_or_else(|| ApiErr::not_found("Title not found"))
}
async fn account(state: &AppState, v: &Value) -> Value {
    row(&state.db, "SELECT id, name, account_type FROM m3u_m3uaccount WHERE id=?", &[v["m3u_account_id"].clone()]).await.ok().flatten().unwrap_or(Value::Null)
}
async fn category(state: &AppState, v: &Value) -> Value {
    row(&state.db, "SELECT id, name, category_type FROM vod_vodcategory WHERE id=?", &[v["category_id"].clone()]).await.ok().flatten().unwrap_or(Value::Null)
}
pub async fn movie(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(shape(raw(&state, &u, "vod_movie", id).await?, 0))
}
pub async fn one_series(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    ok(shape(raw(&state, &u, "vod_series", id).await?, 1))
}
async fn providers(state: &AppState, u: &AuthUser, table: &str, id: i64) -> ApiResult {
    let v = raw(state, u, table, id).await?;
    let cp = &v["custom_properties"];
    let h = as_int(&cp["video"]["height"]);
    ok(json!([{
        "id": id, "stream_id": v.get("stream_id"), "external_series_id": v.get("series_id"), "container_extension": v.get("container_extension"), "m3u_account": account(state, &v).await,
        "category": category(state, &v).await, "stream_name": v["name"], "quality_info": h.map(|h| json!({ "quality": format!("{h}p") })), "custom_properties": { "detailed_info": { "video": cp["video"], "audio": cp["audio"] } }
    }]))
}
pub async fn movie_providers(State(s): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult { providers(&s, &u, "vod_movie", id).await }
pub async fn series_providers(State(s): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult { providers(&s, &u, "vod_series", id).await }

fn or_empty(v: &Value) -> Value {
    if v.is_null() { json!("") } else { v.clone() }
}
fn list_of(v: &Value) -> Value {
    if v.is_array() { v.clone() } else { json!([]) }
}

/// Film details, loaded from the provider when missing or a day old.
pub async fn movie_full(state: &AppState, u: &AuthUser, id: i64) -> Result<Value, ApiErr> {
    let m = raw(state, u, "vod_movie", id).await?;
    if vod_sync::movie_detail(state, &m).await.is_some() { raw(state, u, "vod_movie", id).await } else { Ok(m) }
}
pub async fn movie_info(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    let m = movie_full(&state, &u, id).await?;
    let c = &m["custom_properties"];
    let img = logo(&m, 0)["cache_url"].clone();
    let obj = |v: &Value| if v.is_object() { v.clone() } else { json!({}) };
    ok(json!({
        "id": id, "uuid": m["uuid"], "stream_id": m["stream_id"], "name": m["name"], "o_name": or_empty(&c["o_name"]), "description": m["description"], "plot": m["description"], "year": m["year"],
        "release_date": or_empty(&c["release_date"]), "genre": or_empty(&m["genre"]), "director": or_empty(&c["director"]), "actors": or_empty(&c["actors"]), "country": or_empty(&c["country"]), "rating": m["rating"],
        "tmdb_id": m["tmdb_id"], "imdb_id": m["imdb_id"], "youtube_trailer": or_empty(&c["youtube_trailer"]), "duration_secs": m["duration_secs"], "age": or_empty(&c["age"]), "backdrop_path": list_of(&c["backdrop_path"]),
        "cover": or_empty(&img), "cover_big": or_empty(&img), "movie_image": or_empty(&img), "bitrate": as_int(&c["bitrate"]).unwrap_or(0), "video": obj(&c["video"]), "audio": obj(&c["audio"]),
        "container_extension": m["container_extension"], "direct_source": "", "category_id": m["category_id"], "added": m["created_at"], "m3u_account": account(&state, &m).await
    }))
}

pub async fn episodes_of(state: &AppState, series: i64) -> Result<Vec<Value>, ApiErr> {
    Ok(rows(&state.db, "SELECT id, uuid, season AS season_number, episode AS episode_number, name AS title, description AS plot, air_date, rating, duration_secs, logo_url AS movie_image, container_extension, stream_id FROM vod_episode WHERE series_id=? ORDER BY season, episode, id", &[json!(series)]).await?)
}
pub async fn series_info(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>, q: Qs) -> ApiResult {
    let mut m = raw(&state, &u, "vod_series", id).await?;
    let problem = vod_sync::series_detail(&state, &m, q.flag("force_refresh")).await.err();
    m = raw(&state, &u, "vod_series", id).await?;
    let mut seasons = json!({});
    let eps = episodes_of(&state, id).await?;
    for e in &eps {
        let k = e["season_number"].to_string();
        if !seasons[&k].is_array() {
            seasons[&k] = json!([]);
        }
        if let Some(l) = seasons[&k].as_array_mut() {
            l.push(e.clone());
        }
    }
    if let (Some(e), true) = (problem, eps.is_empty()) {
        return Err(ApiErr(StatusCode::BAD_GATEWAY, json!({ "error": e, "detail": e })));
    }
    let c = &m["custom_properties"];
    let cat = category(&state, &m).await;
    ok(json!({
        "id": id, "series_id": m["series_id"], "name": m["name"], "description": m["description"], "year": m["year"], "genre": or_empty(&m["genre"]), "rating": m["rating"], "tmdb_id": m["tmdb_id"], "imdb_id": m["imdb_id"],
        "category_id": cat["id"], "category_name": cat["name"], "cover": logo(&m, 1), "backdrop_path": list_of(&c["backdrop_path"]), "release_date": or_empty(&c["release_date"]),
        "last_refreshed": c["detail_at"].as_i64().and_then(|t| chrono::DateTime::from_timestamp(t, 0)).map(iso), "custom_properties": c, "m3u_account": account(&state, &m).await,
        "episode_count": eps.len(), "episodes_fetched": true, "detailed_fetched": true, "episodes": seasons
    }))
}
pub async fn series_episodes(State(state): State<AppState>, u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    raw(&state, &u, "vod_series", id).await?;
    ok(json!(episodes_of(&state, id).await?))
}
pub async fn episodes(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (page, size) = page_of(&q, 50, 5000);
    let w = q.int("series").map(|s| format!("series_id={s}")).unwrap_or("1".into());
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM vod_episode WHERE {w}"), &[]).await?;
    let l = rows(&state.db, &format!("SELECT id, uuid, series_id AS series, season AS season_number, episode AS episode_number, name, description, air_date, rating, duration_secs FROM vod_episode WHERE {w} ORDER BY series_id, season, episode LIMIT {size} OFFSET {}", (page - 1) * size), &[]).await?;
    ok(paginated(n, page, size, l))
}
pub async fn sync_all(State(state): State<AppState>, _u: AuthUser) -> ApiResult {
    let s = state.clone();
    tokio::spawn(async move { sync_enabled(&s).await });
    accepted(json!({ "success": true, "message": "VOD refresh started" }))
}
pub async fn sync_enabled(state: &AppState) {
    for id in ids(&state.db, "SELECT id FROM m3u_m3uaccount WHERE is_active=1 AND account_type='XC' AND json_extract(custom_properties,'$.enable_vod') IN (1,'true')", &[]).await.unwrap_or_default() {
        vod_sync::sync_account(state, id).await;
    }
}

// ------------------------------------------------------------------- logos

const LOGOS: &str = "(SELECT id*2 AS id, name, logo_url AS url, 1 AS m, 0 AS s FROM vod_movie WHERE logo_url<>'' UNION ALL SELECT id*2+1, name, logo_url, 0, 1 FROM vod_series WHERE logo_url<>'')";
pub async fn logos(State(state): State<AppState>, _u: AuthUser, q: Qs) -> ApiResult {
    let (mut w, mut p) = (vec!["1"], vec![]);
    if let Some(n) = q.s("name") {
        w.push("name LIKE ? ESCAPE '\\'");
        p.push(like(n));
    }
    match q.s("used") {
        Some("movies") => w.push("m=1"),
        Some("series") => w.push("s=1"),
        // A picture belongs to its title here, so none is ever unused.
        Some("false") => w.push("0"),
        _ => {}
    }
    let w = w.join(" AND ");
    let (page, size) = page_of(&q, 25, 1000);
    let n = int(&state.db, &format!("SELECT COUNT(*) FROM {LOGOS} WHERE {w}"), &p).await?;
    let mut l = rows(&state.db, &format!("SELECT id, name, url, m AS movie_count, s AS series_count FROM {LOGOS} WHERE {w} ORDER BY name COLLATE NOCASE LIMIT {size} OFFSET {}", (page - 1) * size), &p).await?;
    for v in &mut l {
        v["cache_url"] = json!(format!("/api/vod/vodlogos/{}/cache/", v["id"]));
        v["is_used"] = json!(true);
        v["item_names"] = json!([v["name"]]);
    }
    ok(paginated(n, page, size, l))
}
fn place(id: i64) -> (&'static str, i64) {
    (if id % 2 == 0 { "vod_movie" } else { "vod_series" }, id / 2)
}
async fn drop_logos(state: &AppState, list: &[i64]) -> Result<u64, ApiErr> {
    let mut n = 0;
    for id in list {
        let (t, i) = place(*id);
        n += exec(&state.db, &format!("UPDATE {t} SET logo_url=NULL WHERE id=?"), &[json!(i)]).await?.0;
    }
    Ok(n)
}
pub async fn delete_logo(State(state): State<AppState>, _u: AuthUser, Path(id): Path<i64>) -> ApiResult {
    drop_logos(&state, &[id]).await?;
    no_content()
}
pub async fn delete_logos(State(state): State<AppState>, _u: AuthUser, b: Input) -> ApiResult {
    let n = drop_logos(&state, &int_list(b.v.get("logo_ids"))).await?;
    ok(json!({ "deleted_count": n, "message": format!("Deleted {n} logos") }))
}
pub async fn cleanup_logos(_u: AuthUser) -> ApiResult {
    ok(json!({ "deleted_count": 0, "message": "No unused logos" }))
}
pub async fn logo_image(State(state): State<AppState>, Path(id): Path<i64>) -> Response {
    let (t, i) = place(id);
    match row(&state.db, &format!("SELECT logo_url AS u FROM {t} WHERE id=?"), &[json!(i)]).await {
        Ok(Some(r)) if !text(&r, "u").is_empty() => super::images::proxied(&state, text(&r, "u")).await,
        _ => (StatusCode::NOT_FOUND, "No image").into_response(),
    }
}

// ---------------------------------------------------------------- playback

async fn play(state: &AppState, h: &HeaderMap, ip: ClientIp, user: Option<&AuthUser>, kind: &'static str, cond: &str, key: Value) -> Response {
    let sql = if kind == "movie" {
        format!("SELECT x.uuid, x.name, x.url, x.m3u_account_id AS acc, x.year, x.rating, x.genre, x.duration_secs, x.description, x.logo_url, x.tmdb_id, x.imdb_id FROM vod_movie x WHERE x.{cond}")
    } else {
        format!(
            "SELECT x.uuid, x.name AS episode_name, x.url, s.m3u_account_id AS acc, s.name AS series_name, x.season AS season_number, x.episode AS episode_number, x.air_date, x.rating, x.duration_secs, x.description, COALESCE(x.logo_url,s.logo_url) AS logo_url
             FROM vod_episode x JOIN vod_series s ON s.id=x.series_id WHERE x.{cond}"
        )
    };
    let Ok(Some(mut v)) = row(&state.db, &sql, &[key]).await else { return (StatusCode::NOT_FOUND, "Title not found").into_response() };
    let (url, uuid, acc) = (text(&v, "url").to_string(), text(&v, "uuid").to_string(), v["acc"].as_i64());
    if url.is_empty() {
        return (StatusCode::NOT_FOUND, "This title has no stream").into_response();
    }
    if let Some(o) = v.as_object_mut() {
        o.remove("url");
        o.remove("acc");
    }
    let name = if kind == "movie" { text(&v, "name").to_string() } else { format!("{} - {}", text(&v, "series_name"), text(&v, "episode_name")) };
    let content = json!({ "content_uuid": uuid, "content_name": name, "content_metadata": v });
    let viewer = relay::Viewer { ip: ip.0.to_string(), ua: super::proxy_api::agent(h), user_id: user.map(|u| u.id) };
    let targets = provider::targets(state, acc, &url).await;
    relay::serve(state, h, viewer, kind, &uuid, content, targets).await
}

/// `/proxy/vod/{movie|episode}/{uuid}`, the player of the web UI.
pub async fn stream(State(state): State<AppState>, Extension(ip): Extension<ClientIp>, h: HeaderMap, Path((kind, id)): Path<(String, String)>, q: Qs) -> Response {
    let kind = match kind.as_str() { "movie" => "movie", "episode" => "episode", _ => return (StatusCode::NOT_FOUND, "Unknown type").into_response() };
    let user = match q.s("token").and_then(|t| crate::auth::decode_access_token(t, &state.jwt_secret)) { Some(i) => crate::auth::user_by_id(&state, i).await, None => None };
    play(&state, &h, ip, user.as_ref(), kind, "uuid=?", json!(id.replace('-', "").to_lowercase())).await
}

async fn xc(state: AppState, ip: ClientIp, h: HeaderMap, (u, p, f): (String, String, String), kind: &'static str) -> Response {
    let Some(user) = authorize_xc(&state, &u, &p).await else { return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response() };
    let table = if kind == "movie" { "vod_movie" } else { "vod_series" };
    if scope(&state, &user, table).await == "0" {
        return (StatusCode::FORBIDDEN, "Not allowed").into_response();
    }
    let id: i64 = f.split('.').next().and_then(|x| x.parse().ok()).unwrap_or(0);
    play(&state, &h, ip, Some(&user), kind, "id=?", json!(id)).await
}
pub async fn xc_movie(State(s): State<AppState>, Extension(ip): Extension<ClientIp>, h: HeaderMap, Path(p): Path<(String, String, String)>) -> Response { xc(s, ip, h, p, "movie").await }
pub async fn xc_episode(State(s): State<AppState>, Extension(ip): Extension<ClientIp>, h: HeaderMap, Path(p): Path<(String, String, String)>) -> Response { xc(s, ip, h, p, "episode").await }

pub async fn stats(State(state): State<AppState>, u: AuthUser) -> ApiResult {
    super::proxy_api::admin(&u)?;
    ok(relay::vod_stats(&state))
}
pub async fn stop_client(State(state): State<AppState>, u: AuthUser, b: Input) -> ApiResult {
    super::proxy_api::admin(&u)?;
    let id = text(&b.v, "client_id");
    if relay::stop_client(&state, id) { ok(json!({ "message": "Client stopped", "client_id": id })) } else { Err(ApiErr::not_found("Client not found")) }
}
