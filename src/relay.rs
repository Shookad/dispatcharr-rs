//! Passes films, episodes and catch-up programmes from the provider to one
//! viewer, with seeking.
//!
//! A player that seeks opens a new request. Requests of the same viewer for
//! the same item share one session: the newest replaces the previous one, so
//! a viewer never needs more than one provider connection.

use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use tokio::sync::watch;

use crate::provider::Target;
use crate::state::AppState;

pub struct Relay {
    pub id: String,
    /// "movie", "episode" or "catchup"
    pub kind: &'static str,
    pub content: Value,
    pub ip: String,
    pub ua: String,
    pub user_id: Option<i64>,
    pub target: Target,
    pub started: i64,
    pub last: AtomicI64,
    pub bytes: AtomicU64,
    pub size: AtomicU64,
    pub offset: AtomicU64,
    open: AtomicUsize,
    turn: watch::Sender<u64>,
}

pub struct Viewer {
    pub ip: String,
    pub ua: String,
    pub user_id: Option<i64>,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn announce(state: &AppState, r: &Relay, event: &str) {
    if r.kind != "catchup" {
        state.emit_ws_event(event, json!({ "client_id": r.id, "client_ip": r.ip, "user_id": r.user_id, "content_type": r.kind, "content_name": r.content["content_name"], "content_uuid": r.content["content_uuid"] }));
    }
}

/// End a session at once; also closes its provider connection.
pub fn stop(state: &AppState, key: &str) -> bool {
    let Some((_, r)) = state.relays.remove(key) else { return false };
    r.turn.send_modify(|t| *t += 1);
    state.release_profile_slot(r.target.profile_id);
    announce(state, &r, "vod_stopped");
    true
}
pub fn stop_client(state: &AppState, id: &str) -> bool {
    let key = state.relays.iter().find(|r| r.id == id).map(|r| r.key().clone());
    key.is_some_and(|k| stop(state, &k))
}

struct Open(Arc<Relay>);
impl Drop for Open {
    fn drop(&mut self) {
        self.0.last.store(now(), Relaxed);
        self.0.open.fetch_sub(1, Relaxed);
    }
}

/// Close sessions nobody has read from for a while. Called every few seconds.
pub fn reap(state: &AppState) {
    let old: Vec<String> = state.relays.iter().filter(|r| r.open.load(Relaxed) == 0 && now() - r.last.load(Relaxed) > 15).map(|r| r.key().clone()).collect();
    for k in old {
        stop(state, &k);
    }
}

async fn fetch(state: &AppState, t: &Target, headers: &HeaderMap) -> Result<reqwest::Response, u16> {
    let mut rq = state.http.get(&t.url).header("User-Agent", &t.ua);
    if let Some(r) = headers.get(header::RANGE) {
        rq = rq.header(header::RANGE, r.clone());
    }
    let r = tokio::time::timeout(std::time::Duration::from_secs(20), rq.send()).await.map_err(|_| 504u16)?.map_err(|_| 502u16)?;
    if r.status().is_success() || r.status() == StatusCode::RANGE_NOT_SATISFIABLE { Ok(r) } else { Err(r.status().as_u16()) }
}

pub async fn serve(state: &AppState, headers: &HeaderMap, v: Viewer, kind: &'static str, item: &str, content: Value, targets: Vec<Target>) -> Response {
    let key = format!("{kind}:{item}:{}:{}:{}", v.user_id.unwrap_or(0), v.ip, v.ua);
    let known = state.relays.get(&key).map(|r| r.clone());
    let (relay, resp) = match known {
        Some(r) => {
            r.turn.send_modify(|t| *t += 1);
            match fetch(state, &r.target, headers).await {
                Ok(x) => (r, x),
                Err(_) => return (StatusCode::BAD_GATEWAY, "The provider did not deliver this item").into_response(),
            }
        }
        None => {
            let (mut full, mut found) = (true, None);
            for t in targets {
                if !state.reserve_profile_slot(t.profile_id, t.max) {
                    continue;
                }
                full = false;
                match fetch(state, &t, headers).await {
                    Ok(x) => {
                        found = Some((t, x));
                        break;
                    }
                    Err(_) => state.release_profile_slot(t.profile_id),
                }
            }
            let Some((t, x)) = found else {
                return if full { (StatusCode::SERVICE_UNAVAILABLE, "All provider connections are in use") } else { (StatusCode::BAD_GATEWAY, "The provider did not deliver this item") }.into_response();
            };
            let r = Arc::new(Relay {
                id: uuid::Uuid::new_v4().to_string(), kind, content, ip: v.ip, ua: v.ua, user_id: v.user_id, target: t, started: now(), last: AtomicI64::new(now()),
                bytes: AtomicU64::new(0), size: AtomicU64::new(0), offset: AtomicU64::new(0), open: AtomicUsize::new(0), turn: watch::channel(0).0,
            });
            // Two first requests at the same time: the later one gives its slot back.
            if let Some(old) = state.relays.insert(key, r.clone()) {
                old.turn.send_modify(|t| *t += 1);
                state.release_profile_slot(old.target.profile_id);
            }
            announce(state, &r, "vod_started");
            (r, x)
        }
    };

    let mut out = Response::builder().status(resp.status().as_u16());
    for h in [header::CONTENT_TYPE, header::CONTENT_LENGTH, header::CONTENT_RANGE, header::ACCEPT_RANGES] {
        if let Some(x) = resp.headers().get(h.as_str()) {
            out = out.header(h, x.as_bytes());
        }
    }
    // "bytes 100-199/5000"
    if let Some((r, total)) = resp.headers().get("content-range").and_then(|c| c.to_str().ok()).and_then(|c| c.strip_prefix("bytes ")?.split_once('/')) {
        relay.size.store(total.parse().unwrap_or(0), Relaxed);
        relay.offset.store(r.split('-').next().and_then(|a| a.parse().ok()).unwrap_or(0), Relaxed);
    } else if let Some(n) = resp.content_length() {
        relay.size.store(n, Relaxed);
        relay.offset.store(0, Relaxed);
    }
    relay.open.fetch_add(1, Relaxed);
    let guard = Open(relay.clone());
    let mut turn = relay.turn.subscribe();
    let mut body = resp.bytes_stream();
    let stream = async_stream::stream! {
        let _guard = guard;
        loop {
            tokio::select! {
                c = body.next() => match c {
                    Some(Ok(b)) => {
                        relay.bytes.fetch_add(b.len() as u64, Relaxed);
                        relay.last.store(now(), Relaxed);
                        yield Ok::<_, std::io::Error>(b);
                    }
                    Some(Err(_)) => { yield Err(std::io::Error::other("provider connection lost")); break; }
                    None => break,
                },
                _ = turn.changed() => break,
            }
        }
    };
    out.header(header::CACHE_CONTROL, "no-store").body(Body::from_stream(stream)).unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn connection(r: &Relay) -> Value {
    let (size, off) = (r.size.load(Relaxed), r.offset.load(Relaxed));
    let secs = (now() - r.started).max(1);
    let bytes = r.bytes.load(Relaxed);
    json!({
        "client_id": r.id, "session_id": r.id, "client_ip": r.ip, "ip_address": r.ip, "user_agent": r.ua, "user_id": r.user_id, "connected_at": r.started, "duration": secs,
        "bytes_sent": bytes, "bytes_streamed": bytes, "avg_bitrate_kbps": bytes * 8 / 1000 / secs as u64, "total_content_size": size, "last_seek_byte": off,
        "last_seek_percentage": if size > 0 { off as f64 * 100.0 / size as f64 } else { 0.0 }, "last_seek_timestamp": r.last.load(Relaxed), "last_activity": r.last.load(Relaxed),
        "m3u_profile": { "profile_name": r.target.profile_name, "account_name": r.target.account_name, "account_id": r.target.account_id, "m3u_profile_id": r.target.profile_id, "max_streams": r.target.max },
    })
}

pub fn vod_stats(state: &AppState) -> Value {
    let mut out: Vec<Value> = Vec::new();
    let mut n = 0;
    for r in state.relays.iter().filter(|r| r.kind != "catchup") {
        n += 1;
        let c = connection(&r);
        match out.iter_mut().find(|o| o["content_uuid"] == r.content["content_uuid"]) {
            Some(o) => {
                if let Some(l) = o["connections"].as_array_mut() { l.push(c); }
                o["connection_count"] = json!(o["connection_count"].as_i64().unwrap_or(0) + 1);
            }
            None => {
                let mut o = r.content.clone();
                o["content_type"] = json!(r.kind);
                o["connections"] = json!([c]);
                o["connection_count"] = json!(1);
                out.push(o);
            }
        }
    }
    json!({ "vod_connections": out, "total_connections": n, "timestamp": now() })
}

pub fn catchup_stats(state: &AppState) -> Value {
    let l: Vec<Value> = state.relays.iter().filter(|r| r.kind == "catchup").map(|r| {
        let mut o = r.content.clone();
        o["session_id"] = json!(r.id);
        o["playback_base_secs"] = json!(0);
        o["position_anchor_at"] = json!(r.started);
        o["paused"] = json!(false);
        o["connection_count"] = json!(1);
        o["connections"] = json!([connection(&r)]);
        o
    }).collect();
    json!({ "total_connections": l.len(), "timeshift_sessions": l, "timestamp": now() })
}
