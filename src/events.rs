//! System events, notifications and Connect deliveries (webhooks and scripts).

use serde_json::{json, Value};
use std::process::Stdio;
use std::time::Duration;

use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;

/// Event name and label, shared by the event log and Connect.
pub const EVENTS: &[(&str, &str)] = &[
    ("channel_start", "Channel Started"),
    ("channel_stop", "Channel Stopped"),
    ("channel_reconnect", "Channel Reconnected"),
    ("channel_error", "Channel Error"),
    ("channel_buffering", "Channel Buffering"),
    ("channel_failover", "Channel Failover"),
    ("stream_switch", "Stream Switch"),
    ("recording_start", "Recording Started"),
    ("recording_end", "Recording Ended"),
    ("epg_refresh", "EPG Refreshed"),
    ("epg_error", "EPG Error"),
    ("m3u_refresh", "M3U Refreshed"),
    ("m3u_error", "M3U Error"),
    ("client_connect", "Client Connected"),
    ("client_disconnect", "Client Disconnected"),
    ("login_failed", "Login Failed"),
    ("epg_blocked", "EPG Blocked"),
    ("m3u_blocked", "M3U Blocked"),
    ("vod_start", "VOD Started"),
    ("vod_stop", "VOD Stopped"),
];

pub fn label(event: &str) -> &str {
    EVENTS.iter().find(|(e, _)| *e == event).map(|(_, l)| *l).unwrap_or(event)
}

/// Record an event and deliver it to Connect subscribers, without waiting.
/// `channel` is (uuid, name).
pub fn emit(state: &AppState, event: &'static str, channel: Option<(String, String)>, details: Value) {
    let state = state.clone();
    tokio::spawn(async move {
        tracing::info!("{}{}{details}", label(event), channel.as_ref().map(|c| format!(" [{}] ", c.1)).unwrap_or(" ".into()));
        let (uuid, name) = channel.map(|(u, n)| (json!(u), json!(n))).unwrap_or_default();
        let _ = exec(
            &state.db,
            "INSERT INTO core_systemevent (event_type, message, metadata, channel_uuid, channel_name) VALUES (?,?,?,?,?)",
            &[json!(event), json!(label(event)), json!(details.to_string()), uuid.clone(), name.clone()],
        )
        .await;
        let max = settings::group(&state, "system_settings").await["max_system_events"].as_i64().unwrap_or(100).clamp(10, 10_000);
        let _ = exec(&state.db, "DELETE FROM core_systemevent WHERE id <= (SELECT id FROM core_systemevent ORDER BY id DESC LIMIT 1 OFFSET ?)", &[json!(max)]).await;

        let mut payload = json!({ "event": event, "event_name": label(event), "timestamp": iso(chrono::Utc::now()), "channel_id": uuid, "channel_name": name });
        if let (Some(p), Some(d)) = (payload.as_object_mut(), details.as_object()) {
            for (k, v) in d {
                p.entry(k.clone()).or_insert(v.clone());
            }
        }
        let subs = rows(
            &state.db,
            r#"SELECT s.id, s.payload_template, i.id AS integration_id, i.integration_type AS type, i.config AS "j:config", i.url, i.secret
             FROM connect_eventsubscription s JOIN connect_integration i ON i.id=s.integration_id
             WHERE s.is_active=1 AND i.is_active=1 AND s.event_type=?"#,
            &[json!(event)],
        )
        .await
        .unwrap_or_default();
        for s in subs {
            let _ = deliver(&state, &s, event, &payload).await;
        }
    });
}

/// `{{ name }}` placeholders are replaced with payload values.
pub fn render(template: &str, payload: &Value) -> String {
    let re = regex::Regex::new(r"\{\{\s*([A-Za-z0-9_]+)\s*(?:\|[^}]*)?\}\}").expect("valid regex");
    re.replace_all(template, |c: &regex::Captures| match &payload[&c[1]] {
        Value::Null => String::new(),
        Value::String(s) => serde_json::to_string(s).map(|q| q[1..q.len() - 1].to_string()).unwrap_or_default(),
        v => v.to_string(),
    })
    .trim()
    .to_string()
}

/// Deliver to one integration and log the outcome.
pub async fn deliver(state: &AppState, sub: &Value, event: &str, payload: &Value) -> Result<Value, String> {
    let body = match text(sub, "payload_template") {
        t if !t.trim().is_empty() && text(sub, "type") == "webhook" => render(t, payload),
        _ => payload.to_string(),
    };
    let result = if text(sub, "type") == "script" { script(state, sub, payload).await } else { webhook(state, sub, &body).await };
    let (code, response, error) = match &result {
        Ok(v) => (v["status_code"].clone(), Some(v.to_string()), None),
        Err(e) => (Value::Null, None, Some(e.clone())),
    };
    let _ = exec(
        &state.db,
        "INSERT INTO connect_deliverylog (integration_id, event_type, status_code, success, payload, response_payload, error) VALUES (?,?,?,?,?,?,?)",
        &[sub["integration_id"].clone(), json!(event), code, json!(result.is_ok()), json!(body), json!(response), json!(error)],
    )
    .await;
    let _ = exec(&state.db, "DELETE FROM connect_deliverylog WHERE id <= (SELECT id FROM connect_deliverylog ORDER BY id DESC LIMIT 1 OFFSET 1000)", &[]).await;
    result
}

async fn webhook(state: &AppState, sub: &Value, body: &str) -> Result<Value, String> {
    let url = Some(text(&sub["config"], "url")).filter(|u| !u.is_empty()).unwrap_or(text(sub, "url"));
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("The webhook URL must start with http:// or https://".into());
    }
    let mut req = state.http.post(url).timeout(Duration::from_secs(10)).body(body.to_string());
    if serde_json::from_str::<Value>(body).is_ok() {
        req = req.header("Content-Type", "application/json");
    }
    for (k, v) in sub["config"]["headers"].as_object().into_iter().flatten() {
        if let Some(v) = v.as_str() {
            req = req.header(k, v);
        }
    }
    let secret = text(sub, "secret");
    if !secret.is_empty() {
        use hmac::{Hmac, Mac};
        if let Ok(mut mac) = Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()) {
            mac.update(body.as_bytes());
            req = req.header("X-Dispatcharr-Signature", format!("sha256={}", hex::encode(mac.finalize().into_bytes())));
        }
    }
    let r = req.send().await.map_err(|e| e.without_url().to_string())?;
    let status = r.status();
    let answer: String = r.text().await.unwrap_or_default().chars().take(2000).collect();
    if !status.is_success() {
        return Err(format!("The server answered {status}: {answer}"));
    }
    Ok(json!({ "status_code": status.as_u16(), "body": answer, "success": true }))
}

/// Scripts must live in `<data>/scripts`, so an API call alone cannot run
/// arbitrary programs. Event values are passed as DISPATCHARR_* variables.
async fn script(state: &AppState, sub: &Value, payload: &Value) -> Result<Value, String> {
    let root = tokio::fs::canonicalize(state.data_dir.join("scripts")).await.map_err(|_| "Create a scripts folder inside the data folder first".to_string())?;
    let path = tokio::fs::canonicalize(text(&sub["config"], "path")).await.map_err(|_| "Script not found".to_string())?;
    if !path.starts_with(&root) {
        return Err(format!("Scripts must be inside {}", root.display()));
    }
    let mut cmd = tokio::process::Command::new(&path);
    cmd.env_clear().env("PATH", "/usr/local/bin:/usr/bin:/bin").stdin(Stdio::null()).kill_on_drop(true);
    for (k, v) in payload.as_object().into_iter().flatten() {
        let v = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
        cmd.env(format!("DISPATCHARR_{}", k.to_ascii_uppercase()), v.replace('\0', ""));
    }
    let out = tokio::time::timeout(Duration::from_secs(10), cmd.output()).await.map_err(|_| "The script took longer than 10 seconds".to_string())?.map_err(|e| e.to_string())?;
    let cut = |b: &[u8]| String::from_utf8_lossy(b).chars().take(2000).collect::<String>();
    if !out.status.success() {
        return Err(format!("The script failed ({}): {}", out.status, cut(&out.stderr)));
    }
    Ok(json!({ "exit_code": 0, "stdout": cut(&out.stdout), "stderr": cut(&out.stderr), "success": true }))
}

/// Create or refresh a notification. Users see it until they dismiss it.
pub async fn notify(state: &AppState, key: &str, level: &str, title: &str, message: &str) {
    if int(&state.db, "SELECT COUNT(*) FROM core_systemnotification WHERE notification_key=? AND message=?", &[json!(key), json!(message)]).await.unwrap_or(1) > 0 {
        return;
    }
    let _ = exec(&state.db, "DELETE FROM core_systemnotification WHERE notification_key=?", &[json!(key)]).await;
    if let Ok((_, id)) = exec(
        &state.db,
        "INSERT INTO core_systemnotification (notification_key, level, title, message) VALUES (?,?,?,?)",
        &[json!(key), json!(level), json!(title), json!(message)],
    )
    .await
    {
        state.emit_ws_event("system_notification", json!({ "notification": { "id": id, "notification_key": key, "notification_type": level, "priority": "normal", "title": title, "message": message, "is_dismissed": false } }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn templates() {
        let p = json!({ "channel_name": "A \"B\"", "n": 3 });
        assert_eq!(render(r#"{"text":"{{ channel_name }} {{n}} {{missing}}"}"#, &p), r#"{"text":"A \"B\" 3 "}"#);
    }
}
