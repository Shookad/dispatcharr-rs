//! Provider connections: one URL per account profile, each with its own limit.

use serde_json::{json, Value};

use crate::m3u_refresh::apply_pattern;
use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;

#[derive(Clone, Debug)]
pub struct Target {
    pub url: String,
    /// Account profile; also the key of its connection counter. 0: no account.
    pub profile_id: i64,
    pub profile_name: String,
    pub account_id: i64,
    pub account_name: String,
    pub max: i64,
    pub ua: String,
    pub info: Value,
}

pub async fn default_agent(state: &AppState) -> String {
    let id = settings::group(state, "stream_settings").await["default_user_agent"].clone();
    match row(&state.db, "SELECT user_agent FROM core_useragent WHERE id=?", &[json!(as_int(&id))]).await {
        Ok(Some(r)) => text(&r, "user_agent").to_string(),
        _ => "Dispatcharr/0.35.1".into(),
    }
}

/// The ways to reach `url` through its account, default profile first.
pub async fn targets(state: &AppState, account: Option<i64>, url: &str) -> Vec<Target> {
    let ua = default_agent(state).await;
    let Some(acc) = account.filter(|a| *a > 0) else {
        return vec![Target { url: url.into(), profile_id: 0, profile_name: "Default".into(), account_id: 0, account_name: "Custom".into(), max: 0, ua, info: Value::Null }];
    };
    rows(
        &state.db,
        r#"SELECT p.id, p.name, p.is_default, p.max_streams AS pm, a.max_streams AS am, p.search_pattern AS s, p.replace_pattern AS r, a.name AS account, u.user_agent AS ua, p.custom_properties AS "j:cp"
         FROM m3u_m3uaccountprofile p JOIN m3u_m3uaccount a ON a.id=p.m3u_account_id LEFT JOIN core_useragent u ON u.id=a.user_agent_id
         WHERE a.id=? AND a.is_active=1 AND p.is_active=1 ORDER BY p.is_default DESC, p.id"#,
        &[json!(acc)],
    )
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|p| Target {
        url: apply_pattern(url, text(&p, "s"), text(&p, "r")),
        profile_id: p["id"].as_i64().unwrap_or(0),
        profile_name: text(&p, "name").into(),
        account_id: acc,
        account_name: text(&p, "account").into(),
        // The account's own limit applies to its default profile.
        max: p[if truthy(&p["is_default"]) { "am" } else { "pm" }].as_i64().unwrap_or(0),
        ua: p["ua"].as_str().map(str::to_string).unwrap_or_else(|| ua.clone()),
        info: p["cp"]["server_info"].clone(),
    })
    .collect()
}
