//! Match channels to guide entries: by tvg-id, by cleaned-up name, then by
//! similarity. Names whose numbers differ ("ESPN" / "ESPN 2") never match.

use serde_json::{json, Value};
use std::collections::HashMap;

use super::channels_api::write_epg;
use crate::settings;
use crate::sqlj::*;
use crate::state::AppState;

const MIN_SCORE: f64 = 0.92;

#[derive(Clone, Default)]
struct Ignore {
    prefixes: Vec<String>,
    suffixes: Vec<String>,
    custom: Vec<String>,
}

fn normalize(s: &str, ig: &Ignore) -> String {
    let mut s = s.to_lowercase();
    for p in &ig.prefixes {
        if let Some(r) = s.strip_prefix(p.as_str()) { s = r.to_string(); }
    }
    for p in &ig.suffixes {
        if let Some(r) = s.strip_suffix(p.as_str()) { s = r.to_string(); }
    }
    for p in &ig.custom { s = s.replace(p.as_str(), " "); }
    // Drop bracketed notes, and a short country prefix such as "US:" or "UK |".
    let (mut out, mut depth) = (String::new(), 0i32);
    for c in s.chars() {
        match c {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = (depth - 1).max(0),
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    if let Some((a, b)) = out.split_once([':', '|']) {
        if a.trim().len() <= 3 && !b.trim().is_empty() { out = b.to_string(); }
    }
    let spaced: String = out.chars().map(|c| if c.is_alphanumeric() { c } else if c == '&' { '&' } else { ' ' }).collect();
    const NOISE: &[&str] = &["hd", "fhd", "uhd", "sd", "4k", "8k", "hevc", "h265", "1080p", "720p", "raw", "vip", "tv", "channel", "the", "network", "east", "backup"];
    let w: Vec<&str> = spaced.split_whitespace().filter(|w| !NOISE.contains(w)).collect();
    if w.is_empty() { spaced.split_whitespace().collect::<Vec<_>>().join(" ") } else { w.join(" ") }
}

fn digits(s: &str) -> String {
    s.chars().filter(char::is_ascii_digit).collect()
}

struct Entry { id: i64, norm: String, digits: String }

struct Index { tvg: HashMap<String, i64>, names: HashMap<String, i64>, all: Vec<Entry> }

impl Index {
    /// `list` is ordered by preference: the first entry wins.
    fn new(list: &[Value], ig: &Ignore) -> Self {
        let mut ix = Index { tvg: HashMap::new(), names: HashMap::new(), all: Vec::new() };
        for d in list {
            let id = d["id"].as_i64().unwrap_or(0);
            ix.tvg.entry(text(d, "tvg_id").to_lowercase()).or_insert(id);
            let norm = normalize(text(d, "name"), ig);
            if !norm.is_empty() {
                ix.names.entry(norm.clone()).or_insert(id);
                ix.all.push(Entry { id, digits: digits(&norm), norm });
            }
        }
        ix
    }
    fn find(&self, tvg: &str, name: &str, ig: &Ignore) -> Option<i64> {
        if !tvg.is_empty() {
            // iptv-org adds the quality to its ids: "6ter.fr@SD".
            let id = tvg.to_lowercase();
            if let Some(i) = self.tvg.get(&id).or_else(|| self.tvg.get(id.split('@').next()?)) { return Some(*i); }
        }
        let n = normalize(name, ig);
        if n.is_empty() { return None; }
        if let Some(i) = self.names.get(&n) { return Some(*i); }
        let d = digits(&n);
        self.all
            .iter()
            .filter(|e| e.digits == d && e.norm.len().abs_diff(n.len()) * 3 <= n.len().max(e.norm.len()))
            // Jaro-Winkler favours a shared beginning ("Trace Naija" / "Trace Latina").
            .filter(|e| strsim::normalized_levenshtein(&e.norm, &n) >= 0.85)
            .map(|e| (strsim::jaro_winkler(&e.norm, &n), e.id))
            .filter(|(s, _)| *s >= MIN_SCORE)
            .max_by(|a, b| a.0.total_cmp(&b.0))
            .map(|x| x.1)
    }
}

/// Match the given channels, or every visible channel without a guide entry.
pub async fn run(state: &AppState, only: Option<Vec<i64>>, single: bool) {
    let done = |msg: String, extra: Value| {
        let mut e = json!({ "message": msg, "refresh_channels": true });
        if let (Some(a), Some(b)) = (e.as_object_mut(), extra.as_object()) { a.extend(b.clone()); }
        state.emit_ws_event(if single { "single_channel_epg_match" } else { "epg_match" }, e);
    };
    let Some(_busy) = state.begin("epg-match") else {
        return done("EPG matching is already running".into(), json!({ "matched": false }));
    };
    match matching(state, only.as_deref()).await {
        Ok((n, total)) if single => {
            let id = only.and_then(|l| l.first().copied());
            let ch = match id { Some(i) => super::channels_api::fetch_one(state, i).await.unwrap_or(Value::Null), None => Value::Null };
            let msg = if n > 0 { "Found a guide entry for this channel" } else { "No matching guide entry found" };
            let _ = total;
            done(msg.into(), json!({ "matched": n > 0, "channel_id": id, "channel": ch }));
        }
        Ok((n, total)) => done(format!("EPG matching complete: {n} of {total} channels matched"), json!({ "matches_count": n })),
        Err(e) => done(format!("EPG matching failed: {}", e.1["error"].as_str().unwrap_or("error")), json!({ "matched": false })),
    }
    crate::epg_import::load_missing(state).await;
}

const ENTRIES: &str = "SELECT d.id, d.tvg_id, d.name FROM epg_epgdata d JOIN epg_epgsource s ON s.id=d.epg_source_id WHERE s.is_active=1 AND s.source_type<>'dummy' ORDER BY s.priority DESC, d.id";

async fn matching(state: &AppState, only: Option<&[i64]>) -> Result<(usize, usize), ApiErr> {
    let cond = match only { Some(l) => format!("id IN ({})", in_list(l)), None => "e_epg_id IS NULL AND hidden_from_output=0".into() };
    let chans = rows(&state.db, &format!("SELECT id, e_name AS name, e_tvg_id AS tvg_id FROM v_channel WHERE {cond}"), &[]).await?;
    let entries = rows(&state.db, ENTRIES, &[]).await?;
    let s = settings::group(state, "epg_settings").await;
    let l = |k: &str| s[k].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_lowercase).filter(|x| !x.is_empty()).collect::<Vec<_>>();
    let ig = if s["epg_match_mode"] == "advanced" {
        Ignore { prefixes: l("epg_match_ignore_prefixes"), suffixes: l("epg_match_ignore_suffixes"), custom: l("epg_match_ignore_custom") }
    } else { Ignore::default() };
    let total = chans.len();
    let st = state.clone();
    let found = tokio::task::spawn_blocking(move || {
        let ix = Index::new(&entries, &ig);
        let mut out = Vec::new();
        for (i, c) in chans.iter().enumerate() {
            if let Some(e) = ix.find(text(c, "tvg_id"), text(c, "name"), &ig) { out.push((c["id"].as_i64().unwrap_or(0), e)); }
            if i % 200 == 199 {
                st.emit_ws_event("epg_matching_progress", json!({ "total": total, "matched": out.len(), "remaining": total - i - 1, "progress_percent": (i + 1) * 100 / total, "stage": "matching" }));
            }
        }
        out
    })
    .await
    .map_err(|_| ApiErr::bad("Matching stopped unexpectedly"))?;
    let mut tx = state.write().await?;
    for (c, e) in &found { write_epg(&mut tx, *c, Some(*e)).await?; }
    tx.commit().await?;
    state.emit_ws_event("epg_matching_progress", json!({ "total": total, "matched": found.len(), "remaining": 0, "progress_percent": 100, "stage": "completed" }));
    Ok((found.len(), total))
}

/// After an import, connect channels whose tvg-id appears in the new guide.
pub async fn by_tvg_id(state: &AppState, source: i64) {
    let r = exec(
        &state.db,
        "UPDATE channels_channel SET epg_data_id=(SELECT id FROM epg_epgdata WHERE epg_source_id=?1 AND tvg_id=channels_channel.tvg_id)
         WHERE epg_data_id IS NULL AND tvg_id<>'' AND EXISTS (SELECT 1 FROM epg_epgdata WHERE epg_source_id=?1 AND tvg_id=channels_channel.tvg_id)",
        &[json!(source)],
    )
    .await;
    if matches!(r, Ok((n, _)) if n > 0) { state.emit_ws_event("epg_data_created", json!({ "source_id": source })); }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names() {
        let ig = Ignore::default();
        let ix = Index::new(&[json!({"id":1,"tvg_id":"espn.us","name":"ESPN"}), json!({"id":2,"tvg_id":"espn2.us","name":"ESPN 2 HD"}), json!({"id":3,"tvg_id":"disc","name":"Discovery Channel"})], &ig);
        assert_eq!(ix.find("ESPN2.us", "x", &ig), Some(2));
        assert_eq!(ix.find("ESPN2.us@SD", "x", &ig), Some(2));
        assert_eq!(ix.find("", "US: ESPN (backup) FHD", &ig), Some(1));
        assert_eq!(ix.find("", "ESPN 3", &ig), None);
        assert_eq!(ix.find("", "Discovry", &ig), Some(3));
        assert_eq!(ix.find("", "Cooking", &ig), None);
        let ix = Index::new(&[json!({"id":1,"tvg_id":"a","name":"Trace Latina"})], &ig);
        assert_eq!(ix.find("", "Trace Naija", &ig), None);
    }
}
