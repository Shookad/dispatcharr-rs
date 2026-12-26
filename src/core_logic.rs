use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};

pub const M3U_HASH_KEY_FIELDS: &[&str] = &["name", "url", "tvg_id", "m3u_id", "group"];
pub const UNUSABLE_M3U_HASH_KEY_MESSAGE: &str =
    "M3U Hash Key must include at least one field: group, m3u_id, name, tvg_id, url.";

/// Parse a comma-separated M3U hash key CSV into field names, preserving order and deduplicating.
pub fn parse_m3u_hash_keys(value: Option<&str>, strict: bool) -> Result<Vec<String>, String> {
    let raw = match value {
        Some(v) => v,
        None => return Ok(Vec::new()),
    };

    let allowed: HashSet<&str> = M3U_HASH_KEY_FIELDS.iter().copied().collect();
    let mut keys = Vec::new();
    let mut seen = HashSet::new();
    let mut invalid = Vec::new();

    for token in raw.split(',') {
        let key = token.trim();
        if key.is_empty() {
            continue;
        }
        if !allowed.contains(key) {
            if !invalid.iter().any(|x| x == key) {
                invalid.push(key.to_string());
            }
            continue;
        }
        if seen.insert(key.to_string()) {
            keys.push(key.to_string());
        }
    }

    if strict && !invalid.is_empty() {
        let mut sorted_allowed: Vec<&str> = M3U_HASH_KEY_FIELDS.to_vec();
        sorted_allowed.sort_unstable();
        return Err(format!(
            "Invalid hash key field(s): {}. Allowed fields: {}.",
            invalid.join(", "),
            sorted_allowed.join(", ")
        ));
    }

    Ok(keys)
}

/// Return true when a provider adult flag is 1 or "1".
pub fn parse_is_adult(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        Some(Value::String(s)) => s.trim().parse::<i64>().ok() == Some(1),
        Some(Value::Bool(b)) => *b,
        _ => false,
    }
}

/// Normalize stream URLs for compatibility with FFmpeg (`udp://@...` -> `udp://...`).
pub fn normalize_stream_url(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("udp://@") {
        format!("udp://{rest}")
    } else {
        url.to_string()
    }
}

/// Display formatting for an effective channel_number (whole-valued floats render as integers).
pub fn format_channel_number(value: Option<f64>, empty: &str) -> String {
    match value {
        None => empty.to_string(),
        Some(v) => {
            if v.fract() == 0.0 && v.abs() < (i64::MAX as f64) {
                (v as i64).to_string()
            } else {
                v.to_string()
            }
        }
    }
}

/// Build a stable SHA-256 stream hash matching Python's `Stream.generate_hash_key`.
#[allow(clippy::too_many_arguments)]
pub fn generate_hash_key(
    name: Option<&str>,
    url: Option<&str>,
    tvg_id: Option<&str>,
    keys: &[String],
    m3u_id: Option<i64>,
    group: Option<&str>,
    account_type: Option<&str>,
    stream_id: Option<&str>,
) -> Result<String, String> {
    let use_stream_id =
        account_type == Some("XC") && stream_id.is_some_and(|s| !s.is_empty()) && keys.iter().any(|k| k == "url");
    let effective_url = if use_stream_id { stream_id } else { url };

    let mut hash_parts: BTreeMap<&str, Value> = BTreeMap::new();
    for key in keys {
        match key.as_str() {
            "name" => {
                hash_parts.insert("name", opt_str_val(name));
            }
            "url" => {
                hash_parts.insert("url", opt_str_val(effective_url));
            }
            "tvg_id" => {
                hash_parts.insert("tvg_id", opt_str_val(tvg_id));
            }
            "m3u_id" => {
                hash_parts.insert("m3u_id", opt_i64_val(m3u_id));
            }
            "group" => {
                hash_parts.insert("group", opt_str_val(group));
            }
            _ => {}
        }
    }

    if use_stream_id && !hash_parts.contains_key("m3u_id") {
        hash_parts.insert("m3u_id", opt_i64_val(m3u_id));
    }

    if hash_parts.is_empty() {
        return Err(UNUSABLE_M3U_HASH_KEY_MESSAGE.to_string());
    }

    // Match Python `json.dumps(hash_parts, sort_keys=True)` spacing (`, ` and `: `).
    let serialized = python_json_dumps(&hash_parts);
    let mut hasher = Sha256::new();
    hasher.update(serialized.as_bytes());
    Ok(hex::encode(hasher.finalize()))
}

fn opt_str_val(v: Option<&str>) -> Value {
    match v {
        Some(s) => Value::String(s.to_string()),
        None => Value::Null,
    }
}

fn opt_i64_val(v: Option<i64>) -> Value {
    match v {
        Some(n) => Value::Number(n.into()),
        None => Value::Null,
    }
}

fn python_json_dumps(map: &BTreeMap<&str, Value>) -> String {
    let mut json_map = Map::new();
    for (k, v) in map {
        json_map.insert((*k).to_string(), v.clone());
    }
    // Python json.dumps uses ", " and ": " separators by default.
    let mut out = String::from("{");
    for (idx, (k, v)) in json_map.iter().enumerate() {
        if idx > 0 {
            out.push_str(", ");
        }
        out.push_str(&py_json_str(k));
        out.push_str(": ");
        match v {
            Value::String(s) => out.push_str(&py_json_str(s)),
            _ => out.push_str(&serde_json::to_string(v).unwrap_or_else(|_| "null".to_string())),
        }
    }
    out.push('}');
    out
}

fn py_json_str(s: &str) -> String {
    let raw = serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            let code = ch as u32;
            if code <= 0xFFFF {
                out.push_str(&format!("\\u{:04x}", code));
            } else {
                let adjusted = code - 0x10000;
                let hi = 0xD800 + (adjusted >> 10);
                let lo = 0xDC00 + (adjusted & 0x3FF);
                out.push_str(&format!("\\u{:04x}\\u{:04x}", hi, lo));
            }
        }
    }
    out
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedM3uEntry {
    pub name: String,
    pub url: String,
    pub tvg_id: Option<String>,
    pub tvg_name: Option<String>,
    pub logo_url: Option<String>,
    pub group: Option<String>,
    pub channel_number: Option<f64>,
    pub is_catchup: bool,
    pub catchup_days: Option<i64>,
    pub custom_properties: serde_json::Value,
}

/// Parse an M3U / M3U8 playlist into structured entries.
pub fn parse_m3u_playlist(content: &str) -> Vec<ParsedM3uEntry> {
    let attr_re = Regex::new(r#"([A-Za-z0-9_-]+)="([^"]*)""#).expect("valid regex");
    let mut entries = Vec::new();

    let mut current_name: Option<String> = None;
    let mut current_tvg_id: Option<String> = None;
    let mut current_tvg_name: Option<String> = None;
    let mut current_logo: Option<String> = None;
    let mut current_group: Option<String> = None;
    let mut current_chno: Option<f64> = None;
    let mut current_catchup = false;
    let mut current_catchup_days: Option<i64> = None;
    let mut extra = serde_json::Map::new();

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with("#EXTM3U") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTINF:") {
            current_tvg_id = None;
            current_tvg_name = None;
            current_logo = None;
            current_group = None;
            current_chno = None;
            current_catchup = false;
            current_catchup_days = None;
            extra.clear();

            // Split metadata and display title on the last comma outside quotes.
            let (meta_part, title_part) = split_extinf_title(rest);
            current_name = Some(title_part.trim().to_string());

            for cap in attr_re.captures_iter(meta_part) {
                let key = cap[1].to_ascii_lowercase();
                let val = cap[2].trim();
                if val.is_empty() {
                    continue;
                }
                match key.as_str() {
                    "tvg-id" => current_tvg_id = Some(val.to_string()),
                    "tvg-name" => current_tvg_name = Some(val.to_string()),
                    "tvg-logo" => current_logo = Some(val.to_string()),
                    "group-title" => current_group = Some(val.to_string()),
                    "tvg-chno" | "channel-number" => {
                        current_chno = val.parse::<f64>().ok();
                    }
                    "catchup" => {
                        current_catchup = !matches!(val.to_ascii_lowercase().as_str(), "0" | "none" | "false");
                        extra.insert(key, val.into());
                    }
                    "catchup-days" => {
                        current_catchup_days = val.parse::<i64>().ok();
                        current_catchup = current_catchup_days != Some(0);
                    }
                    _ => {
                        extra.insert(key, val.into());
                    }
                }
            }
            continue;
        }
        if let Some(grp) = line.strip_prefix("#EXTGRP:") {
            let g = grp.trim();
            if !g.is_empty() {
                current_group = Some(g.to_string());
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }

        let url = normalize_stream_url(line);
        let name = current_name
            .take()
            .filter(|s| !s.is_empty())
            .or_else(|| current_tvg_name.clone())
            .unwrap_or_else(|| "Unnamed Stream".to_string());

        entries.push(ParsedM3uEntry {
            name,
            url,
            tvg_id: current_tvg_id.take(),
            tvg_name: current_tvg_name.take(),
            logo_url: current_logo.take(),
            group: current_group.take(),
            channel_number: current_chno.take(),
            is_catchup: current_catchup,
            catchup_days: current_catchup_days.take(),
            custom_properties: serde_json::Value::Object(std::mem::take(&mut extra)),
        });
        current_catchup = false;
    }

    entries
}

fn split_extinf_title(rest: &str) -> (&str, &str) {
    let mut in_quotes = false;
    let mut split_idx = None;
    for (idx, ch) in rest.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => split_idx = Some(idx),
            _ => {}
        }
    }
    match split_idx {
        Some(idx) => (&rest[..idx], &rest[idx + 1..]),
        None => (rest, ""),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_m3u_hash_keys() {
        assert_eq!(parse_m3u_hash_keys(None, false).unwrap(), Vec::<String>::new());
        assert_eq!(
            parse_m3u_hash_keys(Some("name, url, name, invalid"), false).unwrap(),
            vec!["name", "url"]
        );
        assert!(parse_m3u_hash_keys(Some("name,bad_key"), true).is_err());
    }

    #[test]
    fn test_format_channel_number() {
        assert_eq!(format_channel_number(Some(123.0), ""), "123");
        assert_eq!(format_channel_number(Some(123.5), ""), "123.5");
        assert_eq!(format_channel_number(None, "N/A"), "N/A");
    }

    #[test]
    fn test_normalize_stream_url() {
        assert_eq!(
            normalize_stream_url("udp://@239.0.0.1:1234"),
            "udp://239.0.0.1:1234"
        );
        assert_eq!(
            normalize_stream_url("http://example.com/live/1.ts"),
            "http://example.com/live/1.ts"
        );
    }

    #[test]
    fn test_parse_m3u_playlist() {
        let sample = "#EXTM3U\n#EXTINF:-1 tvg-id=\"espn.us\" tvg-logo=\"http://img/espn.png\" group-title=\"Sports\",ESPN HD\nhttp://stream.test/espn.ts\n";
        let entries = parse_m3u_playlist(sample);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "ESPN HD");
        assert_eq!(entries[0].tvg_id.as_deref(), Some("espn.us"));
        assert_eq!(entries[0].group.as_deref(), Some("Sports"));
    }
}
