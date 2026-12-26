//! Streaming XMLTV reader.

use chrono::{DateTime, FixedOffset, NaiveDateTime, TimeZone, Utc};
use quick_xml::events::{BytesStart, Event};
use quick_xml::Reader;
use serde_json::{json, Map, Value};
use std::io::BufRead;

#[derive(Default, Debug)]
struct Node {
    name: String,
    attrs: Vec<(String, String)>,
    text: String,
    kids: Vec<Node>,
}

impl Node {
    fn from(e: &BytesStart) -> Self {
        Node {
            name: String::from_utf8_lossy(e.name().as_ref()).into_owned(),
            attrs: e
                .attributes()
                .with_checks(false)
                .flatten()
                .map(|a| {
                    let raw = String::from_utf8_lossy(&a.value).into_owned();
                    (String::from_utf8_lossy(a.key.as_ref()).into_owned(), unescape(&raw))
                })
                .collect(),
            ..Default::default()
        }
    }
    fn attr(&self, k: &str) -> Option<&str> {
        self.attrs.iter().find(|(n, _)| n == k).map(|(_, v)| v.trim()).filter(|v| !v.is_empty())
    }
    fn all<'a>(&'a self, k: &'a str) -> impl Iterator<Item = &'a Node> {
        self.kids.iter().filter(move |n| n.name == k)
    }
    fn get(&self, k: &str) -> Option<&Node> {
        self.kids.iter().find(|n| n.name == k)
    }
    fn txt(&self) -> Option<&str> {
        Some(self.text.trim()).filter(|t| !t.is_empty())
    }
    fn val(&self, k: &str) -> Option<&str> {
        self.kids.iter().filter(|n| n.name == k).find_map(Node::txt)
    }
}

/// Unknown entities such as `&nbsp;` stay as written instead of failing.
fn unescape(s: &str) -> String {
    quick_xml::escape::unescape(s).map(|c| c.into_owned()).unwrap_or_else(|_| s.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'"))
}

#[derive(Debug)]
pub struct Program {
    pub channel: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub title: String,
    pub sub_title: String,
    pub description: String,
    pub category: String,
    pub icon: Option<String>,
    pub props: Value,
}

#[derive(Debug)]
pub enum Item {
    Channel { id: String, name: String, icon: Option<String> },
    /// Only the channel id, when programme details were not asked for.
    Mention(String),
    Program(Box<Program>),
}

/// `20261225103000 +0100`, with seconds and offset optional.
pub fn time(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim();
    let digits: String = s.chars().take_while(char::is_ascii_digit).collect();
    if digits.len() < 8 {
        return None;
    }
    let full = format!("{digits:0<14}");
    let t = NaiveDateTime::parse_from_str(&full[..14], "%Y%m%d%H%M%S").ok()?;
    let z = s[digits.len()..].trim();
    let (sign, rest) = match z.as_bytes().first() {
        Some(b'+') => (1, &z[1..]),
        Some(b'-') => (-1, &z[1..]),
        _ => return Some(t.and_utc()),
    };
    let d: String = rest.chars().filter(char::is_ascii_digit).collect();
    if d.len() != 4 {
        return Some(t.and_utc());
    }
    let secs = d[..2].parse::<i32>().ok()? * 3600 + d[2..].parse::<i32>().ok()? * 60;
    FixedOffset::east_opt(sign * secs)?.from_local_datetime(&t).single().map(|t| t.with_timezone(&Utc))
}

/// Read a guide. `want` decides whether a channel's programmes are parsed;
/// `None` reads channels only. `out` returns false to stop.
pub fn read<R: BufRead>(input: R, want: Option<&dyn Fn(&str) -> bool>, mut out: impl FnMut(Item) -> bool) -> Result<(), String> {
    let mut r = Reader::from_reader(input);
    r.config_mut().check_end_names = false;
    let (mut buf, mut stack, mut any): (Vec<u8>, Vec<Node>, bool) = (Vec::new(), Vec::new(), false);
    loop {
        buf.clear();
        let ev = r.read_event_into(&mut buf).map_err(|e| format!("The guide is not valid XML (near byte {}): {e}", r.buffer_position()))?;
        let done = match ev {
            Event::Eof => break,
            Event::Start(e) => {
                if stack.is_empty() {
                    match e.name().as_ref() {
                        b"tv" => { any = true; continue; }
                        b"channel" => {}
                        b"programme" => {
                            let n = Node::from(&e);
                            let ch = n.attr("channel").unwrap_or("").to_string();
                            if !want.is_some_and(|w| w(&ch)) {
                                let end = e.to_end().into_owned();
                                r.read_to_end_into(end.name(), &mut Vec::new()).map_err(|e| e.to_string())?;
                                if want.is_none() && !ch.is_empty() && !out(Item::Mention(ch)) { return Ok(()); }
                                continue;
                            }
                        }
                        _ => continue,
                    }
                }
                stack.push(Node::from(&e));
                None
            }
            Event::Empty(e) => match stack.last_mut() {
                Some(p) => { p.kids.push(Node::from(&e)); None }
                None if matches!(e.name().as_ref(), b"channel") => Some(Node::from(&e)),
                None => None,
            },
            Event::Text(t) => {
                if let Some(n) = stack.last_mut() { n.text += &unescape(&String::from_utf8_lossy(&t)); }
                None
            }
            Event::CData(t) => {
                if let Some(n) = stack.last_mut() { n.text += &String::from_utf8_lossy(&t); }
                None
            }
            Event::End(_) => match stack.pop() {
                Some(n) => match stack.last_mut() { Some(p) => { p.kids.push(n); None } None => Some(n) },
                None => None,
            },
            _ => None,
        };
        if let Some(n) = done {
            let item = if n.name == "channel" { channel(&n) } else { program(&n).map(|p| Item::Program(Box::new(p))) };
            if let Some(i) = item {
                if !out(i) { return Ok(()); }
            }
        }
    }
    if any { Ok(()) } else { Err("The file is not an XMLTV guide".into()) }
}

fn channel(n: &Node) -> Option<Item> {
    let id = n.attr("id")?.to_string();
    Some(Item::Channel { name: n.val("display-name").unwrap_or(&id).to_string(), icon: n.get("icon").and_then(|i| i.attr("src")).map(str::to_string), id })
}

fn program(n: &Node) -> Option<Program> {
    let start = time(n.attr("start")?)?;
    let end = n.attr("stop").and_then(time).unwrap_or(start + chrono::Duration::minutes(30));
    if end <= start {
        return None;
    }
    Some(Program {
        channel: n.attr("channel")?.to_string(),
        start,
        end,
        title: n.val("title").unwrap_or("No Title").to_string(),
        sub_title: n.val("sub-title").unwrap_or("").to_string(),
        description: n.val("desc").unwrap_or("").to_string(),
        category: n.val("category").unwrap_or("").to_string(),
        icon: n.get("icon").and_then(|i| i.attr("src")).map(str::to_string),
        props: props(n),
    })
}

fn props(n: &Node) -> Value {
    let mut p = Map::new();
    let texts = |n: &Node, k: &str| n.all(k).filter_map(Node::txt).map(str::to_string).collect::<Vec<_>>();
    for (tag, key) in [("category", "categories"), ("keyword", "keywords")] {
        let v = texts(n, tag);
        if !v.is_empty() { p.insert(key.into(), json!(v)); }
    }
    let mut aired = None;
    for e in n.all("episode-num") {
        let Some(t) = e.txt() else { continue };
        match e.attr("system").unwrap_or("onscreen") {
            "xmltv_ns" => {
                let mut it = t.split('.').map(|x| x.split('/').next().unwrap_or("").trim().parse::<i64>().ok());
                if let Some(Some(s)) = it.next() { p.insert("season".into(), json!(s + 1)); }
                if let Some(Some(s)) = it.next() { p.insert("episode".into(), json!(s + 1)); }
            }
            "onscreen" => {
                p.insert("onscreen_episode".into(), json!(t));
                if let Some((s, e)) = onscreen(t) {
                    p.entry("season").or_insert(json!(s));
                    p.entry("episode").or_insert(json!(e));
                }
            }
            "dd_progid" => { p.insert("dd_progid".into(), json!(t)); }
            "original-air-date" => aired = Some(t.to_string()),
            s @ ("thetvdb.com" | "themoviedb.org" | "imdb.com") => { p.insert(format!("{s}_id"), json!(t)); }
            _ => {}
        }
    }
    if let Some(r) = n.get("rating") {
        if let Some(v) = r.val("value") {
            p.insert("rating".into(), json!(v));
            if let Some(s) = r.attr("system") { p.insert("rating_system".into(), json!(s)); }
        }
    }
    let stars: Vec<Value> = n.all("star-rating").filter_map(|s| Some(match s.attr("system") {
        Some(sys) => json!({ "value": s.val("value")?, "system": sys }),
        None => json!({ "value": s.val("value")? }),
    })).collect();
    if !stars.is_empty() { p.insert("star_ratings".into(), json!(stars)); }
    if let Some(c) = n.get("credits") {
        let mut m = Map::new();
        for k in ["director", "writer", "adapter", "producer", "composer", "editor", "presenter", "commentator", "guest"] {
            let v = texts(c, k);
            if !v.is_empty() { m.insert(k.into(), json!(v)); }
        }
        let actors: Vec<Value> = c.all("actor").filter_map(|a| {
            let mut o = json!({ "name": a.txt()? });
            if let Some(r) = a.attr("role") { o["role"] = json!(r); }
            Some(o)
        }).collect();
        if !actors.is_empty() { m.insert("actor".into(), json!(actors)); }
        if !m.is_empty() { p.insert("credits".into(), Value::Object(m)); }
    }
    for (tag, key) in [("date", "date"), ("country", "country"), ("language", "language"), ("orig-language", "original_language")] {
        if let Some(v) = n.val(tag) { p.insert(key.into(), json!(v)); }
    }
    if let Some(l) = n.get("length") {
        if let Some(v) = l.txt().and_then(|t| t.parse::<i64>().ok()) {
            p.insert("length".into(), json!({ "value": v, "units": l.attr("units").unwrap_or("minutes") }));
        }
    }
    for (tag, keys) in [("video", &["present", "colour", "aspect", "quality"][..]), ("audio", &["present", "stereo"][..])] {
        if let Some(v) = n.get(tag) {
            let m: Map<String, Value> = keys.iter().filter_map(|k| Some((k.to_string(), json!(v.val(k)?)))).collect();
            if !m.is_empty() { p.insert(tag.into(), Value::Object(m)); }
        }
    }
    let images: Vec<Value> = n.all("image").filter_map(|i| {
        let mut o = json!({ "url": i.txt()? });
        for k in ["type", "size", "orient", "system"] { if let Some(v) = i.attr(k) { o[k] = json!(v); } }
        Some(o)
    }).collect();
    if !images.is_empty() { p.insert("images".into(), json!(images)); }
    if let Some(i) = n.get("icon").and_then(|i| i.attr("src")) { p.insert("icon".into(), json!(i)); }
    for (tag, key) in [("previously-shown", "previously_shown"), ("premiere", "premiere"), ("new", "new"), ("live", "live"), ("last-chance", "last_chance")] {
        if let Some(e) = n.get(tag) {
            p.insert(key.into(), json!(true));
            if let (Some(t), "premiere" | "last-chance") = (e.txt(), tag) { p.insert(format!("{key}_text"), json!(t)); }
        }
    }
    let start = n.get("previously-shown").and_then(|e| e.attr("start")).map(str::to_string).or(aired);
    if let Some(s) = start { p.insert("previously_shown_details".into(), json!({ "start": s })); }
    Value::Object(p)
}

/// Season and episode from "S01E02", "S1 E2" or "1x02".
fn onscreen(s: &str) -> Option<(i64, i64)> {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let c = RE.get_or_init(|| regex::Regex::new(r"(?i)s\s*(\d+)\s*[:.]?\s*ep?\s*(\d+)|\b(\d{1,2})x(\d{1,3})\b").expect("valid regex")).captures(s)?;
    let g = |a, b| c.get(a).or(c.get(b)).and_then(|m| m.as_str().parse().ok());
    Some((g(1, 3)?, g(2, 4)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const X: &str = r#"<?xml version="1.0"?><tv><channel id="a.us"><display-name>A &amp; B</display-name><icon src="http://i/a.png"/></channel>
      <channel id="b"/><programme start="20261225100000 +0200" stop="20261225110000 +0200" channel="a.us"><title lang="en">News &amp; <![CDATA[<b>]]>&nbsp;</title>
      <sub-title>S</sub-title><desc>D</desc><category>News</category><episode-num system="xmltv_ns">1.4.0/1</episode-num><new/><premiere>Season Finale</premiere>
      <credits><actor role="X">Y</actor></credits><rating system="MPAA"><value>PG</value></rating></programme>
      <programme start="20261225110000" channel="c"><title>T</title></programme></tv>"#;

    #[test]
    fn channels_only() {
        let mut v = Vec::new();
        read(X.as_bytes(), None, |i| { v.push(i); true }).unwrap();
        assert!(matches!(&v[0], Item::Channel { id, name, icon } if id == "a.us" && name == "A & B" && icon.as_deref() == Some("http://i/a.png")));
        assert!(matches!(&v[1], Item::Channel { id, name, .. } if id == "b" && name == "b"));
        assert!(matches!(&v[3], Item::Mention(c) if c == "c"));
        assert_eq!(v.len(), 4);
    }

    #[test]
    fn programmes() {
        let mut v = Vec::new();
        let want = |c: &str| c == "a.us";
        read(X.as_bytes(), Some(&want), |i| { if let Item::Program(p) = i { v.push(p) } true }).unwrap();
        assert_eq!(v.len(), 1);
        let p = &v[0];
        assert_eq!(p.start.to_rfc3339(), "2026-12-25T08:00:00+00:00");
        assert_eq!(p.title, "News & <b>&nbsp;");
        assert_eq!((&p.props["season"], &p.props["episode"]), (&json!(2), &json!(5)));
        assert_eq!(p.props["premiere_text"], "Season Finale");
        assert_eq!(p.props["credits"]["actor"][0]["role"], "X");
        assert_eq!(p.props["new"], true);
    }

    #[test]
    fn bad_input() {
        assert!(read("<html><p>hi</p></html>".as_bytes(), None, |_| true).is_err());
        assert!(time("2026").is_none());
        assert_eq!(time("202612251000 -0500").unwrap().to_rfc3339(), "2026-12-25T15:00:00+00:00");
        assert_eq!(onscreen("S02 E10"), Some((2, 10)));
    }
}
