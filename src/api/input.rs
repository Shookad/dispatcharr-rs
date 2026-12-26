//! Request extractors: a body that may be JSON, a form or multipart, and
//! query parameters that keep repeated keys.

use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, Multipart, Request},
    http::{header, request::Parts},
};
use serde_json::{json, Map, Value};
use std::{collections::HashMap, convert::Infallible, ops::Deref};

use crate::sqlj::ApiErr;

pub struct Input {
    pub v: Value,
    /// First uploaded file: original name and content.
    pub file: Option<(String, Bytes)>,
}

impl<S: Send + Sync> FromRequest<S> for Input {
    type Rejection = ApiErr;

    async fn from_request(req: Request, state: &S) -> Result<Self, ApiErr> {
        let ct = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let bad = |e: &dyn std::fmt::Display| ApiErr::bad(format!("Could not read the request: {e}"));

        if ct.starts_with("multipart/form-data") {
            let mut mp = Multipart::from_request(req, state).await.map_err(|e| bad(&e))?;
            let mut m = Map::new();
            let mut file = None;
            while let Some(f) = mp.next_field().await.map_err(|e| bad(&e))? {
                let name = f.name().unwrap_or("").to_string();
                if let Some(fname) = f.file_name().map(str::to_string) {
                    file = Some((fname, f.bytes().await.map_err(|e| bad(&e))?));
                } else {
                    m.insert(name, json!(f.text().await.map_err(|e| bad(&e))?));
                }
            }
            return Ok(Input { v: Value::Object(m), file });
        }

        let body = Bytes::from_request(req, state).await.map_err(|e| bad(&e))?;
        let v = if body.iter().all(u8::is_ascii_whitespace) {
            json!({})
        } else if ct.starts_with("application/x-www-form-urlencoded") {
            Value::Object(url::form_urlencoded::parse(&body).map(|(k, v)| (k.into_owned(), json!(v))).collect())
        } else {
            match serde_json::from_slice(&body).map_err(|_| ApiErr::bad("The request body is not valid JSON"))? {
                Value::Null => json!({}),
                v => v,
            }
        };
        Ok(Input { v, file: None })
    }
}

/// Query string. Dereferences to a map; `all` returns repeated keys.
pub struct Qs {
    map: HashMap<String, String>,
    pairs: Vec<(String, String)>,
}

impl Qs {
    pub fn parse(q: &str) -> Self {
        let pairs: Vec<(String, String)> = url::form_urlencoded::parse(q.as_bytes()).into_owned().collect();
        Qs { map: pairs.iter().cloned().collect(), pairs }
    }
    /// A non-empty value.
    pub fn s(&self, k: &str) -> Option<&str> {
        self.map.get(k).map(|s| s.trim()).filter(|s| !s.is_empty())
    }
    pub fn flag(&self, k: &str) -> bool {
        self.s(k).is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
    }
    pub fn int(&self, k: &str) -> Option<i64> {
        self.s(k).and_then(|v| v.parse().ok())
    }
    /// All integers given for `k`, whether repeated or comma separated.
    pub fn ints(&self, k: &str) -> Vec<i64> {
        self.pairs.iter().filter(|(n, _)| n == k).flat_map(|(_, v)| v.split(',')).filter_map(|v| v.trim().parse().ok()).collect()
    }
    /// The same query without some keys.
    pub fn without(&self, keys: &[&str]) -> Self {
        let pairs: Vec<_> = self.pairs.iter().filter(|(k, _)| !keys.contains(&k.as_str())).cloned().collect();
        Qs { map: pairs.iter().cloned().collect(), pairs }
    }
}

impl Deref for Qs {
    type Target = HashMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Qs {
    type Rejection = Infallible;
    async fn from_request_parts(p: &mut Parts, _: &S) -> Result<Self, Infallible> {
        Ok(Qs::parse(p.uri.query().unwrap_or("")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn query() {
        let q = Qs::parse("ids=1,2&ids=3&a=&b=true&name=a%20b");
        assert_eq!(q.ints("ids"), [1, 2, 3]);
        assert_eq!(q.s("a"), None);
        assert!(q.flag("b"));
        assert_eq!(q.s("name"), Some("a b"));
        assert!(q.without(&["ids"]).ints("ids").is_empty());
    }
}
