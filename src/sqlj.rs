//! Small helpers for turning SQL rows into JSON API responses.
//!
//! Column aliases select the JSON type: `b:name` is a boolean, `j:name` is
//! stored JSON, `t:name` is a UTC timestamp written as ISO 8601. Anything else
//! keeps its SQLite type.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::{sqlite::SqliteRow, Column, Executor, Row, Sqlite, TypeInfo, ValueRef};

/// How timestamps are stored: UTC, sortable as text.
pub const DB_TIME: &str = "%Y-%m-%d %H:%M:%S";

#[derive(Debug)]
pub struct ApiErr(pub StatusCode, pub Value);
pub type ApiResult = Result<Response, ApiErr>;

impl ApiErr {
    pub fn bad(msg: impl std::fmt::Display) -> Self {
        let m = msg.to_string();
        ApiErr(StatusCode::BAD_REQUEST, json!({ "detail": m, "error": m }))
    }
    pub fn not_found(what: &str) -> Self {
        ApiErr(StatusCode::NOT_FOUND, json!({ "detail": what, "error": what }))
    }
    pub fn unsupported(msg: &str) -> Self {
        ApiErr(
            StatusCode::NOT_IMPLEMENTED,
            json!({ "detail": msg, "error": msg, "message": msg, "success": false }),
        )
    }
}

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        (self.0, Json(self.1)).into_response()
    }
}

impl From<sqlx::Error> for ApiErr {
    fn from(e: sqlx::Error) -> Self {
        if let sqlx::Error::Database(ref d) = e {
            let m = d.message();
            if let Some(cols) = m.strip_prefix("UNIQUE constraint failed: ") {
                let field = cols.split(',').next().unwrap_or(cols).rsplit('.').next().unwrap_or("value").trim().to_string();
                let text = format!("An entry with this {field} already exists.");
                return ApiErr(StatusCode::BAD_REQUEST, json!({ "detail": text, "error": text, field: [text] }));
            }
            if m.starts_with("FOREIGN KEY constraint failed") {
                return ApiErr::bad("A referenced object does not exist.");
            }
            if m.starts_with("NOT NULL constraint failed") {
                return ApiErr::bad("A required field is missing.");
            }
        }
        tracing::error!("database error: {e}");
        ApiErr(StatusCode::INTERNAL_SERVER_ERROR, json!({ "detail": "Database error", "error": "Database error" }))
    }
}

pub fn ok(v: Value) -> ApiResult {
    Ok(Json(v).into_response())
}
pub fn created(v: Value) -> ApiResult {
    Ok((StatusCode::CREATED, Json(v)).into_response())
}
pub fn accepted(v: Value) -> ApiResult {
    Ok((StatusCode::ACCEPTED, Json(v)).into_response())
}
pub fn no_content() -> ApiResult {
    Ok(StatusCode::NO_CONTENT.into_response())
}

type Q<'q> = sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments<'q>>;

fn bind<'q>(mut q: Q<'q>, params: &[Value]) -> Q<'q> {
    for p in params {
        q = match p {
            Value::Null => q.bind(None::<String>),
            Value::Bool(b) => q.bind(*b as i64),
            Value::Number(n) => match n.as_i64() {
                Some(i) => q.bind(i),
                None => q.bind(n.as_f64()),
            },
            Value::String(s) => q.bind(s.clone()),
            other => q.bind(other.to_string()),
        };
    }
    q
}

pub fn row_json(r: &SqliteRow) -> Value {
    let mut m = Map::new();
    for (i, c) in r.columns().iter().enumerate() {
        let (kind, name) = match c.name().split_once(':') {
            Some((k, n)) if k.len() == 1 => (k, n),
            _ => ("", c.name()),
        };
        let v = match r.try_get_raw(i) {
            Ok(raw) if !raw.is_null() => match raw.type_info().name() {
                "INTEGER" | "BOOLEAN" => json!(r.get_unchecked::<i64, _>(i)),
                "REAL" => json!(r.get_unchecked::<f64, _>(i)),
                _ => json!(r.get_unchecked::<String, _>(i)),
            },
            _ => Value::Null,
        };
        m.insert(
            name.to_string(),
            match kind {
                "b" => Value::Bool(truthy(&v)),
                "j" => v.as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(Value::Null),
                "t" => v.as_str().and_then(parse_time).map(|t| json!(iso(t))).unwrap_or(Value::Null),
                _ => v,
            },
        );
    }
    Value::Object(m)
}

pub async fn rows<'e, E>(db: E, sql: &str, params: &[Value]) -> Result<Vec<Value>, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    Ok(bind(sqlx::query(sql), params).fetch_all(db).await?.iter().map(row_json).collect())
}

pub async fn row<'e, E>(db: E, sql: &str, params: &[Value]) -> Result<Option<Value>, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    Ok(bind(sqlx::query(sql), params).fetch_optional(db).await?.as_ref().map(row_json))
}

/// First column of the first row as an integer; 0 when there is none.
pub async fn int<'e, E>(db: E, sql: &str, params: &[Value]) -> Result<i64, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    Ok(bind(sqlx::query(sql), params)
        .fetch_optional(db)
        .await?
        .and_then(|r| r.try_get_unchecked::<Option<i64>, _>(0).ok().flatten())
        .unwrap_or(0))
}

pub async fn ids<'e, E>(db: E, sql: &str, params: &[Value]) -> Result<Vec<i64>, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    Ok(bind(sqlx::query(sql), params).fetch_all(db).await?.iter().map(|r| r.get_unchecked::<i64, _>(0)).collect())
}

/// Run a statement; returns (rows affected, last inserted id).
pub async fn exec<'e, E>(db: E, sql: &str, params: &[Value]) -> Result<(u64, i64), sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    let r = bind(sqlx::query(sql), params).execute(db).await?;
    Ok((r.rows_affected(), r.last_insert_rowid()))
}

/// Integer list as an SQL `IN` body. Values are integers, so inlining is safe,
/// and it avoids SQLite's bound-variable limit on large selections.
pub fn in_list(ids: &[i64]) -> String {
    if ids.is_empty() {
        return "NULL".into();
    }
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

/// Insert or update the columns of `fields` that are present in `body`.
/// Each field is (JSON name, column). Unknown JSON keys are ignored.
pub async fn insert<'e, E>(db: E, table: &str, body: &Value, fields: &[(&str, &str)]) -> Result<i64, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    let (cols, vals) = pick(body, fields);
    let sql = if cols.is_empty() {
        format!("INSERT INTO {table} DEFAULT VALUES")
    } else {
        format!("INSERT INTO {table} ({}) VALUES ({})", cols.join(","), vec!["?"; cols.len()].join(","))
    };
    Ok(exec(db, &sql, &vals).await?.1)
}

pub async fn update<'e, E>(db: E, table: &str, id: i64, body: &Value, fields: &[(&str, &str)]) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    let (cols, mut vals) = pick(body, fields);
    if cols.is_empty() {
        return Ok(());
    }
    let set = cols.iter().map(|c| format!("{c}=?")).collect::<Vec<_>>().join(",");
    vals.push(json!(id));
    exec(db, &format!("UPDATE {table} SET {set} WHERE id=?"), &vals).await?;
    Ok(())
}

fn pick(body: &Value, fields: &[(&str, &str)]) -> (Vec<String>, Vec<Value>) {
    let mut cols = Vec::new();
    let mut vals = Vec::new();
    for (name, col) in fields {
        if let Some(v) = body.get(*name) {
            cols.push(format!("\"{col}\""));
            vals.push(v.clone());
        }
    }
    (cols, vals)
}

pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().unwrap_or(0.0) != 0.0,
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        _ => false,
    }
}

pub fn as_int(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

pub fn as_float(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok().filter(|f: &f64| f.is_finite()),
        _ => None,
    }
}

pub fn int_list(v: Option<&Value>) -> Vec<i64> {
    v.and_then(Value::as_array).map(|a| a.iter().filter_map(as_int).collect()).unwrap_or_default()
}

pub fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

/// Accepts everything the database, the web UI and XMLTV-like inputs use.
/// Times without an offset are UTC.
pub fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim();
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
    }
    for f in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, f) {
            return Some(t.and_utc());
        }
    }
    if let Ok(t) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z") {
        return Some(t.with_timezone(&Utc));
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?.and_hms_opt(0, 0, 0).map(|t| t.and_utc())
}

pub fn iso(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}
pub fn db_time(t: DateTime<Utc>) -> String {
    t.format(DB_TIME).to_string()
}
pub fn now_db() -> String {
    db_time(Utc::now())
}

/// Page information from `?page=&page_size=`, if the caller asked for pages.
pub fn page_of(q: &std::collections::HashMap<String, String>, default: i64, max: i64) -> (i64, i64) {
    let g = |k: &str| q.get(k).and_then(|v| v.parse::<i64>().ok());
    (g("page").unwrap_or(1).max(1), g("page_size").unwrap_or(default).clamp(1, max))
}

pub fn paginated(count: i64, page: i64, size: i64, results: Vec<Value>) -> Value {
    let link = |p: i64| json!(format!("?page={p}&page_size={size}"));
    json!({
        "count": count,
        "next": if page * size < count { link(page + 1) } else { Value::Null },
        "previous": if page > 1 { link(page - 1) } else { Value::Null },
        "results": results,
    })
}

/// Escape `%`, `_` and `\` for `LIKE ? ESCAPE '\'`.
pub fn like(s: &str) -> Value {
    json!(format!("%{}%", s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times() {
        for s in ["2026-12-25T10:00:00Z", "2026-12-25 10:00:00", "2026-12-25T12:00:00+02:00", "2026-12-25T10:00:00.123Z", "2026-12-25 10:00:00+00"] {
            assert_eq!(db_time(parse_time(s).unwrap()), "2026-12-25 10:00:00", "{s}");
        }
        assert!(parse_time("nonsense").is_none());
    }

    #[tokio::test]
    async fn typed_columns() {
        let db = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        exec(&db, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, c TEXT, d TEXT, n TEXT UNIQUE)", &[]).await.unwrap();
        let id = insert(&db, "t", &json!({"a": true, "c": {"x": 1}, "d": "2026-12-25 10:00:00", "n": "k", "zz": 1}), &[("a", "a"), ("c", "c"), ("d", "d"), ("n", "n")]).await.unwrap();
        let v = row(&db, "SELECT id, a AS \"b:a\", c AS \"j:c\", d AS \"t:d\", NULL AS e, 1.5 AS f FROM t", &[]).await.unwrap().unwrap();
        assert_eq!(v, json!({"id": id, "a": true, "c": {"x": 1}, "d": "2026-12-25T10:00:00Z", "e": null, "f": 1.5}));
        update(&db, "t", id, &json!({"a": null}), &[("a", "a")]).await.unwrap();
        assert_eq!(int(&db, "SELECT COUNT(*) FROM t WHERE a IS NULL", &[]).await.unwrap(), 1);
        let dup = insert(&db, "t", &json!({"n": "k"}), &[("n", "n")]).await.unwrap_err();
        assert_eq!(ApiErr::from(dup).0, StatusCode::BAD_REQUEST);
    }
}
