//! Five-field cron expressions and the configured time zone.

use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::Tz;

use crate::settings;
use crate::state::AppState;

fn field(spec: &str, value: u32, min: u32, max: u32) -> Option<bool> {
    let mut hit = false;
    for part in spec.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => (r, s.parse::<u32>().ok().filter(|s| *s > 0)?),
            None => (part, 1),
        };
        let (lo, hi) = if range == "*" {
            (min, max)
        } else if let Some((a, b)) = range.split_once('-') {
            (a.parse().ok()?, b.parse().ok()?)
        } else {
            let a: u32 = range.parse().ok()?;
            (a, if part.contains('/') { max } else { a })
        };
        if lo < min || hi > max || lo > hi {
            return None;
        }
        hit |= value >= lo && value <= hi && (value - lo) % step == 0;
    }
    Some(hit)
}

/// `None` when the expression is not valid.
pub fn cron_matches<T: Datelike + Timelike>(expr: &str, t: &T) -> Option<bool> {
    let f: Vec<&str> = expr.split_whitespace().collect();
    if f.len() != 5 {
        return None;
    }
    let minute = field(f[0], t.minute(), 0, 59)?;
    let hour = field(f[1], t.hour(), 0, 23)?;
    let dom = field(f[2], t.day(), 1, 31)?;
    let month = field(f[3], t.month(), 1, 12)?;
    let wd = t.weekday().num_days_from_sunday();
    let dow = field(f[4], wd, 0, 7)? || (wd == 0 && field(f[4], 7, 0, 7)?);
    // As in cron: when both day fields are restricted, either may match.
    let day = if f[2] != "*" && f[4] != "*" { dom || dow } else { dom && dow };
    Some(minute && hour && month && day)
}

pub fn valid_cron(expr: &str) -> bool {
    cron_matches(expr, &Utc::now()).is_some()
}

pub async fn time_zone(state: &AppState) -> Tz {
    settings::group(state, "system_settings").await["time_zone"].as_str().and_then(|s| s.parse().ok()).unwrap_or(Tz::UTC)
}

pub fn due(expr: &str, now: DateTime<Utc>, tz: Tz) -> bool {
    cron_matches(expr, &now.with_timezone(&tz)).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cron() {
        let t = Utc.with_ymd_and_hms(2026, 12, 27, 3, 30, 0).unwrap(); // Sunday
        assert_eq!(cron_matches("30 3 * * *", &t), Some(true));
        assert_eq!(cron_matches("*/15 0-6 * * 0", &t), Some(true));
        assert_eq!(cron_matches("30 3 * * 7", &t), Some(true));
        assert_eq!(cron_matches("30 3 * * 1-5", &t), Some(false));
        assert_eq!(cron_matches("0 3 * * *", &t), Some(false));
        assert_eq!(cron_matches("99 3 * * *", &t), None);
        assert_eq!(cron_matches("* *", &t), None);
        assert_eq!(cron_matches("*/0 * * * *", &t), None);
    }

    #[test]
    fn local_time() {
        let t = Utc.with_ymd_and_hms(2026, 12, 27, 3, 0, 0).unwrap();
        assert!(due("0 5 * * *", t, "Asia/Beirut".parse().unwrap()));
    }
}
