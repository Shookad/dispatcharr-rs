//! Client IP resolution and the upstream-compatible `network_access` policy.
//!
//! Dispatcharr stores per-category CIDR allowlists in the `network_access`
//! core setting as `{"M3U_EPG": "cidr,cidr", "STREAMS": "...", "XC_API": "...", "UI": "..."}`.
//! Missing categories fall back to upstream's defaults (M3U/EPG/HDHR limited to
//! private networks, everything else open), with Tailscale's CGNAT range added
//! to the private set.

use axum::http::HeaderMap;
use ipnet::IpNet;
use std::net::IpAddr;
use std::str::FromStr;

/// Private, loopback, link-local and Tailscale (CGNAT) ranges.
pub const PRIVATE_CIDRS: &[&str] = &[
    "127.0.0.0/8",
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "100.64.0.0/10",
    "169.254.0.0/16",
    "::1/128",
    "fc00::/7",
    "fe80::/10",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessCategory {
    /// M3U, EPG and HDHomeRun discovery/lineup URLs.
    M3uEpg,
    /// Non-XC stream URLs (UUID proxy, HLS, recordings).
    Streams,
    /// XC-credentialed URLs.
    XcApi,
    /// Web UI and REST API.
    Ui,
}

impl AccessCategory {
    pub fn key(self) -> &'static str {
        match self {
            AccessCategory::M3uEpg => "M3U_EPG",
            AccessCategory::Streams => "STREAMS",
            AccessCategory::XcApi => "XC_API",
            AccessCategory::Ui => "UI",
        }
    }
}

pub fn parse_cidr_list(list: &str) -> Vec<IpNet> {
    list.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| {
            IpNet::from_str(s)
                .ok()
                .or_else(|| IpAddr::from_str(s).ok().map(IpNet::from))
        })
        .collect()
}

pub fn private_nets() -> Vec<IpNet> {
    parse_cidr_list(&PRIVATE_CIDRS.join(","))
}

pub fn ip_in(ip: IpAddr, nets: &[IpNet]) -> bool {
    let ip = canonical(ip);
    nets.iter().any(|n| n.contains(&ip))
}

/// Map IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to plain IPv4.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(IpAddr::V6(v6)),
        v4 => v4,
    }
}

/// Resolve the real client address. `X-Forwarded-For` is honoured only when the
/// TCP peer is a trusted proxy; the client is the right-most untrusted entry.
pub fn client_ip(peer: IpAddr, headers: &HeaderMap, trusted: &[IpNet]) -> IpAddr {
    let peer = canonical(peer);
    if !ip_in(peer, trusted) {
        return peer;
    }
    let chain: Vec<IpAddr> = headers
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|s| IpAddr::from_str(s.trim()).ok())
        .map(canonical)
        .collect();
    for ip in chain.iter().rev() {
        if !ip_in(*ip, trusted) {
            return *ip;
        }
    }
    chain.first().copied().unwrap_or(peer)
}

/// Allowlist for one category from the stored `network_access` setting value.
pub fn policy_for(setting: Option<&serde_json::Value>, cat: AccessCategory) -> Vec<IpNet> {
    let configured = setting
        .and_then(|v| v.get(cat.key()))
        .and_then(|v| match v {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Array(a) => Some(
                a.iter()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            _ => None,
        })
        .map(|s| parse_cidr_list(&s))
        .filter(|nets| !nets.is_empty());
    match configured {
        Some(nets) => nets,
        None => match cat {
            AccessCategory::M3uEpg => private_nets(),
            _ => parse_cidr_list("0.0.0.0/0,::/0"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn ip(s: &str) -> IpAddr {
        IpAddr::from_str(s).unwrap()
    }

    #[test]
    fn untrusted_peer_ignores_forwarded_for() {
        let mut h = HeaderMap::new();
        h.insert("x-forwarded-for", HeaderValue::from_static("10.0.0.5"));
        let trusted = parse_cidr_list("127.0.0.1/32");
        assert_eq!(client_ip(ip("203.0.113.9"), &h, &trusted), ip("203.0.113.9"));
    }

    #[test]
    fn trusted_peer_uses_rightmost_untrusted_hop() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            HeaderValue::from_static("10.0.0.5, 198.51.100.7, 172.17.0.1"),
        );
        let trusted = parse_cidr_list("127.0.0.1/32,172.16.0.0/12");
        // The spoofable left-most value must not win.
        assert_eq!(client_ip(ip("172.17.0.1"), &h, &trusted), ip("198.51.100.7"));
    }

    #[test]
    fn trusted_peer_without_header_is_the_client() {
        let trusted = parse_cidr_list("172.16.0.0/12");
        assert_eq!(client_ip(ip("172.17.0.1"), &HeaderMap::new(), &trusted), ip("172.17.0.1"));
    }

    #[test]
    fn mapped_ipv6_matches_ipv4_ranges() {
        assert!(ip_in(ip("::ffff:192.168.3.20"), &private_nets()));
    }

    #[test]
    fn default_policies_match_upstream() {
        let m3u = policy_for(None, AccessCategory::M3uEpg);
        assert!(ip_in(ip("192.168.1.2"), &m3u));
        assert!(ip_in(ip("100.76.1.1"), &m3u));
        assert!(!ip_in(ip("8.8.8.8"), &m3u));
        assert!(ip_in(ip("8.8.8.8"), &policy_for(None, AccessCategory::Streams)));
    }

    #[test]
    fn configured_policy_overrides_default() {
        let v = serde_json::json!({"STREAMS": "192.168.3.0/24, 100.64.0.0/10"});
        let nets = policy_for(Some(&v), AccessCategory::Streams);
        assert!(ip_in(ip("192.168.3.9"), &nets));
        assert!(!ip_in(ip("8.8.8.8"), &nets));
        // Unparseable/empty values fall back to defaults instead of locking everyone out.
        let bad = serde_json::json!({"UI": ""});
        assert!(ip_in(ip("8.8.8.8"), &policy_for(Some(&bad), AccessCategory::Ui)));
    }
}
