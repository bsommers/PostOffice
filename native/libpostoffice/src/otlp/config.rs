//! Environment configuration for the native OTLP/HTTP metrics exporter (D-04).
//!
//! Std only, never panics. Parsing goes through an injectable lookup so tests never touch the
//! process environment. Warnings never contain header values, attribute values, userinfo, path
//! or query; endpoints are only ever mentioned through [`redact_endpoint`].

pub const DEFAULT_INTERVAL_MS: u64 = 60_000;
pub const DEFAULT_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_SERVICE_NAME: &str = "postoffice";
pub const SDK_LANGUAGE: &str = "rust";

const INVALID_ENDPOINT: &str = "<invalid-endpoint>";

/// A parsed plain-HTTP collector endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    /// Bare host (no IPv6 brackets), used for name resolution.
    pub host: String,
    pub port: u16,
    /// Path plus query, always starts with `/`.
    pub target: String,
    /// Value for the `Host` header (`host`, plus `:port` when the port is not 80).
    pub host_header: String,
    /// `scheme://host[:port]`, safe to log.
    pub display: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtlpConfig {
    pub endpoint: Endpoint,
    pub headers: Vec<(String, String)>,
    pub resource_attributes: Vec<(String, String)>,
    pub interval_ms: u64,
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigOutcome {
    pub config: Option<OtlpConfig>,
    pub warnings: Vec<String>,
}

/// Components of a URL split by hand (no URL crate).
struct UrlParts {
    scheme: String,
    host: String,
    port: Option<u16>,
    target: String,
}

impl UrlParts {
    fn bracketed_host(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        }
    }

    fn display(&self) -> String {
        match self.port {
            Some(p) => format!("{}://{}:{}", self.scheme, self.bracketed_host(), p),
            None => format!("{}://{}", self.scheme, self.bracketed_host()),
        }
    }
}

/// Spaces, control characters, DEL and anything outside ASCII are refused anywhere in an endpoint:
/// the value ends up in the request line and `Host` header (request-line injection guard).
fn has_forbidden_char(s: &str) -> bool {
    s.chars()
        .any(|c| (c as u32) <= 0x20 || (c as u32) >= 0x7f)
}

fn split_url(url: &str) -> Option<UrlParts> {
    let url = url.trim();
    if has_forbidden_char(url) {
        return None;
    }
    let (scheme, rest) = url.split_once("://")?;
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
    {
        return None;
    }
    let rest = rest.split('#').next().unwrap_or("");
    let auth_end = rest.find(|c| c == '/' || c == '?').unwrap_or(rest.len());
    let (authority, path_query) = rest.split_at(auth_end);
    // Userinfo is refused outright so credentials can never be echoed or sent in a URL.
    let hostport = match authority.rsplit_once('@') {
        Some((_userinfo, hp)) => hp,
        None => authority,
    };
    let (host, port_str): (String, Option<&str>) = if let Some(inner) = hostport.strip_prefix('[')
    {
        let close = inner.find(']')?;
        let host = &inner[..close];
        let after = &inner[close + 1..];
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':')?)
        };
        (host.to_string(), port)
    } else {
        match hostport.rsplit_once(':') {
            // A bare host with a second colon is not a valid authority (IPv6 needs brackets).
            Some((h, _)) if h.contains(':') => return None,
            Some((h, p)) => (h.to_string(), Some(p)),
            None => (hostport.to_string(), None),
        }
    };
    if host.is_empty() || host.contains(['[', ']']) {
        return None;
    }
    let port = match port_str {
        None => None,
        Some(p) => {
            if p.is_empty() || !p.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            Some(p.parse::<u16>().ok()?)
        }
    };
    let target = if path_query.is_empty() {
        "/".to_string()
    } else if path_query.starts_with('?') {
        format!("/{path_query}")
    } else {
        path_query.to_string()
    };
    Some(UrlParts {
        scheme: scheme.to_ascii_lowercase(),
        host,
        port,
        target,
    })
}

/// Returns only `scheme://host[:port]`, or `<invalid-endpoint>`; userinfo, path and query never
/// appear in the result.
pub fn redact_endpoint(url: &str) -> String {
    // Redaction must still work for URLs carrying userinfo, which `split_url` accepts for the
    // purpose of dropping it.
    match split_url(url) {
        Some(parts) => parts.display(),
        None => INVALID_ENDPOINT.to_string(),
    }
}

fn has_userinfo(url: &str) -> bool {
    let url = url.trim();
    match url.split_once("://") {
        Some((_, rest)) => {
            let end = rest.find(|c| c == '/' || c == '?' || c == '#').unwrap_or(rest.len());
            rest[..end].contains('@')
        }
        None => false,
    }
}

fn parse_endpoint(url: &str, warnings: &mut Vec<String>) -> Option<Endpoint> {
    if has_userinfo(url) {
        warnings.push(format!(
            "native metrics export disabled: credentials in the endpoint URL are not allowed for \
             {}; supply them through OTEL_EXPORTER_OTLP_HEADERS",
            redact_endpoint(url)
        ));
        return None;
    }
    let parts = match split_url(url) {
        Some(p) => p,
        None => {
            warnings.push(format!(
                "OTLP endpoint {} is not a valid URL; native metrics export disabled",
                redact_endpoint(url)
            ));
            return None;
        }
    };
    match parts.scheme.as_str() {
        "http" => {}
        "https" => {
            warnings.push(format!(
                "OTLP endpoint {} uses https but native export has no TLS support; native metrics \
                 export disabled (send to a local collector or sidecar over http instead)",
                parts.display()
            ));
            return None;
        }
        _ => {
            warnings.push(format!(
                "OTLP endpoint {} has an unsupported scheme; native metrics export disabled",
                parts.display()
            ));
            return None;
        }
    }
    let port = parts.port.unwrap_or(80);
    let host_header = if port == 80 {
        parts.bracketed_host()
    } else {
        format!("{}:{}", parts.bracketed_host(), port)
    };
    Some(Endpoint {
        host: parts.host.clone(),
        port,
        target: parts.target.clone(),
        host_header,
        display: parts.display(),
    })
}

/// First variable with a non-blank value (trimmed); a blank value counts as unset.
fn first_nonempty(lookup: &dyn Fn(&str) -> Option<String>, names: &[&str]) -> Option<String> {
    for name in names {
        if let Some(v) = lookup(name) {
            let v = v.trim();
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// Accepts only a trimmed string of ASCII digits whose value fits `u64` and is above zero.
fn parse_positive_u64(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match raw.parse::<u64>() {
        Ok(n) if n > 0 => Some(n),
        _ => None,
    }
}

impl OtlpConfig {
    /// Pure parse of the `OTEL_*` variables (mirrors `otel/config.py`).
    pub fn parse(lookup: &dyn Fn(&str) -> Option<String>) -> ConfigOutcome {
        let mut warnings: Vec<String> = Vec::new();
        let none = |warnings: Vec<String>| ConfigOutcome {
            config: None,
            warnings,
        };

        if let Some(v) = first_nonempty(lookup, &["OTEL_SDK_DISABLED"]) {
            if v.eq_ignore_ascii_case("true") {
                return none(warnings);
            }
        }

        let url = if let Some(e) = first_nonempty(lookup, &["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"]) {
            e
        } else if let Some(e) = first_nonempty(lookup, &["OTEL_EXPORTER_OTLP_ENDPOINT"]) {
            format!("{}/v1/metrics", e.trim_end_matches('/'))
        } else {
            return none(warnings);
        };
        let endpoint = match parse_endpoint(&url, &mut warnings) {
            Some(e) => e,
            None => return none(warnings),
        };

        let interval_ms = match first_nonempty(lookup, &["OTEL_METRIC_EXPORT_INTERVAL"]) {
            None => DEFAULT_INTERVAL_MS,
            Some(raw) => match parse_positive_u64(&raw) {
                Some(n) => n,
                None => {
                    warnings.push(
                        "native metrics export disabled: OTEL_METRIC_EXPORT_INTERVAL must be a \
                         positive integer of milliseconds"
                            .to_string(),
                    );
                    return none(warnings);
                }
            },
        };

        let protocol = first_nonempty(
            lookup,
            &[
                "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
                "OTEL_EXPORTER_OTLP_PROTOCOL",
            ],
        )
        .map(|p| p.to_lowercase())
        .unwrap_or_default();
        if protocol == "grpc" {
            warnings.push(
                "native metrics export disabled: grpc protocol is not supported (use http/json)"
                    .to_string(),
            );
            return none(warnings);
        }
        if !protocol.is_empty() && protocol != "http/protobuf" && protocol != "http/json" {
            warnings.push("OTLP protocol is not recognized; sending OTLP/HTTP JSON".to_string());
        }

        let timeout_ms = match first_nonempty(
            lookup,
            &[
                "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
                "OTEL_EXPORTER_OTLP_TIMEOUT",
            ],
        ) {
            None => DEFAULT_TIMEOUT_MS,
            Some(raw) => match parse_positive_u64(&raw) {
                Some(n) => n,
                None => {
                    warnings.push(format!(
                        "OTLP timeout must be a positive integer (ms); using default {} ms",
                        DEFAULT_TIMEOUT_MS
                    ));
                    DEFAULT_TIMEOUT_MS
                }
            },
        };

        let service_name = first_nonempty(lookup, &["OTEL_SERVICE_NAME"])
            .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_string());
        let mut resource_attributes = vec![
            ("service.name".to_string(), service_name),
            ("telemetry.sdk.language".to_string(), SDK_LANGUAGE.to_string()),
        ];
        resource_attributes.sort_by(|a, b| a.0.cmp(&b.0));

        ConfigOutcome {
            config: Some(OtlpConfig {
                endpoint,
                headers: Vec::new(),
                resource_attributes,
                interval_ms,
                timeout_ms,
            }),
            warnings,
        }
    }

    pub fn from_lookup(lookup: &dyn Fn(&str) -> Option<String>) -> Option<OtlpConfig> {
        Self::parse(lookup).config
    }

    /// Reads `std::env` once. Non-unicode values count as unset. Each warning is printed to
    /// stderr prefixed `postoffice: `.
    pub fn from_env() -> Option<OtlpConfig> {
        let lookup = |name: &str| std::env::var(name).ok();
        let outcome = Self::parse(&lookup);
        for w in &outcome.warnings {
            eprintln!("postoffice: {w}");
        }
        outcome.config
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k: &str| map.get(k).cloned()
    }

    #[test]
    fn unset_means_no_config_and_no_warning() {
        let out = OtlpConfig::parse(&lookup_of(&[]));
        assert!(out.config.is_none());
        assert!(out.warnings.is_empty());
    }

    #[test]
    fn generic_endpoint_gets_metrics_path_and_defaults() {
        let out = OtlpConfig::parse(&lookup_of(&[(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "http://127.0.0.1:4318/",
        )]));
        let cfg = out.config.expect("config");
        assert_eq!(cfg.endpoint.host, "127.0.0.1");
        assert_eq!(cfg.endpoint.port, 4318);
        assert_eq!(cfg.endpoint.target, "/v1/metrics");
        assert_eq!(cfg.endpoint.host_header, "127.0.0.1:4318");
        assert_eq!(cfg.endpoint.display, "http://127.0.0.1:4318");
        assert_eq!(cfg.interval_ms, DEFAULT_INTERVAL_MS);
        assert_eq!(cfg.timeout_ms, DEFAULT_TIMEOUT_MS);
        assert!(cfg
            .resource_attributes
            .contains(&("telemetry.sdk.language".to_string(), "rust".to_string())));
        assert!(cfg
            .resource_attributes
            .contains(&("service.name".to_string(), "postoffice".to_string())));
    }

    #[test]
    fn metrics_endpoint_is_used_as_is_and_default_port_omitted_from_host_header() {
        let out = OtlpConfig::parse(&lookup_of(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://ignored:1"),
            (
                "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
                "http://collector/custom?x=1",
            ),
        ]));
        let cfg = out.config.expect("config");
        assert_eq!(cfg.endpoint.port, 80);
        assert_eq!(cfg.endpoint.target, "/custom?x=1");
        assert_eq!(cfg.endpoint.host_header, "collector");
    }

    #[test]
    fn https_is_refused_with_redacted_warning() {
        let out = OtlpConfig::parse(&lookup_of(&[(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "https://collector.example:4318/path?token=abc",
        )]));
        assert!(out.config.is_none());
        assert_eq!(out.warnings.len(), 1);
        let w = &out.warnings[0];
        assert!(w.contains("no TLS"));
        assert!(!w.contains("token") && !w.contains("path"));
        assert!(w.contains("https://collector.example:4318"));

        let out = OtlpConfig::parse(&lookup_of(&[(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "http://secret:pw@collector.example:4318",
        )]));
        assert!(out.config.is_none());
        assert!(!out.warnings[0].contains("secret") && !out.warnings[0].contains("pw@"));
    }

    #[test]
    fn disabled_and_bad_interval() {
        let out = OtlpConfig::parse(&lookup_of(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
            ("OTEL_SDK_DISABLED", " TRUE "),
        ]));
        assert!(out.config.is_none() && out.warnings.is_empty());
        let out = OtlpConfig::parse(&lookup_of(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
            ("OTEL_METRIC_EXPORT_INTERVAL", "0"),
        ]));
        assert!(out.config.is_none());
        assert_eq!(out.warnings.len(), 1);
    }

    #[test]
    fn redact_endpoint_keeps_only_scheme_host_port() {
        assert_eq!(
            redact_endpoint("http://user:pw@host:99/a?b=c"),
            "http://host:99"
        );
        assert_eq!(redact_endpoint("http://[::1]:4318/x"), "http://[::1]:4318");
        assert_eq!(redact_endpoint("nonsense"), "<invalid-endpoint>");
        assert_eq!(redact_endpoint("http://:80/"), "<invalid-endpoint>");
    }

    const GENERIC: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
    const METRICS: &str = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT";
    const BASE: (&str, &str) = (GENERIC, "http://h:4318");

    fn run(pairs: &[(&str, &str)]) -> ConfigOutcome {
        OtlpConfig::parse(&lookup_of(pairs))
    }

    fn with_base<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
        let mut v = vec![BASE];
        v.extend_from_slice(extra);
        v
    }

    fn assert_off_one_warning(pairs: &[(&str, &str)]) -> String {
        let out = run(pairs);
        assert!(out.config.is_none(), "expected disabled for {pairs:?}");
        assert_eq!(out.warnings.len(), 1, "{pairs:?} -> {:?}", out.warnings);
        out.warnings[0].clone()
    }

    #[test]
    fn blank_values_are_unset() {
        for pairs in [
            vec![],
            vec![(GENERIC, ""), (METRICS, "   ")],
            vec![(GENERIC, "\t\n ")],
        ] {
            let out = run(&pairs);
            assert!(out.config.is_none() && out.warnings.is_empty(), "{pairs:?}");
        }
        // A blank metrics endpoint does not shadow a real generic one.
        let out = run(&[(METRICS, "  "), BASE]);
        assert_eq!(out.config.expect("cfg").endpoint.target, "/v1/metrics");
    }

    #[test]
    fn generic_endpoint_resolution_table() {
        // (generic value, expected target, expected host_header, expected port)
        let table = [
            ("http://h:4318", "/v1/metrics", "h:4318", 4318),
            ("http://h:4318/", "/v1/metrics", "h:4318", 4318),
            ("http://h:4318///", "/v1/metrics", "h:4318", 4318),
            ("http://h", "/v1/metrics", "h", 80),
            ("http://h/otel", "/otel/v1/metrics", "h", 80),
            ("HTTP://H:81", "/v1/metrics", "H:81", 81),
        ];
        for (url, target, host_header, port) in table {
            let cfg = run(&[(GENERIC, url)]).config.unwrap_or_else(|| panic!("{url}"));
            assert_eq!(cfg.endpoint.target, target, "{url}");
            assert_eq!(cfg.endpoint.host_header, host_header, "{url}");
            assert_eq!(cfg.endpoint.port, port, "{url}");
        }
    }

    #[test]
    fn metrics_endpoint_wins_and_is_not_extended() {
        let out = run(&[
            (GENERIC, "http://g:1"),
            (METRICS, "http://h:4318/custom/path?x=1"),
        ]);
        let cfg = out.config.expect("cfg");
        assert_eq!(cfg.endpoint.host, "h");
        assert_eq!(cfg.endpoint.target, "/custom/path?x=1");
        let cfg = run(&[(METRICS, "http://h:4318")]).config.expect("cfg");
        assert_eq!(cfg.endpoint.target, "/");
        assert!(out.warnings.is_empty());
    }

    #[test]
    fn query_without_path_and_fragment_are_normalized() {
        let cfg = run(&[(METRICS, "http://h:1?a=b#frag")]).config.expect("cfg");
        assert_eq!(cfg.endpoint.target, "/?a=b");
        let cfg = run(&[(METRICS, "http://h:1/p#frag")]).config.expect("cfg");
        assert_eq!(cfg.endpoint.target, "/p");
    }

    #[test]
    fn ipv6_literal_endpoint() {
        let cfg = run(&[(GENERIC, "http://[::1]:4318")]).config.expect("cfg");
        assert_eq!(cfg.endpoint.host, "::1");
        assert_eq!(cfg.endpoint.host_header, "[::1]:4318");
        assert_eq!(cfg.endpoint.display, "http://[::1]:4318");
    }

    #[test]
    fn sdk_disabled_is_case_and_whitespace_insensitive() {
        for v in ["true", "True", "TRUE", " true "] {
            let out = run(&with_base(&[("OTEL_SDK_DISABLED", v)]));
            assert!(out.config.is_none() && out.warnings.is_empty(), "{v}");
        }
        for v in ["false", "1", "yes", ""] {
            assert!(run(&with_base(&[("OTEL_SDK_DISABLED", v)])).config.is_some(), "{v}");
        }
    }

    #[test]
    fn https_is_refused_with_sidecar_hint_and_no_config() {
        let w = assert_off_one_warning(&[(METRICS, "https://h:4318")]);
        assert!(w.contains("no TLS"), "{w}");
        assert!(w.contains("sidecar"), "{w}");
        assert!(w.contains("https://h:4318"), "{w}");
        let w = assert_off_one_warning(&[(GENERIC, "HTTPS://h:4318/a/b?q=1")]);
        assert!(!w.contains("/a/b") && !w.contains("q=1"), "{w}");
    }

    #[test]
    fn invalid_endpoints_warn_once_and_disable() {
        for bad in [
            "ftp://x",
            "file:///etc/passwd",
            "http://",
            "host:4318",
            "http://h:99999",
            "http://h:abc",
            "http://h:",
            "http://h:-1",
            "http://h:+80",
            "http://h x/p",
            "http://h/p q",
            "http://h/p\r\nx-evil: 1",
            "http://h\u{0}/p",
            "http://[::1/p",
            "http://[::1]x/p",
            "http://[]:80/",
            "http://h:1:2/",
            "http://h\u{e9}:80/",
            "http://h/p\u{e9}",
        ] {
            assert_off_one_warning(&[(METRICS, bad)]);
        }
        // Whitespace inside the endpoint (leading/trailing is stripped like a blank).
        assert_off_one_warning(&[(METRICS, "http:// h:80")]);
    }

    #[test]
    fn userinfo_is_rejected_without_leaking_it() {
        for url in [
            "http://alice:pw@h:4318",
            "http://tok3n@h:4318",
            "http://alice:pw@h:4318/p?x=1",
        ] {
            let w = assert_off_one_warning(&[(METRICS, url)]);
            for secret in ["pw", "alice", "tok3n"] {
                assert!(!w.contains(secret), "{w}");
            }
            assert!(!w.to_ascii_lowercase().contains("user"), "{w}");
            assert!(w.contains("OTEL_EXPORTER_OTLP_HEADERS"), "{w}");
        }
    }

    #[test]
    fn warnings_never_contain_path_query_or_bad_values() {
        let w = assert_off_one_warning(&[(METRICS, "ftp://h:1/secret/path?token=abc")]);
        assert!(!w.contains("secret") && !w.contains("token"), "{w}");
        let w = assert_off_one_warning(&[(METRICS, "http://h:99999/secret/path")]);
        assert!(!w.contains("secret") && !w.contains("99999"), "{w}");
    }

    #[test]
    fn interval_default_and_valid() {
        assert_eq!(run(&[BASE]).config.unwrap().interval_ms, DEFAULT_INTERVAL_MS);
        let cfg = run(&with_base(&[("OTEL_METRIC_EXPORT_INTERVAL", "")])).config.unwrap();
        assert_eq!(cfg.interval_ms, 60_000);
        let cfg = run(&with_base(&[("OTEL_METRIC_EXPORT_INTERVAL", " 250 ")])).config.unwrap();
        assert_eq!(cfg.interval_ms, 250);
    }

    #[test]
    fn invalid_interval_warns_once_naming_variable_and_disables() {
        for bad in [
            "0",
            "-5",
            "abc",
            "1.5",
            "+5",
            "12ms",
            "99999999999999999999999",
            "18446744073709551616",
        ] {
            let w = assert_off_one_warning(&with_base(&[("OTEL_METRIC_EXPORT_INTERVAL", bad)]));
            assert!(w.contains("OTEL_METRIC_EXPORT_INTERVAL"), "{w}");
            assert!(!w.contains(bad) || bad.len() < 2, "{w}");
        }
        let cfg = run(&with_base(&[("OTEL_METRIC_EXPORT_INTERVAL", "18446744073709551615")]));
        assert_eq!(cfg.config.unwrap().interval_ms, u64::MAX);
    }

    #[test]
    fn timeout_default_precedence_and_invalid_fallback() {
        assert_eq!(run(&[BASE]).config.unwrap().timeout_ms, DEFAULT_TIMEOUT_MS);
        let cfg = run(&with_base(&[("OTEL_EXPORTER_OTLP_TIMEOUT", "2500")])).config.unwrap();
        assert_eq!(cfg.timeout_ms, 2500);
        let cfg = run(&with_base(&[
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500"),
            ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "100"),
        ]))
        .config
        .unwrap();
        assert_eq!(cfg.timeout_ms, 100);
        for bad in ["abc", "0", "-1", "99999999999999999999999"] {
            let out = run(&with_base(&[("OTEL_EXPORTER_OTLP_TIMEOUT", bad)]));
            assert_eq!(out.config.expect("export stays on").timeout_ms, 5000, "{bad}");
            assert_eq!(out.warnings.len(), 1, "{bad}");
            assert!(!out.warnings[0].contains(bad) || bad.len() < 2);
        }
    }

    #[test]
    fn grpc_protocol_disables_and_metrics_variable_wins() {
        for v in ["grpc", "GRPC", " Grpc "] {
            let w = assert_off_one_warning(&with_base(&[("OTEL_EXPORTER_OTLP_PROTOCOL", v)]));
            assert!(w.to_ascii_lowercase().contains("grpc"), "{w}");
        }
        assert_off_one_warning(&with_base(&[
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
            ("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc"),
        ]));
        let out = run(&with_base(&[
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "http/json"),
        ]));
        assert!(out.config.is_some() && out.warnings.is_empty());
    }

    #[test]
    fn http_protocols_and_unset_are_silent_unknown_warns_once() {
        for v in ["http/protobuf", "http/json", ""] {
            let out = run(&with_base(&[("OTEL_EXPORTER_OTLP_PROTOCOL", v)]));
            assert!(out.config.is_some() && out.warnings.is_empty(), "{v}");
        }
        let out = run(&with_base(&[("OTEL_EXPORTER_OTLP_PROTOCOL", "weird-r3dact")]));
        assert!(out.config.is_some());
        assert_eq!(out.warnings.len(), 1);
        assert!(out.warnings[0].contains("JSON"));
        assert!(!out.warnings[0].contains("r3dact"));
    }

    #[test]
    fn hostile_endpoint_and_scalar_input_never_panics() {
        let big = "a".repeat(1 << 20);
        let hostile: Vec<String> = vec![
            big.clone(),
            format!("http://{big}:80/"),
            format!("http://h/{big}"),
            "http://h\u{0}:80".to_string(),
            "\u{0}".to_string(),
            "http://\u{65e5}\u{672c}\u{8a9e}:80/\u{1f600}".to_string(),
            "http://%".to_string(),
            "http://h/%".to_string(),
            "http://[".to_string(),
            "http://]".to_string(),
            "http://[[::1]]:80".to_string(),
            "http://:".to_string(),
            "://".to_string(),
            "http://@".to_string(),
            "http://h:99999999999999999999".to_string(),
        ];
        for h in &hostile {
            for key in [GENERIC, METRICS] {
                let _ = OtlpConfig::parse(&lookup_of(&[(key, h.as_str())]));
            }
            let _ = redact_endpoint(h);
            for var in [
                "OTEL_METRIC_EXPORT_INTERVAL",
                "OTEL_EXPORTER_OTLP_TIMEOUT",
                "OTEL_EXPORTER_OTLP_PROTOCOL",
                "OTEL_SDK_DISABLED",
            ] {
                let _ = OtlpConfig::parse(&lookup_of(&[BASE, (var, h.as_str())]));
            }
        }
    }
}
