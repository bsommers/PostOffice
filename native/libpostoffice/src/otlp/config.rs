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

fn has_forbidden_char(s: &str) -> bool {
    s.chars().any(|c| (c as u32) <= 0x20 || (c as u32) == 0x7f)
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
        warnings.push(
            "OTLP endpoint must not contain credentials (userinfo); native metrics export disabled"
                .to_string(),
        );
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

fn first_nonblank(lookup: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    lookup(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

impl OtlpConfig {
    /// Pure parse of the `OTEL_*` variables (tracer subset; plan 11-03 completes the matrix).
    pub fn parse(lookup: &dyn Fn(&str) -> Option<String>) -> ConfigOutcome {
        let mut warnings: Vec<String> = Vec::new();
        let none = |warnings: Vec<String>| ConfigOutcome {
            config: None,
            warnings,
        };

        if let Some(v) = first_nonblank(lookup, "OTEL_SDK_DISABLED") {
            if v.eq_ignore_ascii_case("true") {
                return none(warnings);
            }
        }

        let url = if let Some(e) = first_nonblank(lookup, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") {
            e
        } else if let Some(e) = first_nonblank(lookup, "OTEL_EXPORTER_OTLP_ENDPOINT") {
            format!("{}/v1/metrics", e.trim_end_matches('/'))
        } else {
            return none(warnings);
        };
        let endpoint = match parse_endpoint(&url, &mut warnings) {
            Some(e) => e,
            None => return none(warnings),
        };

        let interval_ms = match first_nonblank(lookup, "OTEL_METRIC_EXPORT_INTERVAL") {
            None => DEFAULT_INTERVAL_MS,
            Some(raw) => {
                let ok = raw.chars().all(|c| c.is_ascii_digit());
                match raw.parse::<u64>() {
                    Ok(n) if ok && n > 0 => n,
                    _ => {
                        warnings.push(
                            "OTEL_METRIC_EXPORT_INTERVAL must be a positive integer of \
                             milliseconds; native metrics export disabled"
                                .to_string(),
                        );
                        return none(warnings);
                    }
                }
            }
        };

        let service_name = first_nonblank(lookup, "OTEL_SERVICE_NAME")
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
                timeout_ms: DEFAULT_TIMEOUT_MS,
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
}
