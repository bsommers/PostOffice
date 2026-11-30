//! Environment configuration for the native OTLP/HTTP metrics and traces exporters (D-04, D-06).
//!
//! Std only, never panics. Parsing goes through an injectable lookup so tests never touch the
//! process environment. Warnings never contain header values, attribute values, userinfo, path
//! or query; endpoints are only ever mentioned through [`redact_endpoint`].

use super::trace::TraceSettings;

pub const DEFAULT_INTERVAL_MS: u64 = 60_000;
/// `OTEL_BSP_SCHEDULE_DELAY` default: how often finished spans are flushed.
pub const DEFAULT_FLUSH_DELAY_MS: u64 = 5_000;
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

/// `signal` is the lowercase signal name used in warning text (`metrics` or `traces`).
fn parse_endpoint(url: &str, signal: &str, warnings: &mut Vec<String>) -> Option<Endpoint> {
    if has_userinfo(url) {
        warnings.push(format!(
            "native {signal} export disabled: credentials in the endpoint URL are not allowed for \
             {}; supply them through OTEL_EXPORTER_OTLP_HEADERS",
            redact_endpoint(url)
        ));
        return None;
    }
    let parts = match split_url(url) {
        Some(p) => p,
        None => {
            warnings.push(format!(
                "OTLP endpoint {} is not a valid URL; native {signal} export disabled",
                redact_endpoint(url)
            ));
            return None;
        }
    };
    match parts.scheme.as_str() {
        "http" => {}
        "https" => {
            warnings.push(format!(
                "OTLP endpoint {} uses https but native export has no TLS support; native \
                 {signal} export disabled (send to a local collector or sidecar over http \
                 instead)",
                parts.display()
            ));
            return None;
        }
        _ => {
            warnings.push(format!(
                "OTLP endpoint {} has an unsupported scheme; native {signal} export disabled",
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

const MAX_KV_ENTRIES: usize = 64;
const MAX_KV_LEN: usize = 4096;
const RESERVED_HEADERS: [&str; 5] = [
    "content-type",
    "content-length",
    "host",
    "connection",
    "transfer-encoding",
];

/// RFC 7230 token: non-empty, only `!#$%&'*+-.^_`|~` and ASCII alphanumerics.
fn is_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn has_control(s: &str) -> bool {
    s.chars().any(|c| (c as u32) < 0x20 || (c as u32) == 0x7f)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Percent-decodes like Python `urllib.parse.unquote`: a malformed `%` sequence stays literal and
/// every run of escaped bytes is decoded as UTF-8 with replacement characters.
fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut run: Vec<u8> = Vec::new();
    // Start of the pending literal text; always a char boundary (it only moves past `%XX`).
    let mut literal_start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let escaped = if bytes[i] == b'%' && i + 2 < bytes.len() {
            match (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                (Some(h), Some(l)) => Some(h * 16 + l),
                _ => None,
            }
        } else {
            None
        };
        match escaped {
            Some(byte) => {
                if run.is_empty() {
                    out.push_str(raw.get(literal_start..i).unwrap_or(""));
                }
                run.push(byte);
                i += 3;
                literal_start = i;
            }
            None => {
                if !run.is_empty() {
                    out.push_str(&String::from_utf8_lossy(&run));
                    run.clear();
                }
                i += 1;
            }
        }
    }
    if !run.is_empty() {
        out.push_str(&String::from_utf8_lossy(&run));
    }
    out.push_str(raw.get(literal_start..).unwrap_or(""));
    out
}

/// True for a latin-1 encodable string (every char at most U+00FF).
fn is_latin1(s: &str) -> bool {
    s.chars().all(|c| (c as u32) <= 0xff)
}

/// Parses `k=v,k2=v2` (W3C baggage style). Unsafe or malformed entries are skipped with one
/// warning naming only the kind and 1-based position, never a value.
fn parse_kv_list(raw: &str, is_header: bool) -> (Vec<(String, String)>, Vec<String>) {
    let kind = if is_header { "header" } else { "resource attribute" };
    let mut result: Vec<(String, String)> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    for (index, entry) in raw.split(',').enumerate() {
        let position = index + 1;
        if entry.trim().is_empty() {
            continue;
        }
        if position > MAX_KV_ENTRIES {
            warnings.push(format!(
                "OTLP {kind} entries beyond the first {MAX_KV_ENTRIES} are ignored"
            ));
            break;
        }
        let mut reason: Option<&str> = None;
        let mut key = String::new();
        let mut value = String::new();
        if entry.len() > MAX_KV_LEN && entry.chars().count() > MAX_KV_LEN {
            reason = Some("too long");
        } else if let Some((raw_key, raw_value)) = entry.split_once('=') {
            key = raw_key.trim().to_string();
            value = percent_decode(raw_value.trim());
            if !is_token(&key) {
                reason = Some("invalid name");
            } else if has_control(&value) {
                reason = Some("control characters in value");
            } else if is_header && RESERVED_HEADERS.contains(&key.to_ascii_lowercase().as_str()) {
                reason = Some("reserved name");
            } else if is_header && !is_latin1(&value) {
                reason = Some("unencodable value");
            }
        } else {
            reason = Some("missing '='");
        }
        if let Some(reason) = reason {
            warnings.push(format!("OTLP {kind} entry {position} skipped ({reason})"));
            continue;
        }
        if is_header {
            result.retain(|(k, _)| !k.eq_ignore_ascii_case(&key));
            result.push((key, value));
        } else {
            set_attribute(&mut result, &key, value);
        }
    }
    (result, warnings)
}

/// Inserts or replaces (exact key) an attribute.
fn set_attribute(list: &mut Vec<(String, String)>, key: &str, value: String) {
    match list.iter_mut().find(|(k, _)| k == key) {
        Some(slot) => slot.1 = value,
        None => list.push((key.to_string(), value)),
    }
}

fn set_attribute_default(list: &mut Vec<(String, String)>, key: &str, value: &str) {
    if !list.iter().any(|(k, _)| k == key) {
        list.push((key.to_string(), value.to_string()));
    }
}

/// Metrics headers override generic ones per lower-cased name; generic order is kept.
fn merge_headers(
    generic: Vec<(String, String)>,
    specific: Vec<(String, String)>,
) -> Vec<(String, String)> {
    let mut merged: Vec<(String, String)> = generic
        .into_iter()
        .filter(|(k, _)| !specific.iter().any(|(s, _)| s.eq_ignore_ascii_case(k)))
        .collect();
    merged.extend(specific);
    merged
}

/// Variable names that differ per signal; everything else is shared.
struct SignalVars {
    /// Lowercase signal name used in warning text.
    name: &'static str,
    protocol: &'static str,
    timeout: &'static str,
    headers: &'static str,
}

const METRICS_VARS: SignalVars = SignalVars {
    name: "metrics",
    protocol: "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
    timeout: "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
    headers: "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
};

const TRACES_VARS: SignalVars = SignalVars {
    name: "traces",
    protocol: "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
    timeout: "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
    headers: "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
};

type Pairs = Vec<(String, String)>;

/// Protocol, timeout, headers and resource attributes: identical rules for both signals.
/// `None` means the signal is disabled (grpc); the reason is already in `warnings`.
fn parse_signal_tail(
    lookup: &dyn Fn(&str) -> Option<String>,
    sig: &SignalVars,
    warnings: &mut Vec<String>,
) -> Option<(u64, Pairs, Pairs)> {
    let protocol = first_nonempty(lookup, &[sig.protocol, "OTEL_EXPORTER_OTLP_PROTOCOL"])
        .map(|p| p.to_ascii_lowercase())
        .unwrap_or_default();
    if protocol == "grpc" {
        warnings.push(format!(
            "native {} export disabled: grpc protocol is not supported (use http/json)",
            sig.name
        ));
        return None;
    }
    if !protocol.is_empty() && protocol != "http/protobuf" && protocol != "http/json" {
        warnings.push("OTLP protocol is not recognized; sending OTLP/HTTP JSON".to_string());
    }

    let timeout_ms = match first_nonempty(lookup, &[sig.timeout, "OTEL_EXPORTER_OTLP_TIMEOUT"]) {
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

    let mut kv = |name: &str, is_header: bool| {
        let raw = first_nonempty(lookup, &[name]).unwrap_or_default();
        let (entries, kv_warnings) = parse_kv_list(&raw, is_header);
        warnings.extend(kv_warnings);
        entries
    };
    let generic_headers = kv("OTEL_EXPORTER_OTLP_HEADERS", true);
    let signal_headers = kv(sig.headers, true);
    let mut resource_attributes = kv("OTEL_RESOURCE_ATTRIBUTES", false);
    let headers = merge_headers(generic_headers, signal_headers);
    if let Some(name) = first_nonempty(lookup, &["OTEL_SERVICE_NAME"]) {
        set_attribute(&mut resource_attributes, "service.name", name);
    }
    set_attribute_default(&mut resource_attributes, "service.name", DEFAULT_SERVICE_NAME);
    set_attribute_default(&mut resource_attributes, "telemetry.sdk.language", SDK_LANGUAGE);
    super::sort_stable_by(&mut resource_attributes, |a, b| a.0 > b.0);
    Some((timeout_ms, headers, resource_attributes))
}

/// `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` to a ratio in `[0, 1]`. Every sampler
/// stays parent-based; an unknown name fails closed (`None`, one warning); a bad argument warns
/// once and uses 1.0. Warnings carry variable names, never values.
fn parse_sampler(lookup: &dyn Fn(&str) -> Option<String>, warnings: &mut Vec<String>) -> Option<f64> {
    let fixed = match first_nonempty(lookup, &["OTEL_TRACES_SAMPLER"]) {
        None => None,
        Some(name) => {
            let is = |candidate: &str| name.eq_ignore_ascii_case(candidate);
            if is("parentbased_traceidratio") || is("traceidratio") {
                None
            } else if is("parentbased_always_on") || is("always_on") {
                Some(1.0)
            } else if is("parentbased_always_off") || is("always_off") {
                Some(0.0)
            } else {
                warnings.push(
                    "OTEL_TRACES_SAMPLER is not recognized; native tracing disabled".to_string(),
                );
                return None;
            }
        }
    };
    if let Some(ratio) = fixed {
        return Some(ratio);
    }
    Some(match first_nonempty(lookup, &["OTEL_TRACES_SAMPLER_ARG"]) {
        None => 1.0,
        Some(raw) => match raw.parse::<f64>() {
            Ok(r) if r.is_finite() && (0.0..=1.0).contains(&r) => r,
            _ => {
                warnings.push(
                    "OTEL_TRACES_SAMPLER_ARG must be a number between 0 and 1; using 1.0"
                        .to_string(),
                );
                1.0
            }
        },
    })
}

/// Prints each warning to stderr prefixed `postoffice: `.
pub(crate) fn print_warnings(warnings: &[String]) {
    for w in warnings {
        eprintln!("postoffice: {w}");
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
        let endpoint = match parse_endpoint(&url, "metrics", &mut warnings) {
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

        let (timeout_ms, headers, resource_attributes) =
            match parse_signal_tail(lookup, &METRICS_VARS, &mut warnings) {
                Some(t) => t,
                None => return none(warnings),
            };
        ConfigOutcome {
            config: Some(OtlpConfig {
                endpoint,
                headers,
                resource_attributes,
                interval_ms,
                timeout_ms,
            }),
            warnings,
        }
    }

    /// Pure parse of the traces variables (12-CONTRACT.md C5). `interval_ms` of the returned
    /// config carries the batch flush delay; the sampler ratio comes back separately because
    /// `OtlpConfig` derives `Eq`. Metrics-only variables are never read.
    pub fn parse_traces(lookup: &dyn Fn(&str) -> Option<String>) -> (ConfigOutcome, TraceSettings) {
        let mut warnings: Vec<String> = Vec::new();
        let off = |warnings: Vec<String>| {
            (
                ConfigOutcome {
                    config: None,
                    warnings,
                },
                TraceSettings::default(),
            )
        };
        let disabled = |name: &str| {
            first_nonempty(lookup, &[name]).map_or(false, |v| v.eq_ignore_ascii_case("true"))
        };
        if disabled("OTEL_SDK_DISABLED") {
            return off(warnings);
        }
        if first_nonempty(lookup, &["OTEL_TRACES_EXPORTER"])
            .map_or(false, |v| v.eq_ignore_ascii_case("none"))
        {
            return off(warnings);
        }
        let url = if let Some(e) = first_nonempty(lookup, &["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]) {
            e
        } else if let Some(e) = first_nonempty(lookup, &["OTEL_EXPORTER_OTLP_ENDPOINT"]) {
            format!("{}/v1/traces", e.trim_end_matches('/'))
        } else {
            return off(warnings);
        };
        let endpoint = match parse_endpoint(&url, "traces", &mut warnings) {
            Some(e) => e,
            None => return off(warnings),
        };
        let ratio = match parse_sampler(lookup, &mut warnings) {
            Some(r) => r,
            None => return off(warnings),
        };
        let flush_ms = match first_nonempty(lookup, &["OTEL_BSP_SCHEDULE_DELAY"]) {
            None => DEFAULT_FLUSH_DELAY_MS,
            Some(raw) => parse_positive_u64(&raw).unwrap_or_else(|| {
                warnings.push(
                    "OTEL_BSP_SCHEDULE_DELAY must be a positive integer of milliseconds; using \
                     default 5000 ms"
                        .to_string(),
                );
                DEFAULT_FLUSH_DELAY_MS
            }),
        };
        let (timeout_ms, headers, resource_attributes) =
            match parse_signal_tail(lookup, &TRACES_VARS, &mut warnings) {
                Some(t) => t,
                None => return off(warnings),
            };
        (
            ConfigOutcome {
                config: Some(OtlpConfig {
                    endpoint,
                    headers,
                    resource_attributes,
                    interval_ms: flush_ms,
                    timeout_ms,
                }),
                warnings,
            },
            TraceSettings { ratio },
        )
    }

    /// Traces configuration from `std::env`; each warning goes to stderr prefixed `postoffice: `.
    pub fn traces_from_env() -> Option<(OtlpConfig, TraceSettings)> {
        let lookup = |name: &str| std::env::var(name).ok();
        let (outcome, settings) = Self::parse_traces(&lookup);
        print_warnings(&outcome.warnings);
        outcome.config.map(|c| (c, settings))
    }

    pub fn from_lookup(lookup: &dyn Fn(&str) -> Option<String>) -> Option<OtlpConfig> {
        Self::parse(lookup).config
    }

    /// Reads `std::env` once. Non-unicode values count as unset. Each warning is printed to
    /// stderr prefixed `postoffice: `.
    pub fn from_env() -> Option<OtlpConfig> {
        let lookup = |name: &str| std::env::var(name).ok();
        let outcome = Self::parse(&lookup);
        print_warnings(&outcome.warnings);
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
    fn redaction_keeps_only_scheme_host_port() {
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

    const HEADERS: &str = "OTEL_EXPORTER_OTLP_HEADERS";
    const METRICS_HEADERS: &str = "OTEL_EXPORTER_OTLP_METRICS_HEADERS";
    const ATTRS: &str = "OTEL_RESOURCE_ATTRIBUTES";

    fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter().map(|(k, x)| (k.to_string(), x.to_string())).collect()
    }

    fn headers_of(raw: &str) -> (Vec<(String, String)>, Vec<String>) {
        let out = run(&with_base(&[(HEADERS, raw)]));
        (out.config.expect("cfg").headers, out.warnings)
    }

    fn attrs_of(extra: &[(&str, &str)]) -> (Vec<(String, String)>, Vec<String>) {
        let out = run(&with_base(extra));
        (out.config.expect("cfg").resource_attributes, out.warnings)
    }

    fn attr<'a>(attrs: &'a [(String, String)], key: &str) -> Option<&'a str> {
        attrs.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    #[test]
    fn headers_parse_strip_and_percent_decode() {
        let (h, w) = headers_of("x-api-key=k1, authorization=Bearer%20tok");
        assert_eq!(h, pairs(&[("x-api-key", "k1"), ("authorization", "Bearer tok")]));
        assert!(w.is_empty());
        assert_eq!(headers_of("k1=alpha, k2 = beta").0, pairs(&[("k1", "alpha"), ("k2", "beta")]));
        assert_eq!(headers_of("a=b%20c").0, pairs(&[("a", "b c")]));
        assert_eq!(headers_of("a=%e2%82").0.len(), 0, "invalid utf-8 decodes to U+FFFD, not latin-1");
    }

    #[test]
    fn header_value_keeps_everything_after_first_equals() {
        assert_eq!(
            headers_of("Authorization=Basic abc==").0,
            pairs(&[("Authorization", "Basic abc==")])
        );
    }

    #[test]
    fn metrics_headers_override_generic_per_name_case_insensitively() {
        let out = run(&with_base(&[
            (HEADERS, "X-Tenant=a,keep=1"),
            (METRICS_HEADERS, "x-tenant=b"),
        ]));
        assert_eq!(
            out.config.unwrap().headers,
            pairs(&[("keep", "1"), ("x-tenant", "b")])
        );
    }

    #[test]
    fn later_duplicate_header_in_one_list_wins_any_case() {
        assert_eq!(
            headers_of("X-A=1,y=2,x-a=3").0,
            pairs(&[("y", "2"), ("x-a", "3")])
        );
    }

    #[test]
    fn malformed_header_entries_are_skipped_with_one_warning_each() {
        let long = format!("x-c={}", "a".repeat(4100));
        let cases: [(&str, String); 8] = [
            ("noequals", "noequals".to_string()),
            ("emptykey", "=v".to_string()),
            ("badtoken", "bad key=v".to_string()),
            ("crlf", "x-a=v%0D%0Ax-evil: 1".to_string()),
            ("ctrl", "x-b=v%01".to_string()),
            ("toolong", long),
            ("nonlatin", "x-d=%E2%82%AC".to_string()),
            ("literal-ctrl", "x-e=a\u{1}b".to_string()),
        ];
        for (name, raw) in cases {
            let (h, w) = headers_of(&format!("{raw},good=1"));
            assert_eq!(h, pairs(&[("good", "1")]), "{name}");
            assert_eq!(w.len(), 1, "{name}: {w:?}");
            assert!(w[0].contains("header") && w[0].contains('1'), "{name}: {w:?}");
        }
        // Position is 1-based and counts the slot, not the surviving entry.
        let (_, w) = headers_of("a=1,,bad key=2");
        assert_eq!(w.len(), 1);
        assert!(w[0].contains("entry 3"), "{w:?}");
    }

    #[test]
    fn latin1_header_values_up_to_u00ff_are_accepted() {
        assert_eq!(headers_of("x=%C3%A9").0, pairs(&[("x", "\u{e9}")]));
        assert_eq!(headers_of("x=%C3%BF").0, pairs(&[("x", "\u{ff}")]));
        assert_eq!(headers_of("x=%C4%80").0.len(), 0);
    }

    #[test]
    fn reserved_header_names_are_skipped_any_case() {
        let raw = "Content-Type=x,CONTENT-LENGTH=1,Host=evil,connection=keep-alive,\
                   Transfer-Encoding=chunked,ok=1";
        let (h, w) = headers_of(raw);
        assert_eq!(h, pairs(&[("ok", "1")]));
        assert_eq!(w.len(), 5);
    }

    #[test]
    fn blank_header_entries_are_silent() {
        let (h, w) = headers_of("a=1, ,,  ,b=2");
        assert_eq!(h, pairs(&[("a", "1"), ("b", "2")]));
        assert!(w.is_empty());
    }

    #[test]
    fn entries_beyond_the_64th_are_ignored_with_one_warning() {
        let raw = (0..70).map(|i| format!("k{i}=v{i}")).collect::<Vec<_>>().join(",");
        let (h, w) = headers_of(&raw);
        assert_eq!(h.len(), 64);
        assert!(h.iter().any(|(k, _)| k == "k63"));
        assert!(!h.iter().any(|(k, _)| k == "k64"));
        assert_eq!(w.len(), 1, "{w:?}");
        // Blank slots count towards the position, exactly like config.py.
        let raw = format!("{}k=1", ",".repeat(64));
        let (h, w) = headers_of(&raw);
        assert!(h.is_empty());
        assert_eq!(w.len(), 1);
        // Trailing blanks past the cap warn nothing.
        let raw = format!("k=1{}", ",".repeat(100));
        assert!(headers_of(&raw).1.is_empty());
    }

    #[test]
    fn entry_length_cap_is_4096_characters_inclusive() {
        let ok = format!("k={}", "a".repeat(4094));
        assert_eq!(ok.chars().count(), 4096);
        assert_eq!(headers_of(&ok).0.len(), 1);
        let too_long = format!("k={}", "a".repeat(4095));
        let (h, w) = headers_of(&too_long);
        assert!(h.is_empty() && w.len() == 1);
    }

    #[test]
    fn resource_attributes_parse_decode_and_sort() {
        let (a, w) = attrs_of(&[(ATTRS, "team=a%20b,deployment.environment=ci")]);
        assert!(w.is_empty());
        assert_eq!(attr(&a, "deployment.environment"), Some("ci"));
        assert_eq!(attr(&a, "team"), Some("a b"));
        let keys: Vec<&String> = a.iter().map(|(k, _)| k).collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
    }

    #[test]
    fn service_name_precedence_and_sdk_language_default() {
        let (a, _) = attrs_of(&[]);
        assert_eq!(attr(&a, "service.name"), Some("postoffice"));
        assert_eq!(attr(&a, "telemetry.sdk.language"), Some("rust"));
        let (a, _) = attrs_of(&[(ATTRS, "service.name=from-attrs")]);
        assert_eq!(attr(&a, "service.name"), Some("from-attrs"));
        let (a, _) = attrs_of(&[(ATTRS, "service.name=from-attrs"), ("OTEL_SERVICE_NAME", "from-env")]);
        assert_eq!(attr(&a, "service.name"), Some("from-env"));
        assert_eq!(a.iter().filter(|(k, _)| k == "service.name").count(), 1);
        let (a, _) = attrs_of(&[(ATTRS, "service.name=from-attrs"), ("OTEL_SERVICE_NAME", "  ")]);
        assert_eq!(attr(&a, "service.name"), Some("from-attrs"));
        let (a, _) = attrs_of(&[(ATTRS, "telemetry.sdk.language=custom")]);
        assert_eq!(attr(&a, "telemetry.sdk.language"), Some("custom"));
    }

    #[test]
    fn malformed_resource_entries_skipped_and_reserved_names_allowed() {
        let (a, w) = attrs_of(&[(ATTRS, "noequals,=v,ok=1,bad key=x,ctl=v%0A")]);
        assert_eq!(attr(&a, "ok"), Some("1"));
        assert_eq!(attr(&a, "ctl"), None);
        assert_eq!(w.len(), 4, "{w:?}");
        assert!(w.iter().all(|m| m.contains("resource attribute")));
        let (a, w) = attrs_of(&[(ATTRS, "host=h1,x=\u{20ac}")]);
        assert_eq!(attr(&a, "host"), Some("h1"));
        assert_eq!(attr(&a, "x"), Some("\u{20ac}"));
        assert!(w.is_empty());
    }

    #[test]
    fn no_warning_contains_header_attribute_or_url_secrets() {
        let mut all: Vec<String> = Vec::new();
        for interval in ["r3dact", "100"] {
            let out = run(&[
                (GENERIC, "http://h:4318"),
                (HEADERS, "Authorization=s3cret,bad key=s3cret,x=s3cret%0A,host=s3cret"),
                (METRICS_HEADERS, "y=s3cret\u{1},z=%E2%82%ACs3cret"),
                (ATTRS, "tok=r3dact,noeq,bad key=r3dact,c=r3dact%0A"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "weird-r3dact"),
                ("OTEL_EXPORTER_OTLP_TIMEOUT", "r3dact"),
                ("OTEL_METRIC_EXPORT_INTERVAL", interval),
            ]);
            all.extend(out.warnings);
        }
        for url in [
            "http://u53r:p4ss@h:4318/p4th?qu3ry=1",
            "https://u53r:p4ss@h:4318/p4th?qu3ry=1",
            "ftp://u53r:p4ss@h:4318/p4th?qu3ry=1",
            "http://h:99999/p4th?qu3ry=1",
        ] {
            all.extend(run(&[(METRICS, url)]).warnings);
        }
        assert!(all.len() >= 10);
        for w in &all {
            for secret in ["s3cret", "r3dact", "u53r", "p4ss", "p4th", "qu3ry"] {
                assert!(!w.contains(secret), "{w}");
            }
        }
    }

    #[test]
    fn debug_output_of_outcome_has_no_secret_in_warnings_only() {
        // Config values themselves are data for the transport; warnings are the log surface.
        let out = run(&with_base(&[(HEADERS, "k=s3cret,bad key=s3cret")]));
        assert!(format!("{:?}", out.warnings).find("s3cret").is_none());
    }

    #[test]
    fn hostile_lists_never_panic() {
        let big = "a".repeat(1 << 20);
        let commas = ",".repeat(5000);
        let many = (0..5000).map(|i| format!("k{i}=v")).collect::<Vec<_>>().join(",");
        let hostile: Vec<String> = vec![
            format!("k={big}"),
            commas,
            many,
            "k=\u{0}".to_string(),
            "\u{0}=v".to_string(),
            "k=%4".to_string(),
            "k=%".to_string(),
            "k=%%%".to_string(),
            "k=%zz%0".to_string(),
            "k=%ff%fe%80".to_string(),
            "k=%E2%82".to_string(),
            "\u{65e5}\u{672c}=v".to_string(),
            "k=\u{65e5}\u{672c}\u{1f600}%".to_string(),
            "=".to_string(),
            "==".to_string(),
            ",=,=,".to_string(),
        ];
        for h in &hostile {
            for var in [HEADERS, METRICS_HEADERS, ATTRS, "OTEL_SERVICE_NAME"] {
                let out = run(&with_base(&[(var, h.as_str())]));
                assert!(out.config.is_some(), "export stays on for bad list input");
            }
        }
    }

    #[test]
    fn unquote_semantics_match_python() {
        assert_eq!(percent_decode("a%20b"), "a b");
        assert_eq!(percent_decode("%"), "%");
        assert_eq!(percent_decode("%4"), "%4");
        assert_eq!(percent_decode("%zz"), "%zz");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%41%4a"), "AJ");
        assert_eq!(percent_decode("%E2%82%AC"), "\u{20ac}");
        assert_eq!(percent_decode("%ff"), "\u{fffd}");
        assert_eq!(percent_decode("\u{20ac}%41"), "\u{20ac}A");
        assert_eq!(percent_decode("%E2\u{20ac}"), "\u{fffd}\u{20ac}");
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

    mod traces {
        use super::*;
        use crate::otlp::trace::TraceSettings;

        const T_ENDPOINT: &str = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT";
        const T_HEADERS: &str = "OTEL_EXPORTER_OTLP_TRACES_HEADERS";
        const SAMPLER: &str = "OTEL_TRACES_SAMPLER";
        const SAMPLER_ARG: &str = "OTEL_TRACES_SAMPLER_ARG";
        const DELAY: &str = "OTEL_BSP_SCHEDULE_DELAY";

        fn t(pairs: &[(&str, &str)]) -> (ConfigOutcome, TraceSettings) {
            OtlpConfig::parse_traces(&lookup_of(pairs))
        }

        fn t_cfg(pairs: &[(&str, &str)]) -> OtlpConfig {
            t(pairs).0.config.expect("traces config")
        }

        fn t_off_one_warning(pairs: &[(&str, &str)]) -> String {
            let (out, _) = t(pairs);
            assert!(out.config.is_none(), "expected disabled for {pairs:?}");
            assert_eq!(out.warnings.len(), 1, "{pairs:?} -> {:?}", out.warnings);
            out.warnings[0].clone()
        }

        fn t_silent_off(pairs: &[(&str, &str)]) {
            let (out, _) = t(pairs);
            assert!(out.config.is_none(), "{pairs:?}");
            assert!(out.warnings.is_empty(), "{pairs:?} -> {:?}", out.warnings);
        }

        #[test]
        fn neither_endpoint_means_off_and_silent_even_with_other_settings() {
            t_silent_off(&[]);
            t_silent_off(&[(SAMPLER, "bogus"), (SAMPLER_ARG, "bogus"), (DELAY, "bogus")]);
            t_silent_off(&[(T_ENDPOINT, "  "), (GENERIC, "")]);
            // A metrics-only endpoint never enables traces.
            t_silent_off(&[(METRICS, "http://h:4318/v1/metrics")]);
        }

        #[test]
        fn traces_endpoint_is_used_as_given_and_wins_over_the_base() {
            let cfg = t_cfg(&[(GENERIC, "http://g:1"), (T_ENDPOINT, "http://h:4318/custom/x?y=1")]);
            assert_eq!(cfg.endpoint.host, "h");
            assert_eq!(cfg.endpoint.target, "/custom/x?y=1");
            let cfg = t_cfg(&[(T_ENDPOINT, "http://h:4318")]);
            assert_eq!(cfg.endpoint.target, "/");
        }

        #[test]
        fn base_endpoint_also_enables_traces_with_the_v1_traces_path() {
            for (url, target, port) in [
                ("http://h:4318", "/v1/traces", 4318),
                ("http://h:4318/", "/v1/traces", 4318),
                ("http://h:4318///", "/v1/traces", 4318),
                ("http://h/otel", "/otel/v1/traces", 80),
            ] {
                let cfg = t_cfg(&[(GENERIC, url)]);
                assert_eq!(cfg.endpoint.target, target, "{url}");
                assert_eq!(cfg.endpoint.port, port, "{url}");
            }
            let cfg = t_cfg(&[BASE]);
            assert_eq!(cfg.interval_ms, 5000, "flush delay default");
            assert_eq!(cfg.timeout_ms, DEFAULT_TIMEOUT_MS);
            assert!(cfg
                .resource_attributes
                .contains(&("telemetry.sdk.language".to_string(), "rust".to_string())));
            assert!(cfg
                .resource_attributes
                .contains(&("service.name".to_string(), "postoffice".to_string())));
        }

        #[test]
        fn exporter_none_and_sdk_disabled_opt_out_silently() {
            for v in ["none", "NONE", " None "] {
                t_silent_off(&[BASE, ("OTEL_TRACES_EXPORTER", v)]);
            }
            for v in ["otlp", "console", "", "  "] {
                assert!(t(&[BASE, ("OTEL_TRACES_EXPORTER", v)]).0.config.is_some(), "{v:?}");
            }
            for v in ["true", "TRUE", " True "] {
                t_silent_off(&[BASE, ("OTEL_SDK_DISABLED", v)]);
            }
            assert!(t(&[BASE, ("OTEL_SDK_DISABLED", "false")]).0.config.is_some());
            // The metrics parser ignores the traces opt-out.
            assert!(run(&[BASE, ("OTEL_TRACES_EXPORTER", "none")]).config.is_some());
        }

        #[test]
        fn traces_headers_override_generic_ones_per_name() {
            let cfg = t_cfg(&[
                BASE,
                (HEADERS, "X-Tenant=a,keep=1"),
                (T_HEADERS, "x-tenant=b"),
                (METRICS_HEADERS, "metrics-only=1"),
            ]);
            assert_eq!(cfg.headers, pairs(&[("keep", "1"), ("x-tenant", "b")]));
        }

        #[test]
        fn timeout_precedence_and_invalid_fallback() {
            assert_eq!(t_cfg(&[BASE, ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500")]).timeout_ms, 2500);
            let cfg = t_cfg(&[
                BASE,
                ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500"),
                ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "100"),
                ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "9"),
            ]);
            assert_eq!(cfg.timeout_ms, 100);
            for bad in ["abc", "0", "-1", "99999999999999999999999"] {
                let (out, _) = t(&[BASE, ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", bad)]);
                assert_eq!(out.config.expect("stays on").timeout_ms, 5000, "{bad}");
                assert_eq!(out.warnings.len(), 1, "{bad}");
                assert!(!out.warnings[0].contains(bad) || bad.len() < 2);
            }
        }

        #[test]
        fn grpc_disables_and_unknown_protocols_warn_once() {
            let w = t_off_one_warning(&[BASE, ("OTEL_EXPORTER_OTLP_PROTOCOL", " GRPC ")]);
            assert!(w.to_ascii_lowercase().contains("grpc") && w.contains("traces"), "{w}");
            t_off_one_warning(&[
                BASE,
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
                ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "grpc"),
            ]);
            let (out, _) = t(&[
                BASE,
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
                ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/json"),
            ]);
            assert!(out.config.is_some() && out.warnings.is_empty());
            // A metrics-only grpc setting never disables traces.
            let (out, _) = t(&[BASE, ("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc")]);
            assert!(out.config.is_some() && out.warnings.is_empty());
            let (out, _) = t(&[BASE, ("OTEL_EXPORTER_OTLP_PROTOCOL", "weird-r3dact")]);
            assert!(out.config.is_some());
            assert_eq!(out.warnings.len(), 1);
            assert!(!out.warnings[0].contains("r3dact"));
        }

        #[test]
        fn sampler_names_and_ratio_matrix() {
            let ratio = |extra: &[(&str, &str)]| -> f64 {
                let mut v = vec![BASE];
                v.extend_from_slice(extra);
                let (out, s) = t(&v);
                assert!(out.config.is_some(), "{extra:?}");
                s.ratio
            };
            assert_eq!(ratio(&[]), 1.0);
            assert_eq!(ratio(&[(SAMPLER_ARG, "0.25")]), 0.25);
            assert_eq!(ratio(&[(SAMPLER, "traceidratio"), (SAMPLER_ARG, "0.5")]), 0.5);
            assert_eq!(ratio(&[(SAMPLER, "parentbased_traceidratio"), (SAMPLER_ARG, " 0.75 ")]), 0.75);
            assert_eq!(ratio(&[(SAMPLER, "ParentBased_TraceIdRatio"), (SAMPLER_ARG, "0")]), 0.0);
            assert_eq!(ratio(&[(SAMPLER, "traceidratio"), (SAMPLER_ARG, "1")]), 1.0);
            for name in ["always_on", "parentbased_always_on"] {
                assert_eq!(ratio(&[(SAMPLER, name), (SAMPLER_ARG, "0.1")]), 1.0, "{name}");
                // The argument is ignored for the always_* names, even a bad one, silently.
                let (out, _) = t(&[BASE, (SAMPLER, name), (SAMPLER_ARG, "junk")]);
                assert!(out.warnings.is_empty(), "{name}");
            }
            for name in ["always_off", "parentbased_always_off"] {
                assert_eq!(ratio(&[(SAMPLER, name), (SAMPLER_ARG, "0.9")]), 0.0, "{name}");
            }
        }

        #[test]
        fn unknown_sampler_warns_once_and_disables_without_leaking_the_name() {
            for bad in ["jaeger_remote", "xray-r3dact", "parentbased_traceidratio2"] {
                let w = t_off_one_warning(&[BASE, (SAMPLER, bad)]);
                assert!(w.contains("OTEL_TRACES_SAMPLER"), "{w}");
                assert!(!w.contains("r3dact") && !w.contains("jaeger"), "{w}");
            }
        }

        #[test]
        fn bad_sampler_argument_warns_once_and_uses_one() {
            for bad in ["abc", "-0.1", "1.5", "nan", "NaN", "inf", "-inf", "1e9", "0x1"] {
                let (out, s) = t(&[BASE, (SAMPLER, "traceidratio"), (SAMPLER_ARG, bad)]);
                assert!(out.config.is_some(), "{bad}");
                assert_eq!(s.ratio, 1.0, "{bad}");
                assert_eq!(out.warnings.len(), 1, "{bad}: {:?}", out.warnings);
                assert!(out.warnings[0].contains("OTEL_TRACES_SAMPLER_ARG"));
                assert!(!out.warnings[0].contains(bad) || bad.len() < 2, "{bad}");
            }
            // Blank counts as unset.
            let (out, s) = t(&[BASE, (SAMPLER_ARG, "  ")]);
            assert!(out.warnings.is_empty() && s.ratio == 1.0);
            let (_, s) = t(&[BASE, (SAMPLER_ARG, "1e-1")]);
            assert_eq!(s.ratio, 0.1);
        }

        #[test]
        fn flush_delay_valid_invalid_and_default() {
            assert_eq!(t_cfg(&[BASE, (DELAY, " 250 ")]).interval_ms, 250);
            assert_eq!(t_cfg(&[BASE, (DELAY, "")]).interval_ms, 5000);
            for bad in ["0", "-5", "abc", "1.5", "99999999999999999999999"] {
                let (out, _) = t(&[BASE, (DELAY, bad)]);
                assert_eq!(out.config.expect("stays on").interval_ms, 5000, "{bad}");
                assert_eq!(out.warnings.len(), 1, "{bad}");
                assert!(out.warnings[0].contains("OTEL_BSP_SCHEDULE_DELAY"));
                assert!(!out.warnings[0].contains(bad) || bad.len() < 2);
            }
        }

        #[test]
        fn metrics_only_variables_never_disable_traces() {
            for (k, v) in [
                ("OTEL_METRIC_EXPORT_INTERVAL", "0"),
                ("OTEL_METRIC_EXPORT_INTERVAL", "abc"),
                ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "ftp://bad"),
                ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "x"),
                ("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc"),
                (METRICS_HEADERS, "bad key=1"),
            ] {
                let (out, _) = t(&[BASE, (k, v)]);
                assert!(out.config.is_some(), "{k}");
                assert!(out.warnings.is_empty(), "{k}: {:?}", out.warnings);
            }
        }

        #[test]
        fn https_userinfo_and_bad_endpoints_are_refused_like_metrics() {
            let w = t_off_one_warning(&[(T_ENDPOINT, "https://collector.example:4318/p4th?t0ken=1")]);
            assert!(w.contains("no TLS") && w.contains("sidecar") && w.contains("traces"), "{w}");
            assert!(w.contains("https://collector.example:4318"));
            assert!(!w.contains("p4th") && !w.contains("t0ken"), "{w}");
            let w = t_off_one_warning(&[(GENERIC, "http://u53r:p4ss@h:4318")]);
            assert!(!w.contains("u53r") && !w.contains("p4ss"), "{w}");
            for bad in ["ftp://x", "http://", "host:4318", "http://h:99999", "http://h x/p"] {
                t_off_one_warning(&[(T_ENDPOINT, bad)]);
            }
            // The metrics wording is unchanged by the shared parser.
            let w = assert_off_one_warning(&[(METRICS, "https://h:4318")]);
            assert!(w.contains("native metrics export disabled"), "{w}");
        }

        #[test]
        fn resource_attributes_follow_the_metrics_rules() {
            let cfg = t_cfg(&[
                BASE,
                (ATTRS, "team=a%20b,service.name=from-attrs"),
                ("OTEL_SERVICE_NAME", "from-env"),
            ]);
            assert_eq!(attr(&cfg.resource_attributes, "service.name"), Some("from-env"));
            assert_eq!(attr(&cfg.resource_attributes, "team"), Some("a b"));
            assert_eq!(attr(&cfg.resource_attributes, "telemetry.sdk.language"), Some("rust"));
            let keys: Vec<&String> = cfg.resource_attributes.iter().map(|(k, _)| k).collect();
            let mut sorted = keys.clone();
            sorted.sort();
            assert_eq!(keys, sorted);
        }

        #[test]
        fn no_warning_contains_a_secret_value() {
            let mut all: Vec<String> = Vec::new();
            for sampler in ["bogus-r3dact", "traceidratio"] {
                let (out, _) = t(&[
                    (GENERIC, "http://h:4318"),
                    (HEADERS, "Authorization=s3cret,bad key=s3cret,host=s3cret"),
                    (T_HEADERS, "y=s3cret\u{1},z=%E2%82%ACs3cret"),
                    (ATTRS, "tok=r3dact,noeq,bad key=r3dact,c=r3dact%0A"),
                    ("OTEL_EXPORTER_OTLP_PROTOCOL", "weird-r3dact"),
                    ("OTEL_EXPORTER_OTLP_TIMEOUT", "r3dact"),
                    (SAMPLER, sampler),
                    (SAMPLER_ARG, "r3dact"),
                    (DELAY, "r3dact"),
                ]);
                all.extend(out.warnings);
            }
            for url in [
                "http://u53r:p4ss@h:4318/p4th?qu3ry=1",
                "https://u53r:p4ss@h:4318/p4th?qu3ry=1",
                "ftp://u53r:p4ss@h:4318/p4th?qu3ry=1",
                "http://h:99999/p4th?qu3ry=1",
            ] {
                all.extend(t(&[(T_ENDPOINT, url)]).0.warnings);
            }
            assert!(all.len() >= 10, "{all:?}");
            for w in &all {
                for secret in ["s3cret", "r3dact", "u53r", "p4ss", "p4th", "qu3ry"] {
                    assert!(!w.contains(secret), "{w}");
                }
            }
        }

        #[test]
        fn hostile_values_never_panic() {
            let big = "a".repeat(1 << 20);
            let hostile = [
                big.as_str(),
                "\u{0}",
                "\u{65e5}\u{672c}\u{1f600}",
                "%",
                ",,,",
                "http://[",
                "1e999999999",
                "0.5\u{0}",
            ];
            for h in hostile {
                for var in [
                    SAMPLER,
                    SAMPLER_ARG,
                    DELAY,
                    "OTEL_TRACES_EXPORTER",
                    T_ENDPOINT,
                    T_HEADERS,
                    "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
                    "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
                ] {
                    let _ = t(&[BASE, (var, h)]);
                }
            }
        }
    }
}
