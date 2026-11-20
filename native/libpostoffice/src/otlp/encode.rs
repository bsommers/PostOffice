//! Registry snapshot and OTLP/HTTP JSON encoding (counter path; plan 11-04 completes the rest).
//!
//! Mirrors `src/postoffice/otel/metrics_bridge.py` field for field: int64 values are decimal
//! strings, enums are integers, attributes are sorted by key, the output is compact.

use std::collections::BTreeMap;

use crate::engine::MetricsRegistry;
use crate::json::write_escaped_str;

/// `AGGREGATION_TEMPORALITY_CUMULATIVE`.
const CUMULATIVE: u8 = 2;
const SCOPE_NAME: &str = "postoffice";

/// Plain-data clone of the registry, taken under the state lock and encoded after the guard
/// is released (D-05).
#[derive(Clone, Debug, Default)]
pub struct MetricsSnapshot {
    pub start_unix_ns: u64,
    pub messages_routed: BTreeMap<(String, String, String), u64>,
}

impl MetricsSnapshot {
    pub fn capture(reg: &MetricsRegistry) -> MetricsSnapshot {
        MetricsSnapshot {
            start_unix_ns: reg.created_unix_ns,
            messages_routed: reg.messages_routed.clone(),
        }
    }
}

/// One data point: attribute pairs plus a value.
type Point<'a> = (Vec<(&'a str, &'a str)>, f64);

fn write_attrs(out: &mut String, pairs: &[(&str, &str)]) {
    let mut sorted: Vec<&(&str, &str)> = pairs.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    out.push('[');
    for (i, (k, v)) in sorted.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        write_escaped_str(out, k);
        out.push_str(",\"value\":{\"stringValue\":");
        write_escaped_str(out, v);
        out.push_str("}}");
    }
    out.push(']');
}

/// A cumulative monotonic Sum metric, or `None` when no point has a finite value.
fn sum_metric(name: &str, points: &[Point<'_>], start_ns: u64, now_ns: u64) -> Option<String> {
    let finite: Vec<&Point<'_>> = points.iter().filter(|p| p.1.is_finite()).collect();
    if finite.is_empty() {
        return None;
    }
    let mut out = String::new();
    out.push_str("{\"name\":");
    write_escaped_str(&mut out, name);
    out.push_str(",\"sum\":{\"aggregationTemporality\":");
    out.push_str(&CUMULATIVE.to_string());
    out.push_str(",\"isMonotonic\":true,\"dataPoints\":[");
    for (i, (attrs, value)) in finite.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"attributes\":");
        write_attrs(&mut out, attrs);
        out.push_str(&format!(
            ",\"startTimeUnixNano\":\"{start_ns}\",\"timeUnixNano\":\"{now_ns}\",\"asDouble\":{value:?}}}"
        ));
    }
    out.push_str("]}}");
    Some(out)
}

/// Encodes an `ExportMetricsServiceRequest` as compact UTF-8 JSON; `None` when there is
/// nothing to send. Never panics.
pub fn encode_otlp_json(
    snap: &MetricsSnapshot,
    resource_attributes: &[(String, String)],
    now_unix_ns: u64,
    dropped: Option<u64>,
) -> Option<Vec<u8>> {
    // `dropped` is emitted by plan 11-04.
    let _ = dropped;
    let start_ns = snap.start_unix_ns.min(now_unix_ns);

    let mut metrics: Vec<String> = Vec::new();
    let routed: Vec<Point<'_>> = snap
        .messages_routed
        .iter()
        .map(|((sb, tb, st), n)| {
            (
                vec![
                    ("source_broker", sb.as_str()),
                    ("target_broker", tb.as_str()),
                    ("status", st.as_str()),
                ],
                *n as f64,
            )
        })
        .collect();
    if let Some(m) = sum_metric("postoffice_messages_routed_total", &routed, start_ns, now_unix_ns)
    {
        metrics.push(m);
    }
    if metrics.is_empty() {
        return None;
    }

    let mut res: Vec<(&str, &str)> = resource_attributes
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    res.sort_by(|a, b| a.0.cmp(b.0));

    let mut out = String::new();
    out.push_str("{\"resourceMetrics\":[{\"resource\":{\"attributes\":");
    write_attrs(&mut out, &res);
    out.push_str("},\"scopeMetrics\":[{\"scope\":{\"name\":");
    write_escaped_str(&mut out, SCOPE_NAME);
    out.push_str("},\"metrics\":[");
    out.push_str(&metrics.join(","));
    out.push_str("]}]}]}");
    Some(out.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::parse_json;

    fn res() -> Vec<(String, String)> {
        vec![
            ("service.name".to_string(), "postoffice".to_string()),
            ("telemetry.sdk.language".to_string(), "rust".to_string()),
        ]
    }

    #[test]
    fn empty_snapshot_encodes_nothing() {
        let snap = MetricsSnapshot::default();
        assert!(encode_otlp_json(&snap, &res(), 10, None).is_none());
    }

    #[test]
    fn routed_counter_is_valid_json_with_string_int64_and_sorted_attrs() {
        let mut snap = MetricsSnapshot::default();
        snap.start_unix_ns = 50; // later than now: must be clamped
        snap.messages_routed
            .insert(("a\"b".into(), "t".into(), "success".into()), 3);
        let body = encode_otlp_json(&snap, &res(), 20, None).expect("payload");
        let text = String::from_utf8(body).unwrap();
        assert!(parse_json(&text).is_ok(), "invalid json: {text}");
        assert!(text.contains("\"startTimeUnixNano\":\"20\""));
        assert!(text.contains("\"timeUnixNano\":\"20\""));
        assert!(text.contains("\"aggregationTemporality\":2"));
        assert!(text.contains("\"isMonotonic\":true"));
        assert!(text.contains("\"asDouble\":3.0"));
        let src = text.find("source_broker").unwrap();
        let status = text.find("\"status\"").unwrap();
        let tgt = text.find("target_broker").unwrap();
        assert!(src < status && status < tgt);
        assert!(text.contains("a\\\"b"));
    }
}
