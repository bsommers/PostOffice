//! Registry snapshot and OTLP/HTTP JSON encoding.
//!
//! Mirrors `src/postoffice/otel/metrics_bridge.py` field for field: int64 values are decimal
//! strings, enums are integers, attributes are sorted by key, the output is compact.
//! `capture` only clones plain data (under the caller's lock); all formatting happens in
//! `encode_otlp_json`, after the lock has been released (D-05).

use std::collections::BTreeMap;

use crate::engine::{DurationHistogram, MetricsRegistry, DURATION_BUCKET_BOUNDS};
use crate::json::write_escaped_str;

/// `AGGREGATION_TEMPORALITY_CUMULATIVE`.
const CUMULATIVE: u8 = 2;
const SCOPE_NAME: &str = "postoffice";

/// Plain-data clone of the registry, taken under the state lock and encoded after the guard
/// is released (D-05).
#[derive(Clone, Debug, Default)]
pub struct MetricsSnapshot {
    pub start_unix_ns: u64,
    pub routing_duration: BTreeMap<String, DurationHistogram>,
    pub inflight: BTreeMap<String, i64>,
    pub messages_routed: BTreeMap<(String, String, String), u64>,
    pub routing_errors: BTreeMap<(String, String), u64>,
    pub dlq_messages: BTreeMap<(String, String, String), u64>,
    pub dlq_refused: BTreeMap<(String, String), u64>,
    pub ingress: BTreeMap<(String, String, String), u64>,
    pub sender_events: BTreeMap<(String, String), u64>,
    pub control_events: BTreeMap<String, u64>,
    /// Current `signal="traces"` drop count; `None` until the traces exporter has started.
    pub dropped_traces: Option<u64>,
}

impl MetricsSnapshot {
    /// Plain clones only: no formatting, no allocation beyond the clones.
    pub fn capture(reg: &MetricsRegistry) -> MetricsSnapshot {
        MetricsSnapshot {
            start_unix_ns: reg.created_unix_ns,
            routing_duration: reg.routing_duration.clone(),
            inflight: reg.inflight.clone(),
            messages_routed: reg.messages_routed.clone(),
            routing_errors: reg.routing_errors.clone(),
            dlq_messages: reg.dlq_messages.clone(),
            dlq_refused: reg.dlq_refused.clone(),
            ingress: reg.ingress.clone(),
            sender_events: reg.sender_events.clone(),
            control_events: reg.control_events.clone(),
            dropped_traces: reg
                .otel_dropped_traces
                .as_ref()
                .map(|c| c.load(std::sync::atomic::Ordering::Relaxed)),
        }
    }
}

/// One data point: attribute pairs plus a value.
type Point<'a> = (Vec<(&'a str, &'a str)>, f64);

/// Appends a JSON string value (with surrounding quotes, escaped).
fn push_string_value(out: &mut String, s: &str) {
    write_escaped_str(out, s);
}

/// Appends `[{"key":..,"value":{"stringValue":..}},..]` sorted by key.
fn push_attributes(out: &mut String, pairs: &[(&str, &str)]) {
    let mut sorted: Vec<&(&str, &str)> = pairs.iter().collect();
    super::sort_stable_by(&mut sorted, |a, b| a.0 > b.0);
    out.push('[');
    for (i, (k, v)) in sorted.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        push_string_value(out, k);
        out.push_str(",\"value\":{\"stringValue\":");
        push_string_value(out, v);
        out.push_str("}}");
    }
    out.push(']');
}

/// Appends a finite float as a JSON number (`{:?}` keeps a `.0`); returns false and appends
/// nothing when the value is not finite.
fn push_f64(out: &mut String, v: f64) -> bool {
    if !v.is_finite() {
        return false;
    }
    out.push_str(&format!("{v:?}"));
    true
}

/// Appends an int64 as a quoted decimal string.
fn push_u64_string(out: &mut String, v: u64) {
    out.push('"');
    out.push_str(&v.to_string());
    out.push('"');
}

/// A cumulative monotonic Sum metric, or `None` when no point has a finite value.
fn sum_metric(name: &str, points: &[Point<'_>], start_ns: u64, now_ns: u64) -> Option<String> {
    let finite: Vec<&Point<'_>> = points.iter().filter(|p| p.1.is_finite()).collect();
    if finite.is_empty() {
        return None;
    }
    let mut out = String::new();
    out.push_str("{\"name\":");
    push_string_value(&mut out, name);
    out.push_str(",\"sum\":{\"aggregationTemporality\":");
    out.push_str(&CUMULATIVE.to_string());
    out.push_str(",\"isMonotonic\":true,\"dataPoints\":[");
    for (i, (attrs, value)) in finite.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"attributes\":");
        push_attributes(&mut out, attrs);
        out.push_str(",\"startTimeUnixNano\":");
        push_u64_string(&mut out, start_ns);
        out.push_str(",\"timeUnixNano\":");
        push_u64_string(&mut out, now_ns);
        out.push_str(",\"asDouble\":");
        push_f64(&mut out, *value);
        out.push('}');
    }
    out.push_str("]}}");
    Some(out)
}

/// A Gauge metric (points carry no start time), or `None` when no point has a finite value.
fn gauge_metric(name: &str, points: &[Point<'_>], now_ns: u64) -> Option<String> {
    let finite: Vec<&Point<'_>> = points.iter().filter(|p| p.1.is_finite()).collect();
    if finite.is_empty() {
        return None;
    }
    let mut out = String::new();
    out.push_str("{\"name\":");
    push_string_value(&mut out, name);
    out.push_str(",\"gauge\":{\"dataPoints\":[");
    for (i, (attrs, value)) in finite.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"attributes\":");
        push_attributes(&mut out, attrs);
        out.push_str(",\"timeUnixNano\":");
        push_u64_string(&mut out, now_ns);
        out.push_str(",\"asDouble\":");
        push_f64(&mut out, *value);
        out.push('}');
    }
    out.push_str("]}}");
    Some(out)
}

/// A cumulative Histogram metric (one point per `source_broker`), or `None` when no point
/// has a finite sum. Counts are per bucket (not cumulative): 14 finite buckets plus the
/// overflow bucket `count - sum(finite)`.
fn histogram_metric(
    name: &str,
    hists: &BTreeMap<String, DurationHistogram>,
    start_ns: u64,
    now_ns: u64,
) -> Option<String> {
    let mut points: Vec<String> = Vec::new();
    for (sb, h) in hists {
        let mut p = String::new();
        p.push_str("{\"attributes\":");
        push_attributes(&mut p, &[("source_broker", sb.as_str())]);
        p.push_str(",\"startTimeUnixNano\":");
        push_u64_string(&mut p, start_ns);
        p.push_str(",\"timeUnixNano\":");
        push_u64_string(&mut p, now_ns);
        p.push_str(",\"count\":");
        push_u64_string(&mut p, h.count());
        p.push_str(",\"sum\":");
        if !push_f64(&mut p, h.sum()) {
            continue;
        }
        p.push_str(",\"bucketCounts\":[");
        let finite_total = h
            .bucket_counts()
            .iter()
            .fold(0u64, |acc, c| acc.saturating_add(*c));
        for c in h.bucket_counts() {
            push_u64_string(&mut p, *c);
            p.push(',');
        }
        push_u64_string(&mut p, h.count().saturating_sub(finite_total));
        p.push_str("],\"explicitBounds\":[");
        for (i, bound) in DURATION_BUCKET_BOUNDS.iter().enumerate() {
            if i > 0 {
                p.push(',');
            }
            push_f64(&mut p, *bound);
        }
        p.push_str("]}");
        points.push(p);
    }
    if points.is_empty() {
        return None;
    }
    let mut out = String::new();
    out.push_str("{\"name\":");
    push_string_value(&mut out, name);
    out.push_str(",\"histogram\":{\"aggregationTemporality\":");
    out.push_str(&CUMULATIVE.to_string());
    out.push_str(",\"dataPoints\":[");
    out.push_str(&points.join(","));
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
    let start_ns = snap.start_unix_ns.min(now_unix_ns);
    let mut metrics: Vec<String> = Vec::new();

    // Same order as `MetricsRegistry::render_prometheus`; the dropped family is last.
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
    metrics.extend(sum_metric(
        "postoffice_messages_routed_total",
        &routed,
        start_ns,
        now_unix_ns,
    ));

    let errors: Vec<Point<'_>> = snap
        .routing_errors
        .iter()
        .map(|((sb, err), n)| {
            (
                vec![("source_broker", sb.as_str()), ("error_type", err.as_str())],
                *n as f64,
            )
        })
        .collect();
    metrics.extend(sum_metric(
        "postoffice_routing_errors_total",
        &errors,
        start_ns,
        now_unix_ns,
    ));

    metrics.extend(histogram_metric(
        "postoffice_routing_duration_seconds",
        &snap.routing_duration,
        start_ns,
        now_unix_ns,
    ));

    let dlq: Vec<Point<'_>> = snap
        .dlq_messages
        .iter()
        .map(|((sb, db, dt), n)| {
            (
                vec![
                    ("source_broker", sb.as_str()),
                    ("dlq_broker", db.as_str()),
                    ("dlq_topic", dt.as_str()),
                ],
                *n as f64,
            )
        })
        .collect();
    metrics.extend(sum_metric(
        "postoffice_dlq_messages_total",
        &dlq,
        start_ns,
        now_unix_ns,
    ));

    let refused: Vec<Point<'_>> = snap
        .dlq_refused
        .iter()
        .map(|((sb, reason), n)| {
            (
                vec![("source_broker", sb.as_str()), ("reason", reason.as_str())],
                *n as f64,
            )
        })
        .collect();
    metrics.extend(sum_metric(
        "postoffice_dlq_refused_total",
        &refused,
        start_ns,
        now_unix_ns,
    ));

    let ingress: Vec<Point<'_>> = snap
        .ingress
        .iter()
        .map(|((sb, rule, act), n)| {
            (
                vec![
                    ("source_broker", sb.as_str()),
                    ("rule", rule.as_str()),
                    ("action", act.as_str()),
                ],
                *n as f64,
            )
        })
        .collect();
    metrics.extend(sum_metric(
        "postoffice_ingress_total",
        &ingress,
        start_ns,
        now_unix_ns,
    ));

    let senders: Vec<Point<'_>> = snap
        .sender_events
        .iter()
        .map(|((sb, cat), n)| {
            (
                vec![("source_broker", sb.as_str()), ("category", cat.as_str())],
                *n as f64,
            )
        })
        .collect();
    metrics.extend(sum_metric(
        "postoffice_sender_events_total",
        &senders,
        start_ns,
        now_unix_ns,
    ));

    let inflight: Vec<Point<'_>> = snap
        .inflight
        .iter()
        .map(|(sb, n)| (vec![("source_broker", sb.as_str())], (*n).max(0) as f64))
        .collect();
    metrics.extend(gauge_metric(
        "postoffice_inflight_messages",
        &inflight,
        now_unix_ns,
    ));

    let control: Vec<Point<'_>> = snap
        .control_events
        .iter()
        .map(|(res, n)| (vec![("result", res.as_str())], *n as f64))
        .collect();
    metrics.extend(sum_metric(
        "postoffice_control_events_total",
        &control,
        start_ns,
        now_unix_ns,
    ));

    let mut pts: Vec<Point<'_>> = Vec::new();
    if let Some(n) = dropped {
        pts.push((vec![("signal", "metrics")], n as f64));
    }
    if let Some(n) = snap.dropped_traces {
        pts.push((vec![("signal", "traces")], n as f64));
    }
    if !pts.is_empty() {
        metrics.extend(sum_metric(
            "postoffice_otel_dropped_total",
            &pts,
            start_ns,
            now_unix_ns,
        ));
    }

    if metrics.is_empty() {
        return None;
    }

    let mut res: Vec<(&str, &str)> = resource_attributes
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    super::sort_stable_by(&mut res, |a, b| a.0 > b.0);

    let mut out = String::new();
    out.push_str("{\"resourceMetrics\":[{\"resource\":{\"attributes\":");
    push_attributes(&mut out, &res);
    out.push_str("},\"scopeMetrics\":[{\"scope\":{\"name\":");
    push_string_value(&mut out, SCOPE_NAME);
    out.push_str("},\"metrics\":[");
    out.push_str(&metrics.join(","));
    out.push_str("]}]}]}");
    Some(out.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::{parse_json, JsonValue};

    fn res() -> Vec<(String, String)> {
        vec![
            ("service.name".to_string(), "postoffice".to_string()),
            ("telemetry.sdk.language".to_string(), "rust".to_string()),
        ]
    }

    fn registry() -> MetricsRegistry {
        MetricsRegistry::new(100_000)
    }

    /// Registry with every counter/gauge family populated (no histogram).
    fn populated() -> MetricsRegistry {
        let mut r = registry();
        r.record_routed("src", "dst", "success");
        r.record_routed("src", "dst", "success");
        r.record_error("src", "timeout");
        r.record_dlq("src", "kafka", "dead");
        r.record_dlq_refused("src", "budget");
        r.record_ingress("src", "rule1", "drop");
        r.record_sender_event("src", "malformed");
        r.inflight_begin("src");
        r.inflight_begin("src");
        r.inflight_end("src");
        r.record_control_event("applied");
        r
    }

    fn encode(r: &MetricsRegistry, now: u64, dropped: Option<u64>) -> Option<String> {
        let snap = MetricsSnapshot::capture(r);
        encode_otlp_json(&snap, &res(), now, dropped).map(|b| String::from_utf8(b).unwrap())
    }

    fn parse(text: &str) -> JsonValue {
        parse_json(text).unwrap_or_else(|e| panic!("invalid json ({e}): {text}"))
    }

    fn metric_list(root: &JsonValue) -> &[JsonValue] {
        root.get("resourceMetrics")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|rm| rm.get("scopeMetrics"))
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|sm| sm.get("metrics"))
            .and_then(|v| v.as_array())
            .expect("metrics array")
    }

    fn name_of(m: &JsonValue) -> &str {
        m.get("name").and_then(|v| v.as_str()).expect("name")
    }

    fn kind_of(m: &JsonValue) -> &'static str {
        for k in ["sum", "gauge", "histogram"] {
            if m.get(k).is_some() {
                return k;
            }
        }
        panic!("no kind in {m:?}");
    }

    fn points_of(m: &JsonValue) -> &[JsonValue] {
        m.get(kind_of(m))
            .and_then(|d| d.get("dataPoints"))
            .and_then(|v| v.as_array())
            .expect("dataPoints")
    }

    fn attr_keys(p: &JsonValue) -> Vec<String> {
        p.get("attributes")
            .and_then(|v| v.as_array())
            .expect("attributes")
            .iter()
            .map(|a| a.get("key").and_then(|k| k.as_str()).unwrap().to_string())
            .collect()
    }

    fn attr_value(p: &JsonValue, key: &str) -> Option<String> {
        p.get("attributes")
            .and_then(|v| v.as_array())?
            .iter()
            .find(|a| a.get("key").and_then(|k| k.as_str()) == Some(key))
            .and_then(|a| a.get("value"))
            .and_then(|v| v.get("stringValue"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    }

    fn find<'a>(root: &'a JsonValue, name: &str) -> Option<&'a JsonValue> {
        metric_list(root).iter().find(|m| name_of(m) == name)
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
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

    #[test]
    fn counter_gauge_families_have_parity_names_kinds_and_keys() {
        let r = populated();
        let text = encode(&r, u64::MAX / 2, Some(7)).unwrap();
        let root = parse(&text);
        let got: Vec<(String, &str, Vec<String>)> = metric_list(&root)
            .iter()
            .map(|m| {
                let mut keys = attr_keys(&points_of(m)[0]);
                keys.sort();
                (name_of(m).to_string(), kind_of(m), keys)
            })
            .collect();
        let want: Vec<(String, &str, Vec<String>)> = vec![
            ("postoffice_messages_routed_total", "sum", s(&["source_broker", "status", "target_broker"])),
            ("postoffice_routing_errors_total", "sum", s(&["error_type", "source_broker"])),
            ("postoffice_dlq_messages_total", "sum", s(&["dlq_broker", "dlq_topic", "source_broker"])),
            ("postoffice_dlq_refused_total", "sum", s(&["reason", "source_broker"])),
            ("postoffice_ingress_total", "sum", s(&["action", "rule", "source_broker"])),
            ("postoffice_sender_events_total", "sum", s(&["category", "source_broker"])),
            ("postoffice_inflight_messages", "gauge", s(&["source_broker"])),
            ("postoffice_control_events_total", "sum", s(&["result"])),
            ("postoffice_otel_dropped_total", "sum", s(&["signal"])),
        ]
        .into_iter()
        .map(|(n, k, a)| (n.to_string(), k, a))
        .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn attributes_are_emitted_sorted_by_key() {
        let r = populated();
        let root = parse(&encode(&r, 1_000, None).unwrap());
        for m in metric_list(&root) {
            for p in points_of(m) {
                let keys = attr_keys(p);
                let mut sorted = keys.clone();
                sorted.sort();
                assert_eq!(keys, sorted, "unsorted attrs in {}", name_of(m));
            }
        }
    }

    #[test]
    fn counters_are_floats_and_int64_fields_are_strings() {
        let mut r = populated();
        r.created_unix_ns = 5;
        let text = encode(&r, 900, None).unwrap();
        let root = parse(&text);
        let routed = find(&root, "postoffice_messages_routed_total").unwrap();
        let p = &points_of(routed)[0];
        assert_eq!(p.get("asDouble").and_then(|v| v.as_f64()), Some(2.0));
        assert_eq!(p.get("startTimeUnixNano").and_then(|v| v.as_str()), Some("5"));
        assert_eq!(p.get("timeUnixNano").and_then(|v| v.as_str()), Some("900"));
        assert!(text.contains("\"asDouble\":2.0"), "counter must be a float token");
        for m in metric_list(&root) {
            let temporality = m
                .get("sum")
                .and_then(|d| d.get("aggregationTemporality"))
                .and_then(|v| v.as_f64());
            if kind_of(m) == "sum" {
                assert_eq!(temporality, Some(2.0), "{}", name_of(m));
                assert_eq!(m.get("sum").and_then(|d| d.get("isMonotonic")).and_then(|v| v.as_bool()), Some(true));
            } else {
                assert!(temporality.is_none());
            }
        }
    }

    #[test]
    fn gauge_has_no_start_time_and_negative_is_zero() {
        let mut r = registry();
        r.inflight.insert("neg".to_string(), -3);
        r.inflight.insert("pos".to_string(), 4);
        let root = parse(&encode(&r, 77, None).unwrap());
        let g = find(&root, "postoffice_inflight_messages").unwrap();
        assert_eq!(kind_of(g), "gauge");
        let pts = points_of(g);
        assert_eq!(pts.len(), 2);
        for p in pts {
            assert!(p.get("startTimeUnixNano").is_none());
            assert_eq!(p.get("timeUnixNano").and_then(|v| v.as_str()), Some("77"));
        }
        let by = |name: &str| {
            pts.iter()
                .find(|p| attr_value(p, "source_broker").as_deref() == Some(name))
                .and_then(|p| p.get("asDouble"))
                .and_then(|v| v.as_f64())
        };
        assert_eq!(by("neg"), Some(0.0));
        assert_eq!(by("pos"), Some(4.0));
        assert!(g.get("gauge").and_then(|d| d.get("aggregationTemporality")).is_none());
    }

    #[test]
    fn start_never_exceeds_time_even_with_clock_skew() {
        let mut r = populated();
        r.created_unix_ns = 5_000;
        let root = parse(&encode(&r, 1_000, Some(1)).unwrap());
        for m in metric_list(&root) {
            if kind_of(m) == "gauge" {
                continue;
            }
            for p in points_of(m) {
                let st: u64 = p.get("startTimeUnixNano").and_then(|v| v.as_str()).unwrap().parse().unwrap();
                let t: u64 = p.get("timeUnixNano").and_then(|v| v.as_str()).unwrap().parse().unwrap();
                assert!(st <= t, "{} start {st} > time {t}", name_of(m));
            }
        }
    }

    #[test]
    fn dropped_value_is_a_sum_with_signal_attribute() {
        let r = populated();
        let root = parse(&encode(&r, 1_000, Some(7)).unwrap());
        let d = find(&root, "postoffice_otel_dropped_total").expect("dropped family");
        assert_eq!(kind_of(d), "sum");
        let p = &points_of(d)[0];
        assert_eq!(attr_value(p, "signal").as_deref(), Some("metrics"));
        assert_eq!(p.get("asDouble").and_then(|v| v.as_f64()), Some(7.0));
        let none = parse(&encode(&r, 1_000, None).unwrap());
        assert!(find(&none, "postoffice_otel_dropped_total").is_none());
    }

    #[test]
    fn traces_data_point_exists_only_when_the_traces_counter_exists_and_matches_it() {
        let mut r = populated();
        // No traces counter: one point, signal=metrics, exactly as before.
        let root = parse(&encode(&r, 1_000, Some(7)).unwrap());
        let d = find(&root, "postoffice_otel_dropped_total").expect("family");
        assert_eq!(points_of(d).len(), 1);

        let c = r.ensure_otel_dropped_traces();
        c.fetch_add(5, std::sync::atomic::Ordering::Relaxed);
        let root = parse(&encode(&r, 1_000, Some(7)).unwrap());
        let d = find(&root, "postoffice_otel_dropped_total").expect("family");
        let pts = points_of(d);
        assert_eq!(pts.len(), 2);
        assert_eq!(attr_value(&pts[0], "signal").as_deref(), Some("metrics"));
        assert_eq!(pts[0].get("asDouble").and_then(|v| v.as_f64()), Some(7.0));
        assert_eq!(attr_value(&pts[1], "signal").as_deref(), Some("traces"));
        assert_eq!(pts[1].get("asDouble").and_then(|v| v.as_f64()), Some(5.0));
        // Only one metric family carries the two points.
        let count = metric_list(&root)
            .iter()
            .filter(|m| name_of(m) == "postoffice_otel_dropped_total")
            .count();
        assert_eq!(count, 1);
    }

    #[test]
    fn a_traces_only_counter_still_yields_the_traces_point() {
        let mut r = registry();
        r.ensure_otel_dropped_traces();
        let root = parse(&encode(&r, 10, None).unwrap());
        let ms = metric_list(&root);
        assert_eq!(ms.len(), 1);
        assert_eq!(attr_value(&points_of(&ms[0])[0], "signal").as_deref(), Some("traces"));
    }

    #[test]
    fn empty_registry_only_yields_payload_when_dropped_is_supplied() {
        let r = registry();
        assert!(encode(&r, 10, None).is_none());
        let root = parse(&encode(&r, 10, Some(0)).unwrap());
        let ms = metric_list(&root);
        assert_eq!(ms.len(), 1);
        assert_eq!(name_of(&ms[0]), "postoffice_otel_dropped_total");
        assert_eq!(points_of(&ms[0])[0].get("asDouble").and_then(|v| v.as_f64()), Some(0.0));
    }

    #[test]
    fn resource_attributes_sorted_scope_named_and_empty_metrics_omitted() {
        let mut r = registry();
        r.record_routed("a", "b", "success");
        let snap = MetricsSnapshot::capture(&r);
        let unsorted = vec![
            ("z.key".to_string(), "1".to_string()),
            ("a.key".to_string(), "2".to_string()),
        ];
        let text = String::from_utf8(encode_otlp_json(&snap, &unsorted, 10, None).unwrap()).unwrap();
        let root = parse(&text);
        let rm = &root.get("resourceMetrics").and_then(|v| v.as_array()).unwrap()[0];
        let rk: Vec<String> = rm
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .map(|a| a.get("key").and_then(|k| k.as_str()).unwrap().to_string())
            .collect();
        assert_eq!(rk, s(&["a.key", "z.key"]));
        let scope = rm
            .get("scopeMetrics")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|sm| sm.get("scope"))
            .and_then(|sc| sc.get("name"))
            .and_then(|n| n.as_str());
        assert_eq!(scope, Some("postoffice"));
        let ms = metric_list(&root);
        assert_eq!(ms.len(), 1, "empty families must be omitted");
        assert_eq!(name_of(&ms[0]), "postoffice_messages_routed_total");
    }

    #[test]
    fn hostile_label_text_round_trips() {
        let nasty = "q\"b\\n\nl\r\t\u{1}\u{1f}end \u{e9}\u{4e2d}\u{1f600}";
        let mut r = registry();
        r.record_routed(nasty, nasty, nasty);
        r.record_ingress(nasty, nasty, nasty);
        let root = parse(&encode(&r, 10, None).unwrap());
        let routed = find(&root, "postoffice_messages_routed_total").unwrap();
        let p = &points_of(routed)[0];
        for k in ["source_broker", "target_broker", "status"] {
            assert_eq!(attr_value(p, k).as_deref(), Some(nasty), "{k}");
        }
        let ing = find(&root, "postoffice_ingress_total").unwrap();
        assert_eq!(attr_value(&points_of(ing)[0], "rule").as_deref(), Some(nasty));
    }

    #[test]
    fn encoding_same_snapshot_twice_is_byte_identical() {
        let r = populated();
        let snap = MetricsSnapshot::capture(&r);
        let a = encode_otlp_json(&snap, &res(), 123, Some(2)).unwrap();
        let b = encode_otlp_json(&snap, &res(), 123, Some(2)).unwrap();
        assert_eq!(a, b);
    }

    fn full() -> MetricsRegistry {
        let mut r = populated();
        r.observe_duration("src", 0.001);
        r.observe_duration("src", 0.2);
        r.observe_duration("src", 20.0);
        r
    }

    #[test]
    fn histogram_point_has_count_sum_bounds_and_15_string_buckets() {
        let r = full();
        let root = parse(&encode(&r, 5_000, None).unwrap());
        let h = find(&root, "postoffice_routing_duration_seconds").expect("histogram");
        assert_eq!(kind_of(h), "histogram");
        assert!(h.get("histogram").and_then(|d| d.get("isMonotonic")).is_none());
        assert_eq!(
            h.get("histogram")
                .and_then(|d| d.get("aggregationTemporality"))
                .and_then(|v| v.as_f64()),
            Some(2.0)
        );
        let pts = points_of(h);
        assert_eq!(pts.len(), 1);
        let p = &pts[0];
        assert_eq!(attr_keys(p), s(&["source_broker"]));
        assert_eq!(p.get("count").and_then(|v| v.as_str()), Some("3"));
        let sum = p.get("sum").and_then(|v| v.as_f64()).unwrap();
        assert!((sum - 20.201).abs() < 1e-9, "sum {sum}");
        assert!(p.get("startTimeUnixNano").and_then(|v| v.as_str()).is_some());
        assert!(p.get("timeUnixNano").and_then(|v| v.as_str()).is_some());
        let bounds: Vec<f64> = p
            .get("explicitBounds")
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .map(|b| b.as_f64().unwrap())
            .collect();
        assert_eq!(bounds, crate::engine::DURATION_BUCKET_BOUNDS.to_vec());
        let counts: Vec<String> = p
            .get("bucketCounts")
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .map(|c| c.as_str().expect("bucket count must be a string").to_string())
            .collect();
        assert_eq!(counts.len(), 15);
        assert_eq!(counts[0], "1");
        let idx_025 = bounds.iter().position(|b| *b == 0.25).unwrap();
        assert_eq!(counts[idx_025], "1");
        assert_eq!(counts[14], "1");
        let total: u64 = counts.iter().map(|c| c.parse::<u64>().unwrap()).sum();
        assert_eq!(total, 3);
    }

    #[test]
    fn registry_without_histograms_omits_the_metric() {
        let r = populated();
        let root = parse(&encode(&r, 5_000, None).unwrap());
        assert!(find(&root, "postoffice_routing_duration_seconds").is_none());
    }

    #[test]
    fn golden_family_table_matches_parity_exactly() {
        let r = full();
        let root = parse(&encode(&r, 9_000, Some(3)).unwrap());
        let got: Vec<(String, &str, Vec<String>)> = metric_list(&root)
            .iter()
            .map(|m| {
                let mut keys = attr_keys(&points_of(m)[0]);
                keys.sort();
                (name_of(m).to_string(), kind_of(m), keys)
            })
            .collect();
        let want: Vec<(String, &str, Vec<String>)> = vec![
            ("postoffice_messages_routed_total", "sum", s(&["source_broker", "status", "target_broker"])),
            ("postoffice_routing_errors_total", "sum", s(&["error_type", "source_broker"])),
            ("postoffice_routing_duration_seconds", "histogram", s(&["source_broker"])),
            ("postoffice_dlq_messages_total", "sum", s(&["dlq_broker", "dlq_topic", "source_broker"])),
            ("postoffice_dlq_refused_total", "sum", s(&["reason", "source_broker"])),
            ("postoffice_ingress_total", "sum", s(&["action", "rule", "source_broker"])),
            ("postoffice_sender_events_total", "sum", s(&["category", "source_broker"])),
            ("postoffice_inflight_messages", "gauge", s(&["source_broker"])),
            ("postoffice_control_events_total", "sum", s(&["result"])),
            ("postoffice_otel_dropped_total", "sum", s(&["signal"])),
        ]
        .into_iter()
        .map(|(n, k, a)| (n.to_string(), k, a))
        .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn randomized_hostile_labels_always_produce_valid_json() {
        let alphabet: Vec<char> = "ab\"\\\n\r\t\u{0}\u{1}\u{1f}\u{7f}\u{e9}\u{4e2d}\u{1f600}{}[],: /"
            .chars()
            .collect();
        let mut state: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        for _ in 0..200 {
            let mut word = || {
                let n = 1 + next() % 12;
                (0..n).map(|_| alphabet[next() % alphabet.len()]).collect::<String>()
            };
            let (a, b, c, d) = (word(), word(), word(), word());
            let mut r = registry();
            r.record_routed(&a, &b, &c);
            r.record_error(&a, &d);
            r.record_dlq(&a, &b, &c);
            r.record_dlq_refused(&a, &d);
            r.record_ingress(&a, &c, &d);
            r.record_sender_event(&a, &b);
            r.record_control_event(&d);
            r.inflight_begin(&a);
            r.observe_duration(&a, 0.3);
            let text = encode(&r, 42, Some(1)).unwrap();
            let root = parse(&text);
            let routed = find(&root, "postoffice_messages_routed_total").unwrap();
            assert_eq!(attr_value(&points_of(routed)[0], "source_broker").as_deref(), Some(a.as_str()));
            let hist = find(&root, "postoffice_routing_duration_seconds").unwrap();
            assert_eq!(attr_value(&points_of(hist)[0], "source_broker").as_deref(), Some(a.as_str()));
        }
    }
}
