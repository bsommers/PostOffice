//! Plan 12-09: byte-exact pins of the payload builders that the size trims rewrite
//! (`render_prometheus`, `encode_otlp_json`). The goldens in `golden/` were captured from the
//! code before any trim and must pass unchanged after every later commit.

use super::*;
use crate::otlp::encode::{encode_otlp_json, MetricsSnapshot};

const NASTY: &str = "q\"b\\n\nl\r\t\u{1}\u{1f}end \u{e9}\u{4e2d}\u{1f600}";

/// Every family populated, two label sets per family, hostile text in label values.
fn populated() -> MetricsRegistry {
    let mut r = MetricsRegistry::new(100_000);
    r.created_unix_ns = 1_700_000_000_000_000_000;
    r.record_routed("src", "dst", "success");
    r.record_routed("src", "dst", "success");
    r.record_routed("src", "dst2", "failed");
    r.record_routed(NASTY, NASTY, NASTY);
    r.record_error("src", "timeout");
    r.record_error(NASTY, NASTY);
    r.record_dlq("src", "kafka", "dead");
    r.record_dlq(NASTY, NASTY, NASTY);
    r.record_dlq_refused("src", "budget");
    r.record_dlq_refused(NASTY, NASTY);
    r.record_ingress("src", "rule1", "drop");
    r.record_ingress(NASTY, NASTY, NASTY);
    r.record_sender_event("src", "malformed");
    r.record_sender_event(NASTY, NASTY);
    r.inflight_begin("src");
    r.inflight_begin("src");
    r.inflight_end("src");
    r.inflight.insert("neg".to_string(), -3);
    r.inflight.insert(NASTY.to_string(), 4);
    r.record_control_event("applied");
    r.record_control_event(NASTY);
    for v in [0.001, 0.2, 20.0, 0.005, 10.0, 0.0625, f64::NAN, -1.0] {
        r.observe_duration("src", v);
    }
    r.observe_duration(NASTY, 0.3);
    r
}

fn with_dropped(
    mut r: MetricsRegistry,
    metrics: Option<u64>,
    traces: Option<u64>,
) -> MetricsRegistry {
    if let Some(n) = metrics {
        r.ensure_otel_dropped().fetch_add(n, Ordering::Relaxed);
    }
    if let Some(n) = traces {
        r.ensure_otel_dropped_traces().fetch_add(n, Ordering::Relaxed);
    }
    r
}

fn res() -> Vec<(String, String)> {
    vec![
        ("service.name".to_string(), "postoffice".to_string()),
        ("a.key".to_string(), NASTY.to_string()),
        ("telemetry.sdk.language".to_string(), "rust".to_string()),
    ]
}

fn otlp(r: &MetricsRegistry, now: u64, dropped: Option<u64>) -> String {
    let snap = MetricsSnapshot::capture(r);
    String::from_utf8(encode_otlp_json(&snap, &res(), now, dropped).unwrap()).unwrap()
}

#[test]
fn prometheus_text_is_pinned_without_dropped_family() {
    assert_eq!(
        populated().render_prometheus(),
        include_str!("golden/prometheus_no_dropped.txt")
    );
}

#[test]
fn prometheus_text_is_pinned_with_both_dropped_signals() {
    let r = with_dropped(populated(), Some(7), Some(5));
    assert_eq!(
        r.render_prometheus(),
        include_str!("golden/prometheus_dropped_both.txt")
    );
}

#[test]
fn prometheus_text_is_pinned_with_metrics_only_and_traces_only() {
    let m = with_dropped(MetricsRegistry::new(10), Some(2), None);
    assert_eq!(
        m.render_prometheus(),
        include_str!("golden/prometheus_dropped_metrics.txt")
    );
    let t = with_dropped(MetricsRegistry::new(10), None, Some(3));
    assert_eq!(
        t.render_prometheus(),
        include_str!("golden/prometheus_dropped_traces.txt")
    );
}

#[test]
fn prometheus_text_of_an_empty_registry_is_pinned() {
    assert_eq!(
        MetricsRegistry::new(10).render_prometheus(),
        include_str!("golden/prometheus_empty.txt")
    );
}

#[test]
fn otlp_metrics_json_is_pinned_with_both_dropped_signals() {
    let r = with_dropped(populated(), None, Some(5));
    assert_eq!(
        otlp(&r, 1_700_000_005_000_000_000, Some(7)),
        include_str!("golden/otlp_metrics_full.json")
    );
}

#[test]
fn otlp_metrics_json_is_pinned_without_dropped_and_with_clamped_start() {
    let r = populated();
    assert_eq!(
        otlp(&r, 1_000, None),
        include_str!("golden/otlp_metrics_no_dropped.json")
    );
}

#[test]
fn otlp_metrics_json_is_pinned_for_dropped_only() {
    let r = MetricsRegistry::new(10);
    assert_eq!(
        otlp(&r, 10, Some(0)),
        include_str!("golden/otlp_metrics_dropped_only.json")
    );
}
