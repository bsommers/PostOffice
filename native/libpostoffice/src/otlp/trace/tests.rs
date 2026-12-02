//! Tests for the native tracing core: shared W3C vectors, hostile input, the sampler, the ID
//! generator, the bounded recorder and the per-message builder.

use super::*;
use crate::json::{parse_json, JsonValue};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const VECTORS: &str = include_str!("../../../../../tests/data/w3c_trace_vectors.json");

const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const TRACE_HEX: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_HEX: &str = "00f067aa0ba902b7";

fn vectors() -> JsonValue {
    parse_json(VECTORS).expect("vector file parses")
}

fn rows(root: &JsonValue, key: &str) -> Vec<JsonValue> {
    root.get(key)
        .and_then(|v| v.as_array())
        .expect("array")
        .to_vec()
}

fn text(row: &JsonValue, key: &str) -> String {
    row.get(key)
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| panic!("missing {key}"))
        .to_string()
}

fn rec_with(ratio: f64, ring: usize, open: usize) -> (Arc<TraceRecorder>, Arc<AtomicU64>) {
    let dropped = Arc::new(AtomicU64::new(0));
    (
        TraceRecorder::with_caps(ratio, Arc::clone(&dropped), ring, open),
        dropped,
    )
}

fn rec() -> (Arc<TraceRecorder>, Arc<AtomicU64>) {
    rec_with(1.0, 64, 64)
}

fn begin(r: &Arc<TraceRecorder>, tp: Option<&str>, ts: Option<&str>) -> MessageTrace {
    r.begin_message("src", "mqtt", "a/b", 7, tp, ts)
}

fn names(spans: &[SpanData]) -> Vec<&'static str> {
    spans.iter().map(|s| s.name).collect()
}

fn find<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("no span {name}"))
}

// ---------------------------------------------------------------- shared vectors

#[test]
fn traceparent_matches_the_shared_vector_table() {
    let root = vectors();
    let table = rows(&root, "traceparent");
    assert!(table.len() >= 20);
    for row in table {
        let name = text(&row, "name");
        let header = text(&row, "header");
        let valid = row.get("valid").and_then(|v| v.as_bool()).unwrap();
        let got = parse_traceparent(&header);
        assert_eq!(got.is_some(), valid, "{name}");
        if valid {
            let got = got.unwrap();
            assert_eq!(hex_string(&got.trace_id), text(&row, "trace_id"), "{name}");
            assert_eq!(hex_string(&got.parent_id), text(&row, "parent_id"), "{name}");
            let sampled = row.get("sampled").and_then(|v| v.as_bool()).unwrap();
            assert_eq!(got.sampled, sampled, "{name}");
        }
    }
}

#[test]
fn tracestate_matches_the_shared_vector_table() {
    let root = vectors();
    let table = rows(&root, "tracestate");
    assert!(table.len() >= 14);
    for row in table {
        let name = text(&row, "name");
        let value = text(&row, "value");
        let valid = row.get("valid").and_then(|v| v.as_bool()).unwrap();
        assert_eq!(valid_tracestate(&value), valid, "{name}");
    }
}

#[test]
fn sampler_matches_the_shared_vector_table() {
    let root = vectors();
    let table = rows(&root, "sampler");
    assert!(table.len() >= 9);
    for row in table {
        let name = text(&row, "name");
        let id = text(&row, "trace_id");
        let ratio = row.get("ratio").and_then(|v| v.as_f64()).unwrap();
        let want = row.get("sampled").and_then(|v| v.as_bool()).unwrap();
        let bytes = parse_traceparent(&format!("00-{id}-{PARENT_HEX}-01"))
            .map(|p| p.trace_id)
            .unwrap_or_else(|| {
                // An all-zero id is not a valid traceparent; build the bytes directly.
                let mut b = [0u8; 16];
                for (i, slot) in b.iter_mut().enumerate() {
                    *slot = u8::from_str_radix(&id[i * 2..i * 2 + 2], 16).unwrap();
                }
                b
            });
        assert_eq!(
            sampled_by_ratio(&bytes, sampler_threshold(ratio)),
            want,
            "{name}"
        );
    }
}

// ---------------------------------------------------------------- hostile input

#[test]
fn oversize_and_hostile_traceparents_are_invalid_without_panicking() {
    assert!(parse_traceparent(&"a".repeat(1 << 20)).is_none());
    let mut v = String::from("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-");
    v.push_str(&"x".repeat(512 - v.len()));
    assert_eq!(v.len(), 512);
    assert!(parse_traceparent(&v).is_some(), "512 characters is the largest valid size");
    v.push('x');
    assert_eq!(v.len(), 513);
    assert!(parse_traceparent(&v).is_none());
    let nul = "00-4bf92f3577b34da6a3ce929d0e0e47\u{0}6-00f067aa0ba902b7-01";
    assert!(parse_traceparent(nul).is_none());
    assert!(parse_traceparent("\u{0}").is_none());
    // 55 bytes made of multi-byte characters: slicing by byte must never panic.
    let multi = "\u{65e5}".repeat(18) + "x";
    assert!(parse_traceparent(&multi).is_none());
    let mixed = "00-4bf92f3577b34da6a3ce929d0e0e47\u{e9}-00f067aa0ba902b7-0";
    assert!(parse_traceparent(mixed).is_none());
    assert!(parse_traceparent("\u{1f600}".repeat(20).as_str()).is_none());
}

#[test]
fn tracestate_member_and_length_caps_are_exact() {
    let members = |n: usize| (0..n).map(|i| format!("k{i}=v")).collect::<Vec<_>>().join(",");
    assert!(valid_tracestate(&members(32)));
    assert!(!valid_tracestate(&members(33)));
    let at = |len: usize| {
        // key "a" plus a value that makes the whole string exactly `len` characters.
        format!("a={}", "v".repeat(len - 2))
    };
    // A single value is capped at 256 characters, so build the 512-character case from members.
    let m = |value_len: usize, name: char| format!("{name}={}", "v".repeat(value_len));
    let s512 = format!("{},{}", m(254, 'a'), m(253, 'b'));
    assert_eq!(s512.len(), 512);
    assert!(valid_tracestate(&s512));
    let s513 = format!("{},{}", m(254, 'a'), m(254, 'b'));
    assert_eq!(s513.len(), 513);
    assert!(!valid_tracestate(&s513));
    assert!(valid_tracestate(&at(258)), "value of exactly 256 characters is valid");
    assert!(!valid_tracestate(&at(259)), "value of 257 characters is invalid");
}

#[test]
fn tracestate_key_limits_follow_the_contract() {
    let ok = format!("{}@{}=v", "a".repeat(241), "b".repeat(14));
    assert!(valid_tracestate(&ok));
    assert!(!valid_tracestate(&format!("{}@{}=v", "a".repeat(242), "b".repeat(14))));
    assert!(!valid_tracestate(&format!("{}@{}=v", "a".repeat(241), "b".repeat(15))));
    assert!(valid_tracestate(&format!("{}=v", "a".repeat(256))));
    assert!(!valid_tracestate(&format!("{}=v", "a".repeat(257))));
    assert!(!valid_tracestate("a@b@c=v"), "at most one @");
    assert!(!valid_tracestate("@b=v"));
    assert!(!valid_tracestate("a@=v"));
    assert!(!valid_tracestate("-a=v"), "must start with a letter or digit");
    assert!(valid_tracestate("1a_-*/=v"));
    assert!(!valid_tracestate("a.b=v"));
    assert!(valid_tracestate("a=v "), "trailing whitespace belongs to the member separator");
}

#[test]
fn tracestate_value_rules() {
    assert!(valid_tracestate("a=b c"), "interior space is printable ASCII");
    assert!(!valid_tracestate("a=b\tc"), "tab inside a value is a control character");
    assert!(valid_tracestate("a=1 ,\tb=2"), "optional whitespace around members");
    assert!(!valid_tracestate("a=\u{7f}"));
    assert!(valid_tracestate("a=~"));
}

#[test]
fn hostile_tracestate_never_panics_or_allocates_per_member() {
    let many = (0..10_000).map(|i| format!("k{i}=v")).collect::<Vec<_>>().join(",");
    assert!(!valid_tracestate(&many));
    assert!(!valid_tracestate(&"a".repeat(1 << 20)));
    assert!(!valid_tracestate(&"=".repeat(600)));
    assert!(!valid_tracestate(&",".repeat(600)));
    assert!(!valid_tracestate("\u{0}"));
    assert!(!valid_tracestate("\u{65e5}\u{672c}=\u{8a9e}"));
    assert!(!valid_tracestate("a=\u{1f600}"));
    assert!(!valid_tracestate(" "));
    assert!(!valid_tracestate(","));
}

#[test]
fn format_traceparent_round_trips_and_sets_the_flag() {
    let tp = parse_traceparent(TP).unwrap();
    let span = [1u8, 2, 3, 4, 5, 6, 7, 8];
    let s = format_traceparent(&tp.trace_id, &span, true);
    assert_eq!(s, format!("00-{TRACE_HEX}-0102030405060708-01"));
    assert!(s.ends_with("-01"));
    let u = format_traceparent(&tp.trace_id, &span, false);
    assert!(u.ends_with("-00") && u.len() == 55);
    let back = parse_traceparent(&s).unwrap();
    assert_eq!(back.trace_id, tp.trace_id);
    assert_eq!(back.parent_id, span);
}

#[test]
fn sampler_threshold_handles_degenerate_ratios() {
    assert_eq!(sampler_threshold(0.0), 0);
    assert_eq!(sampler_threshold(1.0), 1u64 << 56);
    assert_eq!(sampler_threshold(0.5), 1u64 << 55);
    assert_eq!(sampler_threshold(-1.0), 0);
    assert_eq!(sampler_threshold(f64::NAN), 0);
    assert_eq!(sampler_threshold(2.0), 1u64 << 56);
    assert_eq!(sampler_threshold(f64::INFINITY), 1u64 << 56);
    let max = [0xffu8; 16];
    assert!(sampled_by_ratio(&max, sampler_threshold(1.0)));
    assert!(!sampled_by_ratio(&[0u8; 16], sampler_threshold(0.0)));
}

#[test]
fn messaging_system_follows_the_protocol_table() {
    for (p, want) in [
        ("kafka", "kafka"),
        ("amqp", "rabbitmq"),
        ("mqtt", "mqtt"),
        ("nanomq", "mqtt"),
        ("http", "http"),
        ("webhook", "http"),
        ("websocket", "websocket"),
        ("custom-proto", "custom-proto"),
        ("", "unknown"),
        ("bad\u{1}proto", "unknown"),
        ("caf\u{e9}", "unknown"),
    ] {
        assert_eq!(messaging_system(p), want, "{p:?}");
    }
    assert_eq!(messaging_system(&"a".repeat(64)), "a".repeat(64));
    assert_eq!(messaging_system(&"a".repeat(65)), "unknown");
}

// ---------------------------------------------------------------- IDs

#[test]
fn ids_are_nonzero_lowercase_hex_and_distinct() {
    let ids = IdGen::new();
    let mut seen = std::collections::HashSet::new();
    for _ in 0..10_000 {
        let t = ids.trace_id();
        let s = ids.span_id();
        assert!(t.iter().any(|&b| b != 0));
        assert!(s.iter().any(|&b| b != 0));
        let th = hex_string(&t);
        let sh = hex_string(&s);
        assert_eq!(th.len(), 32);
        assert_eq!(sh.len(), 16);
        assert!(th.bytes().chain(sh.bytes()).all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        assert!(seen.insert(th), "duplicate trace id");
        assert!(seen.insert(sh), "duplicate span id");
    }
}

// ---------------------------------------------------------------- per-message builder

#[test]
fn sampled_parent_produces_the_full_ingress_route_egress_chain() {
    let (r, dropped) = rec();
    let mut m = begin(&r, Some(TP), Some("congo=t61rcWkgMzE"));
    assert!(m.is_sampled());
    m.begin_route();
    let (h1, tp1, ts1) = m.start_egress("src:a/b->t1:x", "t1", "kafka", "x", 5);
    let (h2, tp2, _) = m.start_egress("src:a/b->t2:y", "t2", "amqp", "y", 6);
    m.finish();
    assert!(h1 != 0 && h2 > h1, "handles are distinct and increasing");
    assert_eq!(ts1.as_deref(), Some("congo=t61rcWkgMzE"));
    assert!(tp1.starts_with(&format!("00-{TRACE_HEX}-")) && tp1.ends_with("-01"));
    assert!(tp2.ends_with("-01") && tp1 != tp2);
    assert_eq!(r.open_len(), 2);

    // Ingress and route are in the ring, egress spans are still open.
    let done = r.drain(100);
    assert_eq!(names(&done), vec!["route", "ingress"]);
    let ingress = find(&done, "ingress");
    let route = find(&done, "route");
    assert_eq!(hex_string(&ingress.trace_id), TRACE_HEX);
    assert_eq!(ingress.parent_id.map(|p| hex_string(&p)), Some(PARENT_HEX.to_string()));
    assert_eq!(ingress.kind, 5);
    assert_eq!(route.kind, 1);
    assert_eq!(route.parent_id, Some(ingress.span_id));
    assert_eq!(route.trace_id, ingress.trace_id);
    assert_eq!(ingress.status, 1);
    assert_eq!(ingress.trace_state.as_deref(), Some("congo=t61rcWkgMzE"));

    r.end_egress(h1, true);
    r.end_egress(h2, false);
    assert_eq!(r.open_len(), 0);
    let eg = r.drain(100);
    assert_eq!(names(&eg), vec!["egress", "egress"]);
    for s in &eg {
        assert_eq!(s.parent_id, Some(route.span_id));
        assert_eq!(s.kind, 4);
        assert_eq!(s.trace_id, ingress.trace_id);
    }
    assert_eq!(eg[0].status, 1);
    assert_eq!(eg[0].attr_str(AttrKey::Reason), None);
    assert_eq!(eg[1].status, 2);
    assert_eq!(eg[1].attr_str(AttrKey::Reason), Some("publish_failure"));
    // The egress span id is the parent-id injected into the outgoing traceparent.
    let injected = parse_traceparent(&tp1).unwrap();
    assert_eq!(injected.parent_id, eg[0].span_id);
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
}

#[test]
fn invalid_or_absent_parent_starts_a_new_root_and_discards_tracestate() {
    for tp in [None, Some("garbage"), Some(""), Some("00-0000-1")] {
        let (r, _) = rec();
        let mut m = begin(&r, tp, Some("congo=t61rcWkgMzE"));
        m.begin_route();
        let (h, _tp, ts) = m.start_egress("rid", "t", "mqtt", "x", 1);
        assert_eq!(ts, None, "tracestate without a valid traceparent is discarded");
        m.finish();
        r.end_egress(h, true);
        let spans = r.drain(100);
        assert_eq!(spans.len(), 3);
        let ingress = find(&spans, "ingress");
        assert_eq!(ingress.parent_id, None, "{tp:?}");
        assert!(ingress.trace_state.is_none());
        assert_ne!(hex_string(&ingress.trace_id), TRACE_HEX);
    }
}

#[test]
fn a_valid_parent_without_tracestate_has_none_to_forward() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let (_, _, ts) = m.start_egress("rid", "t", "mqtt", "x", 1);
    assert_eq!(ts, None);
}

#[test]
fn an_invalid_tracestate_is_dropped_even_with_a_valid_parent() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), Some("Bad=Key"));
    m.begin_route();
    let (_, _, ts) = m.start_egress("rid", "t", "mqtt", "x", 1);
    assert_eq!(ts, None);
    m.finish();
    let spans = r.drain(10);
    assert!(spans.iter().all(|s| s.trace_state.is_none()));
}

fn assert_nothing_recorded(r: &Arc<TraceRecorder>, mut m: MessageTrace, flag_suffix: &str) {
    assert!(!m.is_sampled());
    m.begin_route();
    m.mark("filtered", false);
    let (h, tp, _) = m.start_egress("rid", "t", "mqtt", "x", 1);
    assert_eq!(h, 0);
    assert!(tp.ends_with(flag_suffix), "{tp}");
    assert_eq!(tp.len(), 55);
    m.fail_egress("rid", "t2", "mqtt", "x", 1, "schema_validation_error");
    r.end_egress(h, true);
    m.block_at_ingress("reject");
    m.finish();
    assert_eq!(r.ring_len(), 0);
    assert_eq!(r.open_len(), 0);
    assert!(r.drain(10).is_empty());
}

#[test]
fn an_unsampled_parent_records_nothing_but_still_propagates() {
    let (r, dropped) = rec();
    let m = begin(&r, Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"), None);
    assert_nothing_recorded(&r, m, "-00");
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
}

#[test]
fn ratio_zero_on_a_new_root_records_nothing() {
    let (r, _) = rec_with(0.0, 64, 64);
    let m = begin(&r, None, None);
    assert_nothing_recorded(&r, m, "-00");
    // A sampled parent still wins over ratio 0.0 (parent-based, D-07).
    let mut m = begin(&r, Some(TP), None);
    assert!(m.is_sampled());
    m.finish();
    assert_eq!(r.ring_len(), 1);
}

#[test]
fn block_at_ingress_yields_only_an_error_ingress() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), None);
    m.block_at_ingress("reject");
    m.begin_route();
    m.finish();
    let spans = r.drain(10);
    assert_eq!(names(&spans), vec!["ingress"]);
    assert_eq!(spans[0].status, 2);
    assert_eq!(spans[0].attr_str(AttrKey::Reason), Some("reject"));
}

#[test]
fn mark_sets_status_and_reason_on_the_route_span() {
    let (r, _) = rec();
    let mut m = begin(&r, None, None);
    m.begin_route();
    m.mark("unroutable_nacked", true);
    m.finish();
    let spans = r.drain(10);
    let route = find(&spans, "route");
    assert_eq!(route.status, 2);
    assert_eq!(route.attr_str(AttrKey::Reason), Some("unroutable_nacked"));
    assert_eq!(find(&spans, "ingress").status, 1);

    let mut m = begin(&r, None, None);
    m.begin_route();
    m.mark("filtered", false);
    m.finish();
    let spans = r.drain(10);
    let route = find(&spans, "route");
    assert_eq!(route.status, 1);
    assert_eq!(route.attr_str(AttrKey::Reason), Some("filtered"));

    // mark before begin_route is a no-op.
    let mut m = begin(&r, None, None);
    m.mark("filtered", false);
    m.finish();
    assert_eq!(names(&r.drain(10)), vec!["ingress"]);
}

#[test]
fn fail_egress_is_an_immediately_ended_error_without_a_handle() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    m.fail_egress("rid", "t", "kafka", "x", 3, "schema_validation_error");
    assert_eq!(r.open_len(), 0);
    m.finish();
    let spans = r.drain(10);
    assert_eq!(names(&spans), vec!["egress", "route", "ingress"]);
    let eg = find(&spans, "egress");
    assert_eq!(eg.status, 2);
    assert_eq!(eg.attr_str(AttrKey::Reason), Some("schema_validation_error"));
    assert_eq!(eg.parent_id, Some(find(&spans, "route").span_id));
    assert!(eg.end_ns >= eg.start_ns);
}

#[test]
fn ring_keeps_the_newest_spans_and_counts_every_drop() {
    let (r, dropped) = rec_with(1.0, 2, 8);
    for i in 0..5 {
        let mut m = r.begin_message("s", "mqtt", &format!("t{i}"), 1, None, None);
        m.finish();
    }
    assert_eq!(r.ring_len(), 2);
    assert_eq!(dropped.load(Ordering::Relaxed), 3);
    assert_eq!(r.dropped(), 3);
    let spans = r.drain(10);
    let topics: Vec<&str> = spans
        .iter()
        .map(|s| s.attr_str(AttrKey::DestinationName).unwrap())
        .collect();
    assert_eq!(topics, vec!["t3", "t4"]);
}

#[test]
fn open_table_finishes_the_oldest_as_unfinished_and_unknown_handles_are_noops() {
    let (r, dropped) = rec_with(1.0, 64, 2);
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let (h1, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    let (h2, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    let (h3, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    assert!(h1 != 0 && h1 < h2 && h2 < h3);
    assert_eq!(r.open_len(), 2);
    // WR-02: the evicted span is exported as unfinished, not silently discarded and counted.
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
    let before = r.ring_len();
    r.end_egress(h1, true); // evicted already
    r.end_egress(0, true);
    r.end_egress(u64::MAX, false);
    assert_eq!(r.ring_len(), before);
    r.end_egress(h2, true);
    r.end_egress(h2, true); // second end is a no-op
    r.end_egress(h3, true);
    assert_eq!(r.ring_len(), before + 2);
    assert_eq!(r.open_len(), 0);
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
    let spans = r.drain(100);
    let unfinished: Vec<&SpanData> = spans
        .iter()
        .filter(|s| s.attr_str(AttrKey::Reason) == Some("unfinished"))
        .collect();
    assert_eq!(unfinished.len(), 1);
    assert_eq!(unfinished[0].name, "egress");
    assert_eq!(unfinished[0].status, 0);
    assert!(unfinished[0].end_ns >= unfinished[0].start_ns);
}

#[test]
fn handles_are_strictly_increasing_and_below_two_pow_53() {
    let (r, _) = rec_with(1.0, 4096, 4096);
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let mut last = 0;
    for _ in 0..100 {
        let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
        assert!(h > last && h < (1u64 << 53));
        last = h;
    }
}

#[test]
fn handles_are_unique_across_recorders_so_a_stale_handle_is_a_noop() {
    // WR-01: a recorder restart must not reissue handles a host may still hold.
    let (old, _) = rec();
    let mut m = begin(&old, Some(TP), None);
    m.begin_route();
    let (stale, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    m.finish();
    drop(old);

    let (fresh, _) = rec();
    let mut handles = Vec::new();
    for _ in 0..10 {
        let mut m = begin(&fresh, Some(TP), None);
        m.begin_route();
        let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
        m.finish();
        handles.push(h);
    }
    assert!(!handles.contains(&stale), "stale handle {stale} was reissued");
    let (open, ring) = (fresh.open_len(), fresh.ring_len());
    fresh.end_egress(stale, false);
    assert_eq!((fresh.open_len(), fresh.ring_len()), (open, ring));
}

#[test]
fn aged_open_egress_spans_are_reaped_and_exported_as_unfinished() {
    let (r, dropped) = rec();
    let t0 = unix_now_ns();
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    m.finish();
    let _ = r.drain(100);
    assert_eq!(r.open_len(), 1);

    // Younger than the lifetime: kept.
    r.reap_open(t0 + OPEN_MAX_AGE_NS - 1);
    assert_eq!(r.open_len(), 1);
    assert_eq!(r.ring_len(), 0);

    // Past the lifetime: ended UNSET with reason `unfinished`, in the ring, not counted as a drop.
    r.reap_open(unix_now_ns() + OPEN_MAX_AGE_NS + 1);
    assert_eq!(r.open_len(), 0);
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
    let spans = r.drain(10);
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "egress");
    assert_eq!(spans[0].status, 0);
    assert_eq!(spans[0].attr_str(AttrKey::Reason), Some("unfinished"));
    assert!(spans[0].end_ns >= spans[0].start_ns);

    // A late confirm for the reaped span is a no-op.
    r.end_egress(h, true);
    assert_eq!(r.ring_len(), 0);
    assert_eq!(r.open_len(), 0);
}

#[test]
fn attribute_keys_are_the_c2_whitelist_per_span() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let (h, _, _) = m.start_egress("rid", "tgt", "kafka", "out/t", 9);
    m.finish();
    r.end_egress(h, false);
    let spans = r.drain(10);
    let keys = |s: &SpanData| -> Vec<&'static str> { s.attrs.iter().map(|(k, _)| k.as_str()).collect() };
    assert_eq!(
        keys(find(&spans, "ingress")),
        vec![
            "postoffice.source_broker",
            "messaging.system",
            "messaging.destination.name",
            "messaging.message.body.size"
        ]
    );
    assert_eq!(
        keys(find(&spans, "route")),
        vec![
            "postoffice.source_broker",
            "messaging.destination.name",
            "messaging.message.body.size"
        ]
    );
    assert_eq!(
        keys(find(&spans, "egress")),
        vec![
            "postoffice.route_id",
            "postoffice.source_broker",
            "postoffice.target_broker",
            "messaging.system",
            "messaging.destination.name",
            "messaging.message.body.size",
            "postoffice.reason"
        ]
    );
    let ingress = find(&spans, "ingress");
    assert_eq!(ingress.attr_str(AttrKey::MessagingSystem), Some("mqtt"));
    assert_eq!(ingress.attr_str(AttrKey::SourceBroker), Some("src"));
    assert_eq!(ingress.attr_str(AttrKey::DestinationName), Some("a/b"));
    assert!(ingress.attrs.contains(&(AttrKey::BodySize, AttrValue::Int(7))));
    let eg = find(&spans, "egress");
    assert_eq!(eg.attr_str(AttrKey::MessagingSystem), Some("kafka"));
    assert_eq!(eg.attr_str(AttrKey::TargetBroker), Some("tgt"));
    assert_eq!(eg.attr_str(AttrKey::RouteId), Some("rid"));
    assert!(eg.attrs.contains(&(AttrKey::BodySize, AttrValue::Int(9))));
}

#[test]
fn long_string_attributes_are_cut_at_a_character_boundary() {
    let (r, _) = rec();
    let topic = "\u{e9}".repeat(300);
    let mut m = r.begin_message("s", "mqtt", &topic, 1, None, None);
    m.finish();
    let spans = r.drain(10);
    let got = spans[0].attr_str(AttrKey::DestinationName).unwrap();
    assert_eq!(got.chars().count(), 256);
    assert_eq!(got, "\u{e9}".repeat(256));
    // A cut that lands inside a 4-byte character must not panic.
    let emoji = format!("{}{}", "a".repeat(255), "\u{1f600}".repeat(5));
    let mut m = r.begin_message("s", "mqtt", &emoji, 1, None, None);
    m.finish();
    let got = r.drain(10)[0]
        .attr_str(AttrKey::DestinationName)
        .unwrap()
        .to_string();
    assert_eq!(got.chars().count(), 256);
    assert!(got.ends_with('\u{1f600}'));
    // Short and exact-length values are untouched.
    let exact = "b".repeat(256);
    let mut m = r.begin_message("s", "mqtt", &exact, 1, None, None);
    m.finish();
    assert_eq!(r.drain(10)[0].attr_str(AttrKey::DestinationName), Some(exact.as_str()));
}

#[test]
fn span_times_come_from_the_system_clock_and_never_go_backwards() {
    let before = super::super::unix_now_ns();
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), None);
    m.begin_route();
    let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
    m.finish();
    r.end_egress(h, true);
    let after = super::super::unix_now_ns();
    for s in r.drain(10) {
        assert!(s.start_ns >= before && s.end_ns <= after, "{}", s.name);
        assert!(s.end_ns >= s.start_ns, "{}", s.name);
    }
}

#[test]
fn drain_returns_oldest_first_and_honours_max() {
    let (r, _) = rec();
    for i in 0..5 {
        let mut m = r.begin_message("s", "mqtt", &format!("t{i}"), 1, None, None);
        m.finish();
    }
    let first = r.drain(2);
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].attr_str(AttrKey::DestinationName), Some("t0"));
    assert_eq!(r.ring_len(), 3);
    assert_eq!(r.drain(0).len(), 0);
    assert_eq!(r.drain(100).len(), 3);
    assert!(r.drain(100).is_empty());
}

#[test]
fn finish_is_idempotent_and_dropping_a_message_finishes_it() {
    let (r, _) = rec();
    let mut m = begin(&r, None, None);
    m.begin_route();
    m.finish();
    m.finish();
    drop(m);
    assert_eq!(r.ring_len(), 2);
    {
        let mut m = begin(&r, None, None);
        m.begin_route();
        // dropped without an explicit finish (for example a panic unwinding through route()).
    }
    assert_eq!(r.ring_len(), 4);
}

#[test]
fn a_poisoned_recorder_lock_does_not_stop_recording() {
    let (r, _) = rec();
    let r2 = Arc::clone(&r);
    let _ = std::thread::spawn(move || {
        r2.poison_for_test();
    })
    .join();
    let mut m = begin(&r, None, None);
    m.finish();
    assert_eq!(r.drain(10).len(), 1);
}

#[test]
fn concurrent_recording_stays_bounded() {
    let (r, dropped) = rec_with(1.0, 16, 16);
    let mut joins = Vec::new();
    for t in 0..4 {
        let r = Arc::clone(&r);
        joins.push(std::thread::spawn(move || {
            for i in 0..200 {
                let mut m = r.begin_message("s", "mqtt", &format!("t{t}-{i}"), 1, None, None);
                m.begin_route();
                let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
                m.finish();
                r.end_egress(h, i % 2 == 0);
            }
        }));
    }
    for j in joins {
        j.join().unwrap();
    }
    assert!(r.ring_len() <= 16);
    assert!(r.open_len() <= 16);
    // 4 threads * 200 messages * 3 spans, minus what stayed in the ring.
    assert_eq!(dropped.load(Ordering::Relaxed) as usize + r.ring_len(), 4 * 200 * 3);
}

// ---------------------------------------------------------------- OTLP trace encoder (C8)

fn parsed(bytes: &[u8]) -> JsonValue {
    parse_json(std::str::from_utf8(bytes).expect("utf-8")).expect("valid json")
}

fn span_list(root: &JsonValue) -> Vec<JsonValue> {
    root.get("resourceSpans")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|rs| rs.get("scopeSpans"))
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|ss| ss.get("spans"))
        .and_then(|v| v.as_array())
        .expect("spans")
        .to_vec()
}

fn resource() -> Vec<(String, String)> {
    vec![
        ("service.name".to_string(), "po".to_string()),
        ("telemetry.sdk.language".to_string(), "rust".to_string()),
    ]
}

fn attr_of<'a>(span: &'a JsonValue, key: &str) -> Option<&'a JsonValue> {
    span.get("attributes")
        .and_then(|a| a.as_array())
        .and_then(|a| a.iter().find(|e| e.get("key").and_then(|k| k.as_str()) == Some(key)))
        .and_then(|e| e.get("value"))
}

#[test]
fn encoder_returns_none_for_an_empty_slice() {
    assert!(encode_trace_batch(&[], &resource()).is_none());
}

#[test]
fn encoder_output_has_the_c8_shape() {
    let (r, _) = rec();
    let mut m = begin(&r, Some(TP), Some("congo=t61rcWkgMzE"));
    m.begin_route();
    let (h, _, _) = m.start_egress("src:a/b->t:x", "t", "amqp", "x", 5);
    m.finish();
    r.end_egress(h, false);
    let spans = r.drain(10);
    assert_eq!(spans.len(), 3);
    let body = encode_trace_batch(&spans, &resource()).expect("payload");
    let root = parsed(&body);

    let resource_spans = root.get("resourceSpans").and_then(|v| v.as_array()).unwrap();
    assert_eq!(resource_spans.len(), 1);
    let res = resource_spans[0]
        .get("resource")
        .and_then(|r| r.get("attributes"))
        .and_then(|a| a.as_array())
        .expect("resource attributes");
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].get("key").and_then(|k| k.as_str()), Some("service.name"));
    assert_eq!(
        res[0].get("value").and_then(|v| v.get("stringValue")).and_then(|v| v.as_str()),
        Some("po")
    );
    let scope_spans = resource_spans[0].get("scopeSpans").and_then(|v| v.as_array()).unwrap();
    assert_eq!(scope_spans.len(), 1);
    assert_eq!(
        scope_spans[0].get("scope").and_then(|s| s.get("name")).and_then(|n| n.as_str()),
        Some("postoffice")
    );

    let list = span_list(&root);
    assert_eq!(list.len(), 3);
    let order: Vec<String> = list.iter().map(|s| text(s, "name")).collect();
    assert_eq!(order, vec!["route", "ingress", "egress"], "input order is kept");
    for (s, d) in list.iter().zip(&spans) {
        assert_eq!(text(s, "traceId"), TRACE_HEX);
        assert_eq!(text(s, "spanId"), hex_string(&d.span_id));
        assert_eq!(text(s, "spanId").len(), 16);
        assert_eq!(s.get("kind").and_then(|k| k.as_i64()), Some(d.kind as i64));
        for k in ["startTimeUnixNano", "endTimeUnixNano"] {
            let v = text(s, k);
            assert!(!v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()), "{k}={v}");
        }
        assert_eq!(text(s, "startTimeUnixNano"), d.start_ns.to_string());
        assert_eq!(text(s, "endTimeUnixNano"), d.end_ns.to_string());
        assert_eq!(text(s, "traceState"), "congo=t61rcWkgMzE");
        assert_eq!(
            s.get("status").and_then(|st| st.get("code")).and_then(|c| c.as_i64()),
            Some(d.status as i64)
        );
    }
    let ingress = &list[1];
    assert_eq!(text(ingress, "parentSpanId"), PARENT_HEX);
    assert_eq!(text(&list[0], "parentSpanId"), text(ingress, "spanId"));
    assert_eq!(text(&list[2], "parentSpanId"), text(&list[0], "spanId"));
    let size = attr_of(ingress, "messaging.message.body.size").unwrap();
    assert_eq!(size.get("intValue").and_then(|v| v.as_str()), Some("7"));
    let sys = attr_of(&list[2], "messaging.system").unwrap();
    assert_eq!(sys.get("stringValue").and_then(|v| v.as_str()), Some("rabbitmq"));
    let reason = attr_of(&list[2], "postoffice.reason").unwrap();
    assert_eq!(reason.get("stringValue").and_then(|v| v.as_str()), Some("publish_failure"));
    assert_eq!(
        list[2].get("status").and_then(|s| s.get("code")).and_then(|c| c.as_i64()),
        Some(2)
    );
}

#[test]
fn roots_omit_parent_and_trace_state() {
    let (r, _) = rec();
    let mut m = begin(&r, None, Some("a=1"));
    m.begin_route();
    m.finish();
    let spans = r.drain(10);
    let root = parsed(&encode_trace_batch(&spans, &resource()).unwrap());
    let list = span_list(&root);
    let ingress = list.iter().find(|s| text(s, "name") == "ingress").unwrap();
    assert!(ingress.get("parentSpanId").is_none());
    assert!(ingress.get("traceState").is_none());
    let route = list.iter().find(|s| text(s, "name") == "route").unwrap();
    assert_eq!(text(route, "parentSpanId"), text(ingress, "spanId"));
    assert!(route.get("traceState").is_none());
}

#[test]
fn encoder_escapes_strings_and_caps_the_batch() {
    let (r, _) = rec_with(1.0, 1024, 8);
    let nasty = "a\"b\\c\nd\u{1}\u{e9}\u{1f600}";
    let mut m = r.begin_message("s\"rc", "mqtt", nasty, 0, None, None);
    m.finish();
    let spans = r.drain(10);
    let root =
        parsed(&encode_trace_batch(&spans, &[("k\"".to_string(), "v\n".to_string())]).unwrap());
    let list = span_list(&root);
    let v = attr_of(&list[0], "messaging.destination.name").unwrap();
    assert_eq!(v.get("stringValue").and_then(|v| v.as_str()), Some(nasty));
    let z = attr_of(&list[0], "messaging.message.body.size").unwrap();
    assert_eq!(z.get("intValue").and_then(|v| v.as_str()), Some("0"));

    for i in 0..600 {
        let mut m = r.begin_message("s", "mqtt", &format!("t{i}"), 1, None, None);
        m.finish();
    }
    let many = r.drain(1024);
    assert_eq!(many.len(), 600);
    let root = parsed(&encode_trace_batch(&many, &resource()).unwrap());
    assert_eq!(span_list(&root).len(), MAX_BATCH_SPANS);
}
