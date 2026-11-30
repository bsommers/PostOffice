//! Plan 12-05 tests: `route()` instrumentation across every branch of the C2 table, the
//! per-target outgoing trace context, hostile `trace_headers` shapes and the golden outcomes
//! that pin the tracing-off path byte for byte (captured from the code before instrumentation).

use super::*;
use crate::otlp::trace::{encode_trace_batch, hex_string, SpanData};
use std::sync::atomic::AtomicU64;

const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const TP_OFF: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

fn s(x: &str) -> JsonValue {
    JsonValue::Str(x.to_string())
}

fn obj(entries: Vec<(&str, JsonValue)>) -> JsonValue {
    JsonValue::Object(entries.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn headers(tp: &str, ts: Option<&str>) -> JsonValue {
    let mut e = vec![("traceparent", s(tp))];
    if let Some(t) = ts {
        e.push(("tracestate", s(t)));
    }
    obj(e)
}

struct Case {
    st: EngineState,
    topic: String,
    payload: Vec<u8>,
    kwargs: Vec<(String, JsonValue)>,
}

fn base_state() -> EngineState {
    let mut st = EngineState::new(100);
    st.register_broker("src", "mqtt", vec![]);
    st.register_broker("t1", "kafka", vec![]);
    st.register_broker("t2", "amqp", vec![]);
    st
}

fn fanout_state() -> EngineState {
    let mut st = base_state();
    st.add_route("src", "sensors/#", "t1", "out/a", vec![]).unwrap();
    st.add_route("src", "sensors/+", "t2", "out/b", vec![]).unwrap();
    st
}

fn case(name: &str) -> Case {
    let mut st = fanout_state();
    let mut topic = "sensors/temp".to_string();
    let mut payload = b"hello".to_vec();
    let mut kwargs: Vec<(String, JsonValue)> =
        vec![("qos".to_string(), JsonValue::Number(1.0, true))];
    match name {
        "fanout" => {}
        "fw_drop" | "fw_reject" => {
            let action = if name == "fw_drop" { "drop" } else { "reject" };
            let cfg = format!(
                r#"{{"rules":[{{"type":"max_payload_bytes","max_bytes":2,"action":"{action}"}}]}}"#
            );
            st.firewall = Some(Firewall::from_json_str(&cfg).unwrap());
        }
        "unroutable_nack" => topic = "other/x".to_string(),
        "unroutable_drop" => {
            topic = "other/x".to_string();
            st.set_unroutable_policy("drop", None).unwrap();
        }
        "unroutable_dlq" => {
            topic = "other/x".to_string();
            st.register_broker("dlqb", "kafka", vec![]);
            st.set_dlq("dlqb", "dead");
            st.set_unroutable_policy("dlq", None).unwrap();
        }
        "unroutable_dlq_fallthrough" => {
            // dlq policy but no DLQ configured: handled=false, falls through to a nack.
            topic = "other/x".to_string();
            st.set_unroutable_policy("dlq", None).unwrap();
        }
        "unroutable_dlq_recursion" => {
            topic = "other/x".to_string();
            st.set_dlq("src", "other/x");
            st.set_unroutable_policy("dlq", None).unwrap();
        }
        "filtered" => {
            st = base_state();
            let f = parse_json(r#"{"path":"$.t","op":">","value":100}"#).unwrap();
            st.add_route("src", "sensors/#", "t1", "out/a", vec![("filter".to_string(), f.clone())])
                .unwrap();
            st.add_route("src", "sensors/+", "t2", "out/b", vec![("filter".to_string(), f)])
                .unwrap();
            payload = br#"{"t":1}"#.to_vec();
        }
        "schema_error" => {
            st = base_state();
            st.add_route(
                "src",
                "sensors/#",
                "t1",
                "out/a",
                vec![
                    ("output_format".to_string(), s("avro")),
                    ("output_schema".to_string(), s("{not a schema")),
                ],
            )
            .unwrap();
        }
        "unregistered" => {
            st = base_state();
            st.add_route("src", "sensors/#", "ghost", "out/g", vec![]).unwrap();
        }
        "fail_publish" => {
            st = base_state();
            st.register_broker(
                "tf",
                "kafka",
                vec![("fail_publish".to_string(), JsonValue::Bool(true))],
            );
            st.add_route("src", "sensors/#", "tf", "out/f", vec![]).unwrap();
        }
        other => panic!("unknown case {other}"),
    }
    kwargs.shrink_to_fit();
    Case { st, topic, payload, kwargs }
}

fn recorder(ratio: f64) -> Arc<TraceRecorder> {
    TraceRecorder::with_caps(ratio, Arc::new(AtomicU64::new(0)), 64, 64)
}

struct Traced {
    out: JsonValue,
    /// ingress and route (and failed egress) spans, drained right after the call.
    spans: Vec<SpanData>,
    rec: Arc<TraceRecorder>,
}

fn traced_with(name: &str, hdr: Option<JsonValue>, ratio: f64) -> Traced {
    let mut c = case(name);
    let rec = recorder(ratio);
    c.st.tracer = Some(Arc::clone(&rec));
    if let Some(h) = hdr {
        c.kwargs.push(("trace_headers".to_string(), h));
    }
    let kw = JsonValue::Object(c.kwargs);
    let out = c.st.route("src", &c.topic, &c.payload, &kw, 1.0e12);
    let spans = rec.drain(1000);
    Traced { out, spans, rec }
}

fn traced(name: &str) -> Traced {
    traced_with(name, Some(headers(TP, Some("a=1"))), 1.0)
}

fn find<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("no {name} span in {:?}", spans.iter().map(|s| s.name).collect::<Vec<_>>()))
}

fn count(spans: &[SpanData], name: &str) -> usize {
    spans.iter().filter(|s| s.name == name).count()
}

fn keys(sp: &SpanData) -> Vec<&'static str> {
    let mut k: Vec<&'static str> = sp.attrs.iter().map(|(k, _)| k.as_str()).collect();
    k.sort_unstable();
    k
}

fn published(out: &JsonValue) -> &[JsonValue] {
    out.get("published").and_then(|v| v.as_array()).unwrap()
}

fn tp_of(p: &JsonValue) -> &str {
    p.get("trace").unwrap().get("traceparent").unwrap().as_str().unwrap()
}

fn handle_of(p: &JsonValue) -> u64 {
    p.get("trace").unwrap().get("span").unwrap().as_u64().unwrap()
}

fn hx(id: &[u8]) -> String {
    hex_string(id)
}

fn ingress_reason(sp: &SpanData) -> Option<&str> {
    sp.attr_str(crate::otlp::trace::AttrKey::Reason)
}

// ---------------------------------------------------------------------------------------------
// Golden outcomes (tracing off), captured from the unmodified route_inner
// ---------------------------------------------------------------------------------------------

const GOLDEN_CASES: [&str; 12] = [
    "fanout",
    "fw_drop",
    "fw_reject",
    "unroutable_nack",
    "unroutable_drop",
    "unroutable_dlq",
    "unroutable_dlq_fallthrough",
    "unroutable_dlq_recursion",
    "filtered",
    "schema_error",
    "unregistered",
    "fail_publish",
];

fn golden(name: &str) -> &'static str {
    GOLDENS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, g)| *g)
        .unwrap_or_else(|| panic!("no golden for {name}"))
}

fn off_outcome(name: &str) -> String {
    let mut c = case(name);
    assert!(c.st.tracer.is_none());
    let kw = JsonValue::Object(c.kwargs);
    c.st.route("src", &c.topic, &c.payload, &kw, 1.0e12).to_json_string()
}

#[test]
#[ignore]
fn dump_goldens() {
    for n in GOLDEN_CASES {
        println!("GOLDEN\t{n}\t{}", off_outcome(n));
    }
}

macro_rules! golden_test {
    ($fn_name:ident, $case:literal) => {
        #[test]
        fn $fn_name() {
            assert_eq!(off_outcome($case), golden($case));
        }
    };
}

golden_test!(golden_fanout_is_unchanged, "fanout");
golden_test!(golden_firewall_drop_is_unchanged, "fw_drop");
golden_test!(golden_firewall_reject_is_unchanged, "fw_reject");
golden_test!(golden_unroutable_nack_is_unchanged, "unroutable_nack");
golden_test!(golden_unroutable_drop_is_unchanged, "unroutable_drop");
golden_test!(golden_unroutable_dlq_is_unchanged, "unroutable_dlq");
golden_test!(golden_unroutable_dlq_fallthrough_is_unchanged, "unroutable_dlq_fallthrough");
golden_test!(golden_unroutable_dlq_recursion_is_unchanged, "unroutable_dlq_recursion");
golden_test!(golden_filtered_is_unchanged, "filtered");
golden_test!(golden_schema_error_is_unchanged, "schema_error");
golden_test!(golden_unregistered_is_unchanged, "unregistered");
golden_test!(golden_fail_publish_is_unchanged, "fail_publish");

#[test]
fn golden_table_covers_every_case() {
    assert_eq!(GOLDENS.len(), GOLDEN_CASES.len());
    for n in GOLDEN_CASES {
        golden(n);
    }
}

// ---------------------------------------------------------------------------------------------
// Normal fan-out
// ---------------------------------------------------------------------------------------------

#[test]
fn fanout_emits_ingress_and_route_with_the_c2_attribute_sets() {
    let t = traced("fanout");
    assert_eq!(t.spans.len(), 2, "egress spans stay open until completed");
    let ing = find(&t.spans, "ingress");
    let route = find(&t.spans, "route");
    assert_eq!(ing.kind, 5);
    assert_eq!(route.kind, 1);
    assert_eq!(hx(&ing.trace_id), TRACE_ID);
    assert_eq!(ing.parent_id.map(|p| hx(&p)), Some(PARENT_ID.to_string()));
    assert_eq!(route.parent_id, Some(ing.span_id));
    assert_eq!(ing.status, 1);
    assert_eq!(route.status, 1);
    assert_eq!(
        keys(ing),
        vec![
            "messaging.destination.name",
            "messaging.message.body.size",
            "messaging.system",
            "postoffice.source_broker"
        ]
    );
    assert_eq!(
        keys(route),
        vec![
            "messaging.destination.name",
            "messaging.message.body.size",
            "postoffice.source_broker"
        ]
    );
    assert_eq!(ing.attr_str(crate::otlp::trace::AttrKey::MessagingSystem), Some("mqtt"));
    assert_eq!(
        ing.attr_str(crate::otlp::trace::AttrKey::DestinationName),
        Some("sensors/temp")
    );
    assert_eq!(ing.trace_state.as_deref(), Some("a=1"));
    assert_eq!(t.rec.open_len(), 2);
}

#[test]
fn fanout_returns_distinct_trace_context_per_target() {
    let t = traced("fanout");
    let p = published(&t.out);
    assert_eq!(p.len(), 2);
    let a = tp_of(&p[0]);
    let b = tp_of(&p[1]);
    assert_ne!(a, b);
    for tp in [a, b] {
        assert!(tp.starts_with(&format!("00-{TRACE_ID}-")), "{tp}");
        assert!(tp.ends_with("-01"), "{tp}");
        assert_eq!(tp.len(), 55);
    }
    for entry in p {
        assert_eq!(
            entry.get("trace").unwrap().get("tracestate").unwrap().as_str(),
            Some("a=1")
        );
    }
    let (h0, h1) = (handle_of(&p[0]), handle_of(&p[1]));
    assert!(h0 >= 1 && h1 >= 1 && h0 != h1);
    assert!(h0 < (1u64 << 53) && h1 < (1u64 << 53));
}

#[test]
fn completing_the_handles_yields_the_egress_spans() {
    let t = traced("fanout");
    let route_id = find(&t.spans, "route").span_id;
    for p in published(&t.out) {
        t.rec.end_egress(handle_of(p), true);
    }
    let eg = t.rec.drain(100);
    assert_eq!(eg.len(), 2);
    let mut ids = Vec::new();
    for sp in &eg {
        assert_eq!(sp.name, "egress");
        assert_eq!(sp.kind, 4);
        assert_eq!(sp.status, 1);
        assert_eq!(sp.parent_id, Some(route_id));
        assert_eq!(
            keys(sp),
            vec![
                "messaging.destination.name",
                "messaging.message.body.size",
                "messaging.system",
                "postoffice.route_id",
                "postoffice.source_broker",
                "postoffice.target_broker"
            ]
        );
        ids.push((
            sp.attr_str(crate::otlp::trace::AttrKey::RouteId).unwrap().to_string(),
            sp.attr_str(crate::otlp::trace::AttrKey::MessagingSystem).unwrap().to_string(),
            hx(&sp.span_id),
        ));
    }
    ids.sort();
    assert_eq!(ids[0].0, "src:sensors/temp->t1:out/a");
    assert_eq!(ids[0].1, "kafka");
    assert_eq!(ids[1].0, "src:sensors/temp->t2:out/b");
    assert_eq!(ids[1].1, "rabbitmq");
    // the span-id in the outgoing traceparent is the egress span-id
    let tps: Vec<String> = published(&t.out).iter().map(|p| tp_of(p).to_string()).collect();
    for (_, _, id) in &ids {
        assert!(tps.iter().any(|tp| tp.contains(&format!("-{id}-"))), "{id} in {tps:?}");
    }
}

#[test]
fn a_failed_publish_handle_ends_the_egress_as_error() {
    let t = traced("fanout");
    let h = handle_of(&published(&t.out)[0]);
    t.rec.end_egress(h, false);
    let eg = t.rec.drain(10);
    assert_eq!(eg.len(), 1);
    assert_eq!(eg[0].status, 2);
    assert_eq!(ingress_reason(&eg[0]), Some("publish_failure"));
}

// ---------------------------------------------------------------------------------------------
// Firewall
// ---------------------------------------------------------------------------------------------

#[test]
fn firewall_drop_and_reject_emit_only_an_error_ingress() {
    for (case_name, action) in [("fw_drop", "drop"), ("fw_reject", "reject")] {
        let t = traced(case_name);
        assert_eq!(t.spans.len(), 1, "{case_name}");
        let ing = find(&t.spans, "ingress");
        assert_eq!(ing.status, 2);
        assert_eq!(ingress_reason(ing), Some(action));
        assert!(published(&t.out).is_empty());
        assert!(t.out.to_json_string().find("\"trace\"").is_none());
        assert_eq!(t.rec.open_len(), 0);
    }
}

// ---------------------------------------------------------------------------------------------
// Unroutable
// ---------------------------------------------------------------------------------------------

#[test]
fn unroutable_branches_mark_the_route_span_with_the_recorded_error_type() {
    for (case_name, reason) in [
        ("unroutable_nack", "unroutable_nacked"),
        ("unroutable_drop", "unroutable_dropped"),
        ("unroutable_dlq", "unroutable"),
        ("unroutable_dlq_fallthrough", "unroutable_nacked"),
        ("unroutable_dlq_recursion", "dlq_recursion"),
    ] {
        let t = traced(case_name);
        assert_eq!(t.spans.len(), 2, "{case_name}");
        let route = find(&t.spans, "route");
        assert_eq!(route.status, 2, "{case_name}");
        assert_eq!(ingress_reason(route), Some(reason), "{case_name}");
        assert_eq!(find(&t.spans, "ingress").status, 1, "{case_name}");
        assert_eq!(count(&t.spans, "egress"), 0);
        assert!(t.out.to_json_string().find("\"trace\"").is_none(), "{case_name}");
    }
}

// ---------------------------------------------------------------------------------------------
// Filtered, schema, unregistered, simulated publish failure
// ---------------------------------------------------------------------------------------------

#[test]
fn every_route_filtered_is_an_ok_route_with_reason_filtered() {
    let t = traced("filtered");
    let route = find(&t.spans, "route");
    assert_eq!(route.status, 1);
    assert_eq!(ingress_reason(route), Some("filtered"));
    assert_eq!(count(&t.spans, "egress"), 0);
    assert!(published(&t.out).is_empty());
}

#[test]
fn schema_unregistered_and_fail_publish_end_an_error_egress_at_once() {
    for (case_name, reason, target, proto) in [
        ("schema_error", "schema_validation_error", "t1", "kafka"),
        ("unregistered", "unregistered_target", "ghost", "unknown"),
        ("fail_publish", "publish_failure", "tf", "kafka"),
    ] {
        let t = traced(case_name);
        assert_eq!(t.spans.len(), 3, "{case_name}: ingress, route and one ended egress");
        let eg = find(&t.spans, "egress");
        assert_eq!(eg.status, 2, "{case_name}");
        assert_eq!(ingress_reason(eg), Some(reason), "{case_name}");
        assert_eq!(
            eg.attr_str(crate::otlp::trace::AttrKey::TargetBroker),
            Some(target),
            "{case_name}"
        );
        assert_eq!(
            eg.attr_str(crate::otlp::trace::AttrKey::MessagingSystem),
            Some(proto),
            "{case_name}"
        );
        assert_eq!(eg.parent_id, Some(find(&t.spans, "route").span_id));
        assert_eq!(t.rec.open_len(), 0, "{case_name}: no handle left behind");
        assert!(published(&t.out).is_empty(), "{case_name}");
        assert!(t.out.to_json_string().find("\"trace\"").is_none(), "{case_name}");
    }
}

// ---------------------------------------------------------------------------------------------
// Parent handling and sampling
// ---------------------------------------------------------------------------------------------

#[test]
fn a_parent_with_flag_00_records_nothing_but_still_propagates_a_flag_00_traceparent() {
    let t = traced_with("fanout", Some(headers(TP_OFF, Some("a=1"))), 1.0);
    assert!(t.spans.is_empty());
    assert_eq!(t.rec.open_len(), 0);
    assert_eq!(t.rec.ring_len(), 0);
    let p = published(&t.out);
    assert_eq!(p.len(), 2);
    for entry in p {
        let tp = tp_of(entry);
        assert!(tp.starts_with(&format!("00-{TRACE_ID}-")), "{tp}");
        assert!(tp.ends_with("-00"), "{tp}");
        assert_eq!(handle_of(entry), 0);
        assert_eq!(
            entry.get("trace").unwrap().get("tracestate").unwrap().as_str(),
            Some("a=1")
        );
    }
}

#[test]
fn a_new_root_is_sampled_by_the_ratio() {
    let on = traced_with("fanout", None, 1.0);
    let ing = find(&on.spans, "ingress");
    assert_eq!(ing.parent_id, None);
    assert_eq!(ing.trace_state, None);
    for entry in published(&on.out) {
        assert!(tp_of(entry).ends_with("-01"));
        assert!(entry.get("trace").unwrap().get("tracestate").is_none());
    }
    let off = traced_with("fanout", None, 0.0);
    assert!(off.spans.is_empty());
    for entry in published(&off.out) {
        assert!(tp_of(entry).ends_with("-00"));
        assert_eq!(handle_of(entry), 0);
    }
}

#[test]
fn hostile_and_absent_trace_headers_give_a_new_root_without_panic() {
    let huge = "x".repeat(1 << 20);
    let long_tp = format!("00-{TRACE_ID}-{PARENT_ID}-01{}", "0".repeat(600));
    let bad: Vec<(&str, Option<JsonValue>)> = vec![
        ("absent", None),
        ("malformed traceparent", Some(headers("not-a-traceparent", Some("a=1")))),
        ("uppercase", Some(headers(&TP.to_uppercase(), None))),
        ("non-object", Some(s(TP))),
        ("array", Some(JsonValue::Array(vec![s(TP)]))),
        ("number", Some(JsonValue::Number(7.0, true))),
        ("null", Some(JsonValue::Null)),
        ("non-string field", Some(obj(vec![("traceparent", JsonValue::Number(1.0, true))]))),
        ("nested", Some(obj(vec![("traceparent", obj(vec![("x", s(TP))]))]))),
        ("1 MiB traceparent", Some(headers(&huge, None))),
        ("oversize traceparent", Some(headers(&long_tp, None))),
        ("missing traceparent", Some(obj(vec![("tracestate", s("a=1"))]))),
    ];
    for (label, h) in bad {
        let t = traced_with("fanout", h, 1.0);
        let ing = find(&t.spans, "ingress");
        assert_eq!(ing.parent_id, None, "{label}");
        assert_eq!(ing.trace_state, None, "{label}");
        assert_ne!(hx(&ing.trace_id), TRACE_ID, "{label}");
        assert_eq!(published(&t.out).len(), 2, "{label}");
        for entry in published(&t.out) {
            assert!(entry.get("trace").unwrap().get("tracestate").is_none(), "{label}");
        }
    }
}

#[test]
fn an_invalid_or_oversize_tracestate_is_dropped_and_the_trace_continues() {
    let huge = "k=v,".repeat(1 << 18);
    for (label, ts) in [
        ("duplicate key", "a=1,a=2".to_string()),
        ("uppercase key", "A=1".to_string()),
        ("trailing comma", "a=1,".to_string()),
        ("oversize", huge),
    ] {
        let t = traced_with("fanout", Some(headers(TP, Some(&ts))), 1.0);
        let ing = find(&t.spans, "ingress");
        assert_eq!(hx(&ing.trace_id), TRACE_ID, "{label}");
        assert_eq!(ing.trace_state, None, "{label}");
        for entry in published(&t.out) {
            assert!(tp_of(entry).starts_with(&format!("00-{TRACE_ID}-")), "{label}");
            assert!(entry.get("trace").unwrap().get("tracestate").is_none(), "{label}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Isolation: filters, publish kwargs, payload and header values
// ---------------------------------------------------------------------------------------------

#[test]
fn trace_headers_never_reach_route_filters() {
    let mut st = base_state();
    let f = parse_json(r#"{"path":"$kwargs.trace_headers.traceparent","op":"exists"}"#).unwrap();
    st.add_route("src", "sensors/#", "t1", "out/a", vec![("filter".to_string(), f)])
        .unwrap();
    let with = obj(vec![("trace_headers", headers(TP, None))]);
    // with a tracer and without one: the key is stripped before the filters run
    let out = st.route("src", "sensors/temp", b"x", &with, 1.0);
    assert!(published(&out).is_empty());
    st.tracer = Some(recorder(1.0));
    let out = st.route("src", "sensors/temp", b"x", &with, 1.0);
    assert!(published(&out).is_empty());
    // a filter on another kwarg still works
    let mut st2 = base_state();
    let g = parse_json(r#"{"path":"$kwargs.region","op":"==","value":"eu"}"#).unwrap();
    st2.add_route("src", "sensors/#", "t1", "out/a", vec![("filter".to_string(), g)])
        .unwrap();
    st2.tracer = Some(recorder(1.0));
    let kw = obj(vec![("region", s("eu")), ("trace_headers", headers(TP, None))]);
    assert_eq!(published(&st2.route("src", "sensors/temp", b"x", &kw, 1.0)).len(), 1);
}

#[test]
fn trace_headers_never_appear_in_publish_kwargs_or_the_outcome_besides_the_trace_key() {
    let t = traced_with("fanout", Some(headers(TP, Some("a=1"))), 1.0);
    for entry in published(&t.out) {
        let kw = entry.get("kwargs").unwrap().to_json_string();
        assert!(!kw.contains("trace_headers"), "{kw}");
        assert!(!kw.contains(PARENT_ID), "{kw}");
    }
    let whole = t.out.to_json_string();
    assert!(!whole.contains(PARENT_ID), "the incoming parent-id is never echoed: {whole}");
}

#[test]
fn encoded_spans_never_hold_payload_bytes_or_foreign_header_values() {
    let payload_marker = "SECRET-PAYLOAD-MARKER";
    let mut c = case("fanout");
    let rec = recorder(1.0);
    c.st.tracer = Some(Arc::clone(&rec));
    let kw = obj(vec![
        (
            "trace_headers",
            obj(vec![
                ("traceparent", s(TP)),
                ("tracestate", s("a=1")),
                ("authorization", s("Bearer topsecret")),
            ]),
        ),
        ("authorization", s("Bearer topsecret")),
    ]);
    let out = c.st.route("src", "sensors/temp", payload_marker.as_bytes(), &kw, 1.0);
    for p in published(&out) {
        rec.end_egress(handle_of(p), true);
    }
    let spans = rec.drain(100);
    assert_eq!(spans.len(), 4);
    let body = String::from_utf8(encode_trace_batch(&spans, &[]).unwrap()).unwrap();
    let hex_payload = crate::signing::hex_encode(payload_marker.as_bytes());
    assert!(!body.contains(payload_marker));
    assert!(!body.contains(&hex_payload));
    assert!(!body.contains("topsecret"));
    assert!(!body.contains("authorization"));
}

#[test]
fn span_times_are_wall_clock_even_with_a_synthetic_now_sec() {
    let t = traced("fanout");
    let now_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
    for sp in &t.spans {
        assert!(sp.end_ns >= sp.start_ns);
        // now_sec was 1.0e12 seconds; wall clock is within a minute of the real clock
        assert!(sp.start_ns <= now_ns && now_ns - sp.start_ns < 60_000_000_000, "{}", sp.start_ns);
    }
}

// ---------------------------------------------------------------------------------------------
// Tracing off
// ---------------------------------------------------------------------------------------------

#[test]
fn without_a_tracer_nothing_is_added_to_published_entries() {
    let mut c = case("fanout");
    let kw = obj(vec![("trace_headers", headers(TP, Some("a=1")))]);
    let out = c.st.route("src", &c.topic, &c.payload, &kw, 1.0);
    assert_eq!(published(&out).len(), 2);
    assert!(out.to_json_string().find("\"trace\"").is_none());
    // same outcome as the golden, which carries no trace_headers
    let again = {
        let mut c2 = case("fanout");
        let kw2 = JsonValue::Object(c2.kwargs);
        c2.st.route("src", &c2.topic, &c2.payload, &kw2, 1.0)
    };
    assert_eq!(again.to_json_string(), golden("fanout"));
}

#[test]
fn tracing_does_not_change_the_outcome_apart_from_the_trace_key() {
    for name in GOLDEN_CASES {
        let t = traced_with(name, None, 1.0);
        let mut v = t.out.clone();
        // strip the sibling key from every published entry and compare with the golden
        if let JsonValue::Object(entries) = &mut v {
            for (k, val) in entries.iter_mut() {
                if k == "published" {
                    if let JsonValue::Array(items) = val {
                        for item in items.iter_mut() {
                            if let JsonValue::Object(e) = item {
                                e.retain(|(k, _)| k != "trace");
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(v.to_json_string(), golden(name), "{name}");
    }
}

#[test]
fn the_message_trace_finishes_even_when_the_recorder_ring_is_tiny() {
    let mut c = case("fanout");
    let dropped = Arc::new(AtomicU64::new(0));
    let rec = TraceRecorder::with_caps(1.0, Arc::clone(&dropped), 1, 1);
    c.st.tracer = Some(Arc::clone(&rec));
    let kw = JsonValue::Object(c.kwargs);
    let out = c.st.route("src", &c.topic, &c.payload, &kw, 1.0);
    assert_eq!(published(&out).len(), 2);
    assert_eq!(rec.ring_len(), 1);
    assert!(dropped.load(Ordering::Relaxed) >= 1);
}

const GOLDENS: &[(&str, &str)] = &[
    (
        "fanout",
        r#"{"acked":true,"nacked":false,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[{"target_broker":"t1","topic":"out/a","payload_hex":"68656c6c6f","kwargs":{"delivery_mode":2}},{"target_broker":"t2","topic":"out/b","payload_hex":"68656c6c6f","kwargs":{"delivery_mode":2}}],"dlq_published":[]}"#,
    ),
    (
        "fw_drop",
        r#"{"acked":true,"nacked":false,"requeue":false,"firewall_verdict":"drop","rule":"max_payload_bytes","reason":"5 > 2 bytes","published":[],"dlq_published":[]}"#,
    ),
    (
        "fw_reject",
        r#"{"acked":false,"nacked":true,"requeue":false,"firewall_verdict":"reject","rule":"max_payload_bytes","reason":"5 > 2 bytes","published":[],"dlq_published":[]}"#,
    ),
    (
        "unroutable_nack",
        r#"{"acked":false,"nacked":true,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "unroutable_drop",
        r#"{"acked":true,"nacked":false,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "unroutable_dlq",
        r#"{"acked":true,"nacked":false,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[{"target_broker":"dlqb","topic":"dead","payload_hex":"7b22736f757263655f62726f6b6572223a22737263222c22736f757263655f746f706963223a226f746865722f78222c2274696d657374616d70223a22323032362d31302d33315430303a30303a30302b30303a3030222c226572726f72223a22556e726f757461626c65206d6573736167653a206e6f206d61746368696e6720726f75746573222c227061796c6f6164223a2268656c6c6f222c2269735f626173653634223a66616c73652c226d65746164617461223a7b7d7d"}]}"#,
    ),
    (
        "unroutable_dlq_fallthrough",
        r#"{"acked":false,"nacked":true,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "unroutable_dlq_recursion",
        r#"{"acked":false,"nacked":true,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "filtered",
        r#"{"acked":true,"nacked":false,"requeue":false,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "schema_error",
        r#"{"acked":false,"nacked":true,"requeue":true,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "unregistered",
        r#"{"acked":false,"nacked":true,"requeue":true,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
    (
        "fail_publish",
        r#"{"acked":false,"nacked":true,"requeue":true,"firewall_verdict":"allow","rule":"","reason":"","published":[],"dlq_published":[]}"#,
    ),
];
