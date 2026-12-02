//! Native distributed-tracing core (std only): W3C trace-context helpers, the parent-based
//! sampler, an ID generator, the bounded span recorder with its open-egress handle table, the
//! per-message builder and the OTLP/HTTP JSON trace encoder (12-CONTRACT.md C2, C4, C7, C8, C9).
//!
//! No payload content is ever an input here: callers pass lengths only (D-05). Recording never
//! blocks on a collector: the recorder owns one small poison-tolerant mutex that is never held
//! across I/O or while taking another lock, and the exporter drains it from its own thread.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use super::transport::JitterRng;
use super::unix_now_ns;

/// Span ring capacity (drop-oldest, counted).
pub const RING_CAP: usize = 2048;
/// Open-egress table capacity (the oldest is ended as unfinished and exported).
pub const OPEN_CAP: usize = 4096;
/// An open egress span the host has not ended within this long (5 minutes, Kafka's default
/// delivery timeout) is ended as unfinished at the next flush tick.
pub const OPEN_MAX_AGE_NS: u64 = 300_000_000_000;
/// Largest number of spans in one encoded payload; callers chunk.
pub const MAX_BATCH_SPANS: usize = 512;
/// String attribute values are cut to this many characters.
pub const MAX_ATTR_CHARS: usize = 256;

/// OTLP `SpanKind` integers.
pub const KIND_INTERNAL: u8 = 1;
pub const KIND_PRODUCER: u8 = 4;
pub const KIND_CONSUMER: u8 = 5;
/// OTLP `Status.Code` integers.
pub const STATUS_UNSET: u8 = 0;
pub const STATUS_OK: u8 = 1;
pub const STATUS_ERROR: u8 = 2;

const REASON_PUBLISH_FAILURE: &str = "publish_failure";
const REASON_UNFINISHED: &str = "unfinished";
const MAX_HEADER_LEN: usize = 512;
const MAX_TRACESTATE_MEMBERS: usize = 32;
/// Handles stay below 2^53 so a JSON number represents them exactly.
const MAX_HANDLE: u64 = (1u64 << 53) - 1;
/// Process-wide handle source: handles never repeat across recorder restarts, so a stale handle
/// held by a host is an unknown handle (a no-op) rather than another span's.
static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);
const TWO_POW_56: f64 = 72057594037927936.0;
const HEX: &[u8; 16] = b"0123456789abcdef";

// ---------------------------------------------------------------------------------------------
// Hex helpers
// ---------------------------------------------------------------------------------------------

fn push_hex(out: &mut String, bytes: &[u8]) {
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 15) as usize] as char);
    }
}

/// Lowercase hex of `bytes`.
pub fn hex_string(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    push_hex(&mut s, bytes);
    s
}

/// Lowercase hex digits only (W3C trace-context forbids uppercase).
fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

fn decode_hex<const N: usize>(s: &[u8]) -> Option<[u8; N]> {
    if s.len() != N * 2 {
        return None;
    }
    let mut out = [0u8; N];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = (hex_val(s[2 * i])? << 4) | hex_val(s[2 * i + 1])?;
    }
    Some(out)
}

fn push_u64(out: &mut String, v: u64) {
    let _ = std::fmt::Write::write_fmt(out, format_args!("{v}"));
}

// ---------------------------------------------------------------------------------------------
// W3C trace context
// ---------------------------------------------------------------------------------------------

/// A validated incoming `traceparent`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceParent {
    pub trace_id: [u8; 16],
    pub parent_id: [u8; 8],
    pub sampled: bool,
}

/// Strict `traceparent` parser (C4). Every length check happens before any scanning, indexing is
/// by byte and bounded, so hostile text (oversize, NUL, multi-byte) is simply invalid.
pub fn parse_traceparent(s: &str) -> Option<TraceParent> {
    let b = s.as_bytes();
    if b.len() < 55 || b.len() > MAX_HEADER_LEN {
        return None;
    }
    let version = decode_hex::<1>(&b[0..2])?[0];
    if version == 0xff {
        return None;
    }
    if version == 0 {
        if b.len() != 55 {
            return None;
        }
    } else if b.len() > 55 && b[55] != b'-' {
        return None;
    }
    if b[2] != b'-' || b[35] != b'-' || b[52] != b'-' {
        return None;
    }
    let trace_id = decode_hex::<16>(&b[3..35])?;
    let parent_id = decode_hex::<8>(&b[36..52])?;
    let flags = decode_hex::<1>(&b[53..55])?[0];
    if trace_id.iter().all(|&x| x == 0) || parent_id.iter().all(|&x| x == 0) {
        return None;
    }
    Some(TraceParent {
        trace_id,
        parent_id,
        sampled: flags & 1 == 1,
    })
}

/// Outgoing `traceparent`: version `00`, flag `01` when sampled else `00`.
pub fn format_traceparent(trace_id: &[u8; 16], span_id: &[u8; 8], sampled: bool) -> String {
    let mut s = String::with_capacity(55);
    s.push_str("00-");
    push_hex(&mut s, trace_id);
    s.push('-');
    push_hex(&mut s, span_id);
    s.push_str(if sampled { "-01" } else { "-00" });
    s
}

fn ts_key_char(b: u8) -> bool {
    matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'*' | b'/')
}

fn valid_ts_key(k: &str) -> bool {
    let b = k.as_bytes();
    if b.is_empty() || b.len() > 256 || !matches!(b[0], b'a'..=b'z' | b'0'..=b'9') {
        return false;
    }
    let mut at: Option<usize> = None;
    for (i, &c) in b.iter().enumerate() {
        if c == b'@' {
            if at.is_some() {
                return false;
            }
            at = Some(i);
        } else if !ts_key_char(c) {
            return false;
        }
    }
    match at {
        // W3C: the system id starts with a lowercase letter, then at most 13 key characters.
        Some(i) => i <= 241 && b.len() - i - 1 <= 14 && b.get(i + 1).map_or(false, u8::is_ascii_lowercase),
        None => true,
    }
}

fn valid_ts_value(v: &str) -> bool {
    let b = v.as_bytes();
    !b.is_empty()
        && b.len() <= 256
        && b[b.len() - 1] != b' '
        && b.iter()
            .all(|&c| (0x20..=0x7e).contains(&c) && c != b',' && c != b'=')
}

fn split_member(m: &str) -> Option<(&str, &str)> {
    m.trim_matches(|c| c == ' ' || c == '\t').split_once('=')
}

/// `tracestate` validator (C4). The length and member caps are checked first, nothing is
/// allocated, and the duplicate-key scan is bounded by 32 members.
pub fn valid_tracestate(s: &str) -> bool {
    if s.is_empty() || s.len() > MAX_HEADER_LEN {
        return false;
    }
    for (i, member) in s.split(',').enumerate() {
        if i >= MAX_TRACESTATE_MEMBERS {
            return false;
        }
        let (key, value) = match split_member(member) {
            Some(kv) => kv,
            None => return false,
        };
        if !valid_ts_key(key) || !valid_ts_value(value) {
            return false;
        }
        if s.split(',')
            .take(i)
            .any(|prev| split_member(prev).map_or(false, |(k, _)| k == key))
        {
            return false;
        }
    }
    true
}

/// `floor(ratio * 2^56)` in IEEE double; NaN and non-positive ratios never sample, ratios of 1
/// or more always do.
pub fn sampler_threshold(ratio: f64) -> u64 {
    if !(ratio > 0.0) {
        0
    } else if ratio >= 1.0 {
        1u64 << 56
    } else {
        (ratio * TWO_POW_56) as u64
    }
}

/// `low56(trace_id) < threshold`, where `low56` is the last 14 hex digits read big-endian.
pub fn sampled_by_ratio(trace_id: &[u8; 16], threshold: u64) -> bool {
    let mut low = 0u64;
    for &b in &trace_id[9..] {
        low = (low << 8) | b as u64;
    }
    low < threshold
}

/// `messaging.system` for a broker protocol name (C3).
pub fn messaging_system(protocol: &str) -> &str {
    match protocol {
        "kafka" => "kafka",
        "amqp" => "rabbitmq",
        "mqtt" | "nanomq" => "mqtt",
        "http" | "webhook" => "http",
        "websocket" => "websocket",
        other
            if !other.is_empty()
                && other.len() <= 64
                && other.bytes().all(|b| (0x20..=0x7e).contains(&b)) =>
        {
            other
        }
        _ => "unknown",
    }
}

// ---------------------------------------------------------------------------------------------
// IDs
// ---------------------------------------------------------------------------------------------

const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// Lock-free ID generator: a splitmix64 stream over one atomic counter, seeded from the same
/// source as the exporter's jitter generator plus a per-instance counter. IDs are not secrets.
pub struct IdGen {
    state: AtomicU64,
}

impl IdGen {
    pub fn new() -> IdGen {
        static INSTANCES: AtomicU64 = AtomicU64::new(0);
        let seed = JitterRng::new().next_u64()
            ^ INSTANCES.fetch_add(1, Ordering::Relaxed).wrapping_mul(GAMMA);
        IdGen {
            state: AtomicU64::new(seed),
        }
    }

    pub fn next_u64(&self) -> u64 {
        let mut z = self
            .state
            .fetch_add(GAMMA, Ordering::Relaxed)
            .wrapping_add(GAMMA);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// 16 random bytes, never all zero.
    pub fn trace_id(&self) -> [u8; 16] {
        loop {
            let hi = self.next_u64();
            let lo = self.next_u64();
            if hi | lo != 0 {
                let mut id = [0u8; 16];
                id[..8].copy_from_slice(&hi.to_be_bytes());
                id[8..].copy_from_slice(&lo.to_be_bytes());
                return id;
            }
        }
    }

    /// 8 random bytes, never all zero.
    pub fn span_id(&self) -> [u8; 8] {
        loop {
            let v = self.next_u64();
            if v != 0 {
                return v.to_be_bytes();
            }
        }
    }
}

impl Default for IdGen {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------------------------
// Span model
// ---------------------------------------------------------------------------------------------

/// The closed set of span attribute keys (C2). No other key can be constructed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttrKey {
    SourceBroker,
    MessagingSystem,
    DestinationName,
    BodySize,
    RouteId,
    TargetBroker,
    Reason,
}

impl AttrKey {
    pub fn as_str(self) -> &'static str {
        match self {
            AttrKey::SourceBroker => "postoffice.source_broker",
            AttrKey::MessagingSystem => "messaging.system",
            AttrKey::DestinationName => "messaging.destination.name",
            AttrKey::BodySize => "messaging.message.body.size",
            AttrKey::RouteId => "postoffice.route_id",
            AttrKey::TargetBroker => "postoffice.target_broker",
            AttrKey::Reason => "postoffice.reason",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttrValue {
    Str(String),
    Int(u64),
}

/// One finished or in-flight span.
#[derive(Clone, Debug)]
pub struct SpanData {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_id: Option<[u8; 8]>,
    pub name: &'static str,
    pub kind: u8,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status: u8,
    pub trace_state: Option<Arc<str>>,
    pub attrs: Vec<(AttrKey, AttrValue)>,
}

fn truncate_chars(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    match s.char_indices().nth(max) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

impl SpanData {
    fn new(
        name: &'static str,
        kind: u8,
        trace_id: [u8; 16],
        span_id: [u8; 8],
        parent_id: Option<[u8; 8]>,
        trace_state: Option<Arc<str>>,
    ) -> SpanData {
        let now = unix_now_ns();
        SpanData {
            trace_id,
            span_id,
            parent_id,
            name,
            kind,
            start_ns: now,
            end_ns: now,
            status: STATUS_OK,
            trace_state,
            attrs: Vec::with_capacity(7),
        }
    }

    fn put(&mut self, key: AttrKey, value: AttrValue) {
        match self.attrs.iter_mut().find(|(k, _)| *k == key) {
            Some(slot) => slot.1 = value,
            None => self.attrs.push((key, value)),
        }
    }

    /// Sets a string attribute (cut to 256 characters at a character boundary). The body-size
    /// key is integer-only and ignored here.
    fn set_str(&mut self, key: AttrKey, value: &str) {
        if key != AttrKey::BodySize {
            self.put(key, AttrValue::Str(truncate_chars(value, MAX_ATTR_CHARS).to_string()));
        }
    }

    fn set_size(&mut self, n: u64) {
        self.put(AttrKey::BodySize, AttrValue::Int(n));
    }

    pub fn attr_str(&self, key: AttrKey) -> Option<&str> {
        self.attrs.iter().find_map(|(k, v)| match v {
            AttrValue::Str(s) if *k == key => Some(s.as_str()),
            _ => None,
        })
    }

    /// Wall-clock end that never precedes the start.
    fn end_now(&mut self) {
        self.end_ns = unix_now_ns().max(self.start_ns);
    }

    fn end_with(&mut self, status: u8, reason: Option<&str>) {
        self.status = status;
        if let Some(r) = reason {
            self.set_str(AttrKey::Reason, r);
        }
        self.end_now();
    }
}

// ---------------------------------------------------------------------------------------------
// Recorder
// ---------------------------------------------------------------------------------------------

struct Inner {
    ring: VecDeque<SpanData>,
    /// Open egress spans in strictly increasing handle order.
    open: VecDeque<(u64, Box<SpanData>)>,
}

/// Bounded span sink shared by routing (producer) and the exporter thread (consumer).
pub struct TraceRecorder {
    inner: Mutex<Inner>,
    ids: IdGen,
    dropped: Arc<AtomicU64>,
    threshold: u64,
    ring_cap: usize,
    open_cap: usize,
    open_max_age_ns: AtomicU64,
}

impl TraceRecorder {
    pub fn new(ratio: f64, dropped: Arc<AtomicU64>) -> Arc<TraceRecorder> {
        Self::with_caps(ratio, dropped, RING_CAP, OPEN_CAP)
    }

    pub fn with_caps(
        ratio: f64,
        dropped: Arc<AtomicU64>,
        ring_cap: usize,
        open_cap: usize,
    ) -> Arc<TraceRecorder> {
        Arc::new(TraceRecorder {
            inner: Mutex::new(Inner {
                ring: VecDeque::new(),
                open: VecDeque::new(),
            }),
            ids: IdGen::new(),
            dropped,
            threshold: sampler_threshold(ratio),
            ring_cap: ring_cap.max(1),
            open_cap: open_cap.max(1),
            open_max_age_ns: AtomicU64::new(OPEN_MAX_AGE_NS),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn push_ring(&self, g: &mut Inner, span: SpanData) {
        if g.ring.len() >= self.ring_cap {
            g.ring.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        g.ring.push_back(span);
    }

    fn push_finished(&self, spans: Vec<SpanData>) {
        let mut g = self.lock();
        for s in spans {
            self.push_ring(&mut g, s);
        }
    }

    /// Ends a removed open span and moves it to the ring (only a ring overflow is a drop).
    #[inline(never)]
    fn close_open(&self, g: &mut Inner, mut span: Box<SpanData>, status: u8, reason: Option<&str>) {
        span.end_with(status, reason);
        self.push_ring(g, *span);
    }

    /// Ends a span the host never ended: UNSET with reason `unfinished`, exported as usual.
    fn end_unfinished(&self, g: &mut Inner, span: Box<SpanData>) {
        self.close_open(g, span, STATUS_UNSET, Some(REASON_UNFINISHED));
    }

    /// Ends open egress spans older than the lifetime (oldest first). Run on the flush tick.
    pub fn reap_open(&self, now_ns: u64) {
        let cutoff = now_ns.saturating_sub(self.open_max_age_ns.load(Ordering::Relaxed));
        let mut g = self.lock();
        while g.open.front().map_or(false, |e| e.1.start_ns < cutoff) {
            if let Some((_, span)) = g.open.pop_front() {
                self.end_unfinished(&mut g, span);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_open_max_age_ns(&self, ns: u64) {
        self.open_max_age_ns.store(ns, Ordering::Relaxed);
    }

    /// Registers an open egress span and returns its handle (0 only past 2^53, unreachable).
    fn open_insert(&self, span: SpanData) -> u64 {
        let mut g = self.lock();
        // Taken under the lock so `open` stays in increasing handle order.
        let h = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed);
        if h >= MAX_HANDLE {
            return 0;
        }
        if g.open.len() >= self.open_cap {
            if let Some((_, old)) = g.open.pop_front() {
                self.end_unfinished(&mut g, old);
            }
        }
        g.open.push_back((h, Box::new(span)));
        h
    }

    /// Ends the open egress span `handle` (OK or ERROR with reason `publish_failure`) and moves
    /// it to the ring. Zero, unknown, evicted and repeated handles are no-ops.
    pub fn end_egress(&self, handle: u64, ok: bool) {
        if handle == 0 {
            return;
        }
        let mut g = self.lock();
        let idx = match g.open.binary_search_by_key(&handle, |e| e.0) {
            Ok(i) => i,
            Err(_) => return,
        };
        if let Some((_, span)) = g.open.remove(idx) {
            let (status, reason) = if ok {
                (STATUS_OK, None)
            } else {
                (STATUS_ERROR, Some(REASON_PUBLISH_FAILURE))
            };
            self.close_open(&mut g, span, status, reason);
        }
    }

    /// Removes and returns at most `max` finished spans, oldest first.
    pub fn drain(&self, max: usize) -> Vec<SpanData> {
        let mut g = self.lock();
        let n = max.min(g.ring.len());
        g.ring.drain(..n).collect()
    }

    pub fn ring_len(&self) -> usize {
        self.lock().ring.len()
    }

    pub fn open_len(&self) -> usize {
        self.lock().open.len()
    }

    /// Spans (or export batches) dropped before delivery.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn dropped_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.dropped)
    }

    #[cfg(test)]
    pub(crate) fn poison_for_test(&self) {
        let _g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        panic!("poison the recorder lock");
    }

    /// Starts the per-message builder. A valid incoming `traceparent` decides sampling and
    /// parentage; otherwise a new root is sampled by the ratio and any `tracestate` is discarded.
    pub fn begin_message(
        self: &Arc<Self>,
        source_broker: &str,
        source_protocol: &str,
        source_topic: &str,
        payload_len: usize,
        traceparent: Option<&str>,
        tracestate: Option<&str>,
    ) -> MessageTrace {
        let (trace_id, parent_id, sampled, trace_state) = match traceparent.and_then(parse_traceparent)
        {
            Some(p) => {
                let ts = tracestate.filter(|t| valid_tracestate(t)).map(Arc::<str>::from);
                (p.trace_id, Some(p.parent_id), p.sampled, ts)
            }
            None => {
                let id = self.ids.trace_id();
                (id, None, sampled_by_ratio(&id, self.threshold), None)
            }
        };
        let mut msg = MessageTrace {
            rec: Arc::clone(self),
            trace_id,
            sampled,
            trace_state,
            ingress: None,
            route: None,
            done: Vec::new(),
            source_broker: String::new(),
            source_topic: String::new(),
            body_size: payload_len as u64,
            blocked: false,
            finished: false,
        };
        if sampled {
            let mut sp = SpanData::new(
                "ingress",
                KIND_CONSUMER,
                trace_id,
                self.ids.span_id(),
                parent_id,
                msg.trace_state.clone(),
            );
            sp.set_str(AttrKey::SourceBroker, source_broker);
            sp.set_str(AttrKey::MessagingSystem, messaging_system(source_protocol));
            sp.set_str(AttrKey::DestinationName, source_topic);
            sp.set_size(msg.body_size);
            msg.ingress = Some(sp);
            msg.source_broker.push_str(source_broker);
            msg.source_topic.push_str(source_topic);
        }
        msg
    }
}

/// Sampler settings parsed next to the traces exporter configuration (kept out of `OtlpConfig`,
/// which derives `Eq`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TraceSettings {
    pub ratio: f64,
}

impl Default for TraceSettings {
    fn default() -> Self {
        TraceSettings { ratio: 1.0 }
    }
}

// ---------------------------------------------------------------------------------------------
// Per-message builder
// ---------------------------------------------------------------------------------------------

/// Owned by one `route()` call. Spans accumulate locally; finished spans reach the ring with a
/// single lock acquisition in [`MessageTrace::finish`] (also run on drop). An unsampled message
/// creates no span objects at all.
pub struct MessageTrace {
    rec: Arc<TraceRecorder>,
    trace_id: [u8; 16],
    sampled: bool,
    trace_state: Option<Arc<str>>,
    ingress: Option<SpanData>,
    route: Option<SpanData>,
    done: Vec<SpanData>,
    source_broker: String,
    source_topic: String,
    body_size: u64,
    blocked: bool,
    finished: bool,
}

impl MessageTrace {
    pub fn is_sampled(&self) -> bool {
        self.sampled
    }

    pub fn trace_id(&self) -> [u8; 16] {
        self.trace_id
    }

    fn recording(&self) -> bool {
        self.sampled && !self.blocked && !self.finished
    }

    /// The ingress firewall refused the message: only an ERROR ingress span is recorded.
    pub fn block_at_ingress(&mut self, action: &str) {
        if let Some(i) = self.ingress.as_mut() {
            i.status = STATUS_ERROR;
            i.set_str(AttrKey::Reason, action);
        }
        self.blocked = true;
    }

    /// Starts the `route` span (after the ingress firewall passed).
    pub fn begin_route(&mut self) {
        if !self.recording() || self.route.is_some() {
            return;
        }
        let parent = self.ingress.as_ref().map(|i| i.span_id);
        let mut sp = SpanData::new(
            "route",
            KIND_INTERNAL,
            self.trace_id,
            self.rec.ids.span_id(),
            parent,
            self.trace_state.clone(),
        );
        sp.set_str(AttrKey::SourceBroker, &self.source_broker);
        sp.set_str(AttrKey::DestinationName, &self.source_topic);
        sp.set_size(self.body_size);
        self.route = Some(sp);
    }

    /// Records the route outcome: status plus `postoffice.reason`.
    pub fn mark(&mut self, reason: &str, error: bool) {
        if let Some(r) = self.route.as_mut() {
            r.status = if error { STATUS_ERROR } else { STATUS_OK };
            r.set_str(AttrKey::Reason, reason);
        }
    }

    fn egress_span(
        &self,
        span_id: [u8; 8],
        route_id: &str,
        target_broker: &str,
        target_protocol: &str,
        target_topic: &str,
        size: usize,
    ) -> SpanData {
        let parent = self
            .route
            .as_ref()
            .or(self.ingress.as_ref())
            .map(|s| s.span_id);
        let mut sp = SpanData::new(
            "egress",
            KIND_PRODUCER,
            self.trace_id,
            span_id,
            parent,
            self.trace_state.clone(),
        );
        sp.set_str(AttrKey::RouteId, route_id);
        sp.set_str(AttrKey::SourceBroker, &self.source_broker);
        sp.set_str(AttrKey::TargetBroker, target_broker);
        sp.set_str(AttrKey::MessagingSystem, messaging_system(target_protocol));
        sp.set_str(AttrKey::DestinationName, target_topic);
        sp.set_size(size as u64);
        sp
    }

    /// Starts an egress span for one matched target. Returns `(handle, traceparent,
    /// tracestate)`: the handle completes the span through [`TraceRecorder::end_egress`] (0 when
    /// unsampled), the traceparent carries the egress span-id with flag `01` or `00`, and the
    /// tracestate is the valid incoming one, passed through.
    pub fn start_egress(
        &mut self,
        route_id: &str,
        target_broker: &str,
        target_protocol: &str,
        target_topic: &str,
        size: usize,
    ) -> (u64, String, Option<String>) {
        let span_id = self.rec.ids.span_id();
        let tracestate = self.trace_state.as_deref().map(str::to_string);
        let tp = format_traceparent(&self.trace_id, &span_id, self.sampled);
        if !self.recording() {
            return (0, tp, tracestate);
        }
        let sp = self.egress_span(span_id, route_id, target_broker, target_protocol, target_topic, size);
        (self.rec.open_insert(sp), tp, tracestate)
    }

    /// An egress that failed before any publish: started and ended at once with ERROR.
    pub fn fail_egress(
        &mut self,
        route_id: &str,
        target_broker: &str,
        target_protocol: &str,
        target_topic: &str,
        size: usize,
        reason: &str,
    ) {
        if !self.recording() {
            return;
        }
        let span_id = self.rec.ids.span_id();
        let mut sp = self.egress_span(span_id, route_id, target_broker, target_protocol, target_topic, size);
        sp.end_with(STATUS_ERROR, Some(reason));
        self.done.push(sp);
    }

    /// Ends the route and ingress spans and hands every finished span to the ring. Idempotent.
    pub fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if !self.sampled {
            return;
        }
        let mut out = std::mem::take(&mut self.done);
        if let Some(mut r) = self.route.take() {
            r.end_now();
            out.push(r);
        }
        if let Some(mut i) = self.ingress.take() {
            i.end_now();
            out.push(i);
        }
        self.rec.push_finished(out);
    }
}

impl Drop for MessageTrace {
    fn drop(&mut self) {
        self.finish();
    }
}

// ---------------------------------------------------------------------------------------------
// OTLP/HTTP JSON encoder (C8)
// ---------------------------------------------------------------------------------------------

fn push_quoted(out: &mut String, s: &str) {
    crate::json::write_escaped_str(out, s);
}

fn push_hex_field(out: &mut String, name: &str, bytes: &[u8]) {
    out.push('"');
    out.push_str(name);
    out.push_str("\":\"");
    push_hex(out, bytes);
    out.push_str("\",");
}

fn push_nanos_field(out: &mut String, name: &str, v: u64) {
    out.push('"');
    out.push_str(name);
    out.push_str("\":\"");
    push_u64(out, v);
    out.push_str("\",");
}

fn push_span(out: &mut String, s: &SpanData) {
    out.push('{');
    push_hex_field(out, "traceId", &s.trace_id);
    push_hex_field(out, "spanId", &s.span_id);
    if let Some(p) = &s.parent_id {
        push_hex_field(out, "parentSpanId", p);
    }
    if let Some(ts) = &s.trace_state {
        out.push_str("\"traceState\":");
        push_quoted(out, ts);
        out.push(',');
    }
    out.push_str("\"name\":");
    push_quoted(out, s.name);
    out.push_str(",\"kind\":");
    push_u64(out, s.kind as u64);
    out.push(',');
    push_nanos_field(out, "startTimeUnixNano", s.start_ns);
    push_nanos_field(out, "endTimeUnixNano", s.end_ns);
    out.push_str("\"attributes\":[");
    for (i, (k, v)) in s.attrs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        push_quoted(out, k.as_str());
        match v {
            AttrValue::Str(text) => {
                out.push_str(",\"value\":{\"stringValue\":");
                push_quoted(out, text);
            }
            AttrValue::Int(n) => {
                out.push_str(",\"value\":{\"intValue\":\"");
                push_u64(out, *n);
                out.push('"');
            }
        }
        out.push_str("}}");
    }
    out.push_str("],\"status\":{\"code\":");
    push_u64(out, s.status as u64);
    out.push_str("}}");
}

/// Encodes an `ExportTraceServiceRequest` as compact JSON: one `resourceSpans` entry, one
/// `scopeSpans` named `postoffice`, and the spans in input order (at most [`MAX_BATCH_SPANS`];
/// callers chunk). `None` when there is nothing to send. Never panics.
pub fn encode_trace_batch(
    spans: &[SpanData],
    resource_attributes: &[(String, String)],
) -> Option<Vec<u8>> {
    if spans.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(512 + spans.len() * 512);
    out.push_str("{\"resourceSpans\":[{\"resource\":{\"attributes\":[");
    for (i, (k, v)) in resource_attributes.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        push_quoted(&mut out, k);
        out.push_str(",\"value\":{\"stringValue\":");
        push_quoted(&mut out, v);
        out.push_str("}}");
    }
    out.push_str("]},\"scopeSpans\":[{\"scope\":{\"name\":\"postoffice\"},\"spans\":[");
    for (i, s) in spans.iter().take(MAX_BATCH_SPANS).enumerate() {
        if i > 0 {
            out.push(',');
        }
        push_span(&mut out, s);
    }
    out.push_str("]}]}]}");
    Some(out.into_bytes())
}

#[cfg(test)]
mod tests;
