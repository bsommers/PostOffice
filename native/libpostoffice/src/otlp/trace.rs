//! RED skeleton: signatures only, bodies land in the GREEN commit.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;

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
        todo!()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttrValue {
    Str(String),
    Int(u64),
}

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

impl SpanData {
    pub fn attr_str(&self, _key: AttrKey) -> Option<&str> {
        todo!()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TraceParent {
    pub trace_id: [u8; 16],
    pub parent_id: [u8; 8],
    pub sampled: bool,
}

pub fn parse_traceparent(_s: &str) -> Option<TraceParent> {
    todo!()
}
pub fn format_traceparent(_t: &[u8; 16], _s: &[u8; 8], _sampled: bool) -> String {
    todo!()
}
pub fn valid_tracestate(_s: &str) -> bool {
    todo!()
}
pub fn sampler_threshold(_ratio: f64) -> u64 {
    todo!()
}
pub fn sampled_by_ratio(_t: &[u8; 16], _threshold: u64) -> bool {
    todo!()
}
pub fn hex_string(_b: &[u8]) -> String {
    todo!()
}
pub fn messaging_system(_p: &str) -> &str {
    todo!()
}

pub struct IdGen;
impl IdGen {
    pub fn new() -> IdGen {
        todo!()
    }
    pub fn trace_id(&self) -> [u8; 16] {
        todo!()
    }
    pub fn span_id(&self) -> [u8; 8] {
        todo!()
    }
}

pub struct TraceRecorder;
impl TraceRecorder {
    pub fn with_caps(_ratio: f64, _d: Arc<AtomicU64>, _ring: usize, _open: usize) -> Arc<Self> {
        todo!()
    }
    pub fn begin_message(
        self: &Arc<Self>,
        _source_broker: &str,
        _source_protocol: &str,
        _source_topic: &str,
        _payload_len: usize,
        _traceparent: Option<&str>,
        _tracestate: Option<&str>,
    ) -> MessageTrace {
        todo!()
    }
    pub fn end_egress(&self, _handle: u64, _ok: bool) {
        todo!()
    }
    pub fn drain(&self, _max: usize) -> Vec<SpanData> {
        todo!()
    }
    pub fn ring_len(&self) -> usize {
        todo!()
    }
    pub fn open_len(&self) -> usize {
        todo!()
    }
    pub fn dropped(&self) -> u64 {
        todo!()
    }
    #[cfg(test)]
    pub(crate) fn poison_for_test(&self) {
        todo!()
    }
}

pub struct MessageTrace;
impl MessageTrace {
    pub fn is_sampled(&self) -> bool {
        todo!()
    }
    pub fn block_at_ingress(&mut self, _action: &str) {
        todo!()
    }
    pub fn begin_route(&mut self) {
        todo!()
    }
    pub fn mark(&mut self, _reason: &str, _error: bool) {
        todo!()
    }
    pub fn start_egress(
        &mut self,
        _route_id: &str,
        _target_broker: &str,
        _target_protocol: &str,
        _target_topic: &str,
        _size: usize,
    ) -> (u64, String, Option<String>) {
        todo!()
    }
    pub fn fail_egress(
        &mut self,
        _route_id: &str,
        _target_broker: &str,
        _target_protocol: &str,
        _target_topic: &str,
        _size: usize,
        _reason: &str,
    ) {
        todo!()
    }
    pub fn finish(&mut self) {
        todo!()
    }
}

#[cfg(test)]
mod tests;
