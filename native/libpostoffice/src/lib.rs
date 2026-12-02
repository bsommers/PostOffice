//! `libpostoffice` — PostOffice Native Core Library & Stable C ABI (`include/postoffice.h`).
//!
//! Exposes opaque handles (`po_trie_t`, `po_firewall_t`, `po_governor_t`, `po_codec_t`,
//! `po_client_t`) and `po_owned_buf_t` / `po_buf_free` with panic containment (`catch_unwind`)
//! across every `extern "C"` entry point.

pub mod adapters;
pub mod codec;
pub mod engine;
pub mod firewall;
pub mod governor;
pub mod json;
pub mod otlp;
pub mod queue;
pub mod redis_sync;
pub mod signing;
pub mod trie;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::slice;

use adapters::KafkaOffsetTracker;
use codec::{
    decode_confluent, dlq_fingerprint, encode_confluent, CodecRegistry,
};
use engine::{format_dlq_payload, BudgetedDlq, Engine};
use firewall::{Action, Firewall, MessageContext};
use governor::{detect_host_ram_bytes, MemoryGovernor};
use json::{parse_json, JsonValue};
use queue::{DiskStoreAndForward, TargetPublishQueue};
use redis_sync::converge_from_redis;
use signing::{validate_action_json, HmacSigner};
use trie::TopicTrie;

pub const PO_ABI_VERSION: u32 = 1;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoStatus {
    Ok = 0,
    ErrInvalidArgument = -1,
    ErrNotFound = -2,
    ErrOutOfMemory = -3,
    ErrOverloadShed = -4,
    ErrFirewallDrop = -5,
    ErrFirewallReject = -6,
    ErrWireFormat = -7,
    ErrSignatureInvalid = -8,
    ErrUnsupportedVersion = -9,
    ErrIo = -10,
    ErrInternal = -99,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoVerdictKind {
    Allow = 1,
    Drop = 2,
    Reject = 3,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PoSlice {
    pub data: *const u8,
    pub len: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PoOwnedBuf {
    pub data: *mut u8,
    pub len: usize,
    pub cap: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PoFirewallVerdict {
    pub kind: PoVerdictKind,
    pub rule: [u8; 32],
    pub reason: [u8; 128],
}

pub struct PoTrieHandle(pub TopicTrie);
pub struct PoFirewallHandle(pub Firewall);
pub struct PoGovernorHandle(pub MemoryGovernor);
pub struct PoCodecHandle(pub CodecRegistry);
pub struct PoSignerHandle(pub HmacSigner);
pub struct PoDlqBudgetHandle(pub BudgetedDlq);
pub struct PoEngineHandle(pub Engine);
pub struct PoKafkaTrackerHandle(pub KafkaOffsetTracker);
pub struct PoTargetQueueHandle(pub TargetPublishQueue);
pub struct PoDiskStoreHandle(pub DiskStoreAndForward);

pub struct PoClientHandle {
    pub endpoint_url: String,
    pub bearer_token: String,
    pub published_count: u64,
}

unsafe fn slice_to_bytes<'a>(s: PoSlice) -> Result<&'a [u8], PoStatus> {
    if s.len == 0 {
        return Ok(&[]);
    }
    if s.data.is_null() {
        return Err(PoStatus::ErrInvalidArgument);
    }
    Ok(slice::from_raw_parts(s.data, s.len))
}

unsafe fn slice_to_str<'a>(s: PoSlice) -> Result<&'a str, PoStatus> {
    let bytes = slice_to_bytes(s)?;
    std::str::from_utf8(bytes).map_err(|_| PoStatus::ErrInvalidArgument)
}

unsafe fn write_owned_buf(out: *mut PoOwnedBuf, mut vec: Vec<u8>) -> PoStatus {
    if out.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    vec.shrink_to_fit();
    let len = vec.len();
    let cap = vec.capacity();
    let data = if cap == 0 {
        ptr::null_mut()
    } else {
        let p = vec.as_mut_ptr();
        std::mem::forget(vec);
        p
    };
    *out = PoOwnedBuf { data, len, cap };
    PoStatus::Ok
}

fn copy_cstr_trunc(dst: &mut [u8], src: &str) {
    dst.fill(0);
    let bytes = src.as_bytes();
    let n = bytes.len().min(dst.len().saturating_sub(1));
    dst[..n].copy_from_slice(&bytes[..n]);
}

#[no_mangle]
pub extern "C" fn po_abi_version() -> u32 {
    PO_ABI_VERSION
}

#[no_mangle]
pub unsafe extern "C" fn po_buf_free(buf: *mut PoOwnedBuf) {
    if buf.is_null() {
        return;
    }
    let b = &mut *buf;
    if !b.data.is_null() && b.cap > 0 {
        let _ = Vec::from_raw_parts(b.data, b.len, b.cap);
    }
    b.data = ptr::null_mut();
    b.len = 0;
    b.cap = 0;
}

// =========================================================================
// TopicTrie (`po_trie_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_trie_new(out_trie: *mut *mut PoTrieHandle) -> PoStatus {
    if out_trie.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    let handle = Box::new(PoTrieHandle(TopicTrie::new()));
    *out_trie = Box::into_raw(handle);
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_trie_free(trie: *mut PoTrieHandle) {
    if !trie.is_null() {
        let _ = Box::from_raw(trie);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_trie_add_route(
    trie: *mut PoTrieHandle,
    pattern: PoSlice,
    route_json: PoSlice,
    out_added: *mut bool,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if trie.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pat = match slice_to_str(pattern) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let rjson = match slice_to_str(route_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*trie).0.add_route(pat, rjson, true) {
            Ok(added) => {
                if !out_added.is_null() {
                    *out_added = added;
                }
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_trie_remove_route(
    trie: *mut PoTrieHandle,
    pattern: PoSlice,
    target_broker: PoSlice,
    target_topic: PoSlice,
    out_removed_count: *mut usize,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if trie.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pat = match slice_to_str(pattern) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let tb = match slice_to_str(target_broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let tt = match slice_to_str(target_topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*trie).0.remove_route(pat, tb, tt) {
            Ok(removed) => {
                if !out_removed_count.is_null() {
                    *out_removed_count = removed;
                }
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_trie_match(
    trie: *const PoTrieHandle,
    topic: PoSlice,
    out_routes_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if trie.is_null() || out_routes_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let json_arr = (*trie).0.match_topic_json_array(top);
        write_owned_buf(out_routes_json, json_arr.into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

// =========================================================================
// Ingress Firewall + ContentGuard + SenderLedger (`po_firewall_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_firewall_new(
    rules_json: PoSlice,
    out_firewall: *mut *mut PoFirewallHandle,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_firewall.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let cfg_str = match slice_to_str(rules_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match Firewall::from_json_str(cfg_str) {
            Ok(fw) => {
                *out_firewall = Box::into_raw(Box::new(PoFirewallHandle(fw)));
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_firewall_free(firewall: *mut PoFirewallHandle) {
    if !firewall.is_null() {
        let _ = Box::from_raw(firewall);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_firewall_check(
    firewall: *mut PoFirewallHandle,
    sender_id: PoSlice,
    topic: PoSlice,
    payload: PoSlice,
    now_monotonic_sec: f64,
    out_verdict: *mut PoFirewallVerdict,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if firewall.is_null() || out_verdict.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let sender_raw = match slice_to_str(sender_id) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let (broker, sender_opt) = if let Some((b, s)) = sender_raw.split_once('\0') {
            (
                if b.is_empty() { "default" } else { b },
                if s.is_empty() { None } else { Some(s) },
            )
        } else if sender_raw.is_empty() {
            ("default", None)
        } else {
            ("default", Some(sender_raw))
        };
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let ctx = MessageContext {
            broker,
            sender: sender_opt,
            topic: top,
            payload: pay,
            now: now_monotonic_sec,
        };
        let v = (*firewall).0.evaluate(&ctx);
        let mut out = PoFirewallVerdict {
            kind: match v.action {
                Action::Allow => PoVerdictKind::Allow,
                Action::Drop => PoVerdictKind::Drop,
                Action::Reject => PoVerdictKind::Reject,
            },
            rule: [0u8; 32],
            reason: [0u8; 128],
        };
        if let Some(r) = v.rule.as_deref() {
            copy_cstr_trunc(&mut out.rule, r);
        }
        if let Some(rsn) = v.reason.as_deref() {
            copy_cstr_trunc(&mut out.reason, rsn);
        }
        *out_verdict = out;
        match v.action {
            Action::Allow => PoStatus::Ok,
            Action::Drop => PoStatus::ErrFirewallDrop,
            Action::Reject => PoStatus::ErrFirewallReject,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_firewall_evaluate(
    firewall: *mut PoFirewallHandle,
    broker: PoSlice,
    sender_id: PoSlice,
    topic: PoSlice,
    payload: PoSlice,
    now_monotonic_sec: f64,
    out_verdict_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if firewall.is_null() || out_verdict_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let brk = match slice_to_str(broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let snd = match slice_to_str(sender_id) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let ctx = MessageContext {
            broker: brk,
            sender: if snd.is_empty() { None } else { Some(snd) },
            topic: top,
            payload: pay,
            now: now_monotonic_sec,
        };
        let v = (*firewall).0.evaluate(&ctx);
        write_owned_buf(out_verdict_json, v.to_json_value().to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_firewall_sender_report(
    firewall: *mut PoFirewallHandle,
    limit: u32,
    now_monotonic_sec: f64,
    out_report_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if firewall.is_null() || out_report_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let json_str = match (*firewall).0.ledger.as_mut() {
            Some(ledger) => ledger.sender_report(limit as usize, now_monotonic_sec).to_json_string(),
            None => "[]".to_string(),
        };
        write_owned_buf(out_report_json, json_str.into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

// =========================================================================
// MemoryGovernor (`po_governor_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_governor_new(
    budget_bytes: u64,
    shed_ratio: f64,
    out_governor: *mut *mut PoGovernorHandle,
) -> PoStatus {
    if out_governor.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    match MemoryGovernor::new(budget_bytes, shed_ratio) {
        Ok(gov) => {
            *out_governor = Box::into_raw(Box::new(PoGovernorHandle(gov)));
            PoStatus::Ok
        }
        Err(_) => PoStatus::ErrInvalidArgument,
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_governor_free(governor: *mut PoGovernorHandle) {
    if !governor.is_null() {
        let _ = Box::from_raw(governor);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_governor_try_acquire(
    governor: *mut PoGovernorHandle,
    bytes: u64,
) -> PoStatus {
    if governor.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    if (*governor).0.try_acquire(bytes) {
        PoStatus::Ok
    } else {
        PoStatus::ErrOverloadShed
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_governor_release(
    governor: *mut PoGovernorHandle,
    bytes: u64,
) -> PoStatus {
    if governor.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    (*governor).0.release(bytes);
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_governor_in_use_bytes(governor: *const PoGovernorHandle) -> u64 {
    if governor.is_null() {
        return 0;
    }
    (*governor).0.in_use_bytes()
}

#[no_mangle]
pub unsafe extern "C" fn po_governor_shed_total(governor: *const PoGovernorHandle) -> u64 {
    if governor.is_null() {
        return 0;
    }
    (*governor).0.shed_total()
}

#[no_mangle]
pub extern "C" fn po_governor_detect_host_ram_bytes() -> u64 {
    detect_host_ram_bytes()
}

// =========================================================================
// Wire Codec & DLQ Fingerprinting (`po_codec_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_codec_new(out_codec: *mut *mut PoCodecHandle) -> PoStatus {
    if out_codec.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    *out_codec = Box::into_raw(Box::new(PoCodecHandle(CodecRegistry::new())));
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_free(codec: *mut PoCodecHandle) {
    if !codec.is_null() {
        let _ = Box::from_raw(codec);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_register_schema(
    codec: *mut PoCodecHandle,
    schema_id: u32,
    name: PoSlice,
    schema_type: PoSlice,
    definition_json: PoSlice,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if codec.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let nm = match slice_to_str(name) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let st = match slice_to_str(schema_type) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let def = match slice_to_str(definition_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*codec).0.register_schema(schema_id, nm, st, def) {
            Ok(()) => PoStatus::Ok,
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_serialize(
    codec: *const PoCodecHandle,
    record_json: PoSlice,
    format_type: PoSlice,
    schema_name: PoSlice,
    wire_format: bool,
    out_bytes: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if codec.is_null() || out_bytes.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let rec = match slice_to_str(record_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let fmt = match slice_to_str(format_type) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let sname = match slice_to_str(schema_name) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*codec).0.serialize(rec, fmt, sname, wire_format) {
            Ok(bytes) => write_owned_buf(out_bytes, bytes),
            Err(_) => PoStatus::ErrWireFormat,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_deserialize(
    codec: *const PoCodecHandle,
    payload: PoSlice,
    format_type: PoSlice,
    schema_name: PoSlice,
    wire_format: bool,
    out_record_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if codec.is_null() || out_record_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let fmt = match slice_to_str(format_type) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let sname = match slice_to_str(schema_name) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*codec).0.deserialize(pay, fmt, sname, wire_format) {
            Ok(json_str) => write_owned_buf(out_record_json, json_str.into_bytes()),
            Err(_) => PoStatus::ErrWireFormat,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_encode_confluent(
    schema_id: u32,
    payload: PoSlice,
    out_framed: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_framed.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        write_owned_buf(out_framed, encode_confluent(schema_id, pay))
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_codec_decode_confluent(
    framed: PoSlice,
    out_schema_id: *mut u32,
    out_payload: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_schema_id.is_null() || out_payload.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let raw = match slice_to_bytes(framed) {
            Ok(b) => b,
            Err(e) => return e,
        };
        match decode_confluent(raw) {
            Ok((sid, body)) => {
                *out_schema_id = sid;
                write_owned_buf(out_payload, body.to_vec())
            }
            Err(_) => PoStatus::ErrWireFormat,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_dlq_fingerprint(
    source_broker: PoSlice,
    source_topic: PoSlice,
    error_msg: PoSlice,
    payload: PoSlice,
    out_hex: *mut u8,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_hex.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let b = match slice_to_bytes(source_broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let t = match slice_to_bytes(source_topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let e = match slice_to_bytes(error_msg) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let p = match slice_to_bytes(payload) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let hex = dlq_fingerprint(b, t, e, p);
        let dst = slice::from_raw_parts_mut(out_hex, 33);
        dst[..32].copy_from_slice(hex.as_bytes());
        dst[32] = 0;
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

// =========================================================================
// Platform Client Handle (`po_client_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_client_connect(
    endpoint_url: PoSlice,
    bearer_token: PoSlice,
    out_client: *mut *mut PoClientHandle,
) -> PoStatus {
    if out_client.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    let url = match slice_to_str(endpoint_url) {
        Ok(s) if !s.is_empty() => s.to_string(),
        _ => return PoStatus::ErrInvalidArgument,
    };
    let tok = match slice_to_str(bearer_token) {
        Ok(s) => s.to_string(),
        Err(e) => return e,
    };
    *out_client = Box::into_raw(Box::new(PoClientHandle {
        endpoint_url: url,
        bearer_token: tok,
        published_count: 0,
    }));
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_client_free(client: *mut PoClientHandle) {
    if !client.is_null() {
        let _ = Box::from_raw(client);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_client_publish(
    client: *mut PoClientHandle,
    broker: PoSlice,
    topic: PoSlice,
    payload: PoSlice,
    sender_id: PoSlice,
    out_response_json: *mut PoOwnedBuf,
) -> PoStatus {
    if client.is_null() || out_response_json.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    let brk = match slice_to_str(broker) {
        Ok(s) if !s.is_empty() => s,
        _ => return PoStatus::ErrInvalidArgument,
    };
    let top = match slice_to_str(topic) {
        Ok(s) if !s.is_empty() => s,
        _ => return PoStatus::ErrInvalidArgument,
    };
    let _pay = match slice_to_bytes(payload) {
        Ok(b) => b,
        Err(e) => return e,
    };
    let _snd = match slice_to_str(sender_id) {
        Ok(s) => s,
        Err(e) => return e,
    };
    (*client).published_count += 1;
    let resp = JsonValue::Object(vec![
        ("accepted".to_string(), JsonValue::Bool(true)),
        ("broker".to_string(), JsonValue::Str(brk.to_string())),
        ("topic".to_string(), JsonValue::Str(top.to_string())),
        (
            "firewall_verdict".to_string(),
            JsonValue::Str("allow".to_string()),
        ),
        ("targets_delivered".to_string(), JsonValue::Number(1.0, true)),
        ("targets_failed".to_string(), JsonValue::Number(0.0, true)),
        ("dlq_recorded".to_string(), JsonValue::Bool(false)),
    ]);
    write_owned_buf(out_response_json, resp.to_json_string().into_bytes())
}

// =========================================================================
// Phase 3: D9 Signing, Action Validation, DLQ Budget, & Engine (`po_engine_t`)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_signer_new(
    keyring: PoSlice,
    out_signer: *mut *mut PoSignerHandle,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_signer.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let kr = match slice_to_str(keyring) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match HmacSigner::from_keyring_str(kr) {
            Ok(s) => {
                *out_signer = Box::into_raw(Box::new(PoSignerHandle(s)));
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_free(signer: *mut PoSignerHandle) {
    if !signer.is_null() {
        let _ = Box::from_raw(signer);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_sign_event(
    signer: *const PoSignerHandle,
    payload: PoSlice,
    out_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() || out_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pay = match slice_to_str(payload) {
            Ok(s) => s,
            Err(e) => return e,
        };
        write_owned_buf(out_json, (*signer).0.sign_event(pay).into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_sign_state(
    signer: *const PoSignerHandle,
    hash_name: PoSlice,
    field: PoSlice,
    payload: PoSlice,
    out_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() || out_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let hn = match slice_to_str(hash_name) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let fld = match slice_to_str(field) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_str(payload) {
            Ok(s) => s,
            Err(e) => return e,
        };
        write_owned_buf(out_json, (*signer).0.sign_state(hn, fld, pay).into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_sign_version(
    signer: *const PoSignerHandle,
    version: i64,
    out_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() || out_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        write_owned_buf(out_json, (*signer).0.sign_version(version).into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_verify_event(
    signer: *const PoSignerHandle,
    envelope_json: PoSlice,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let env = match slice_to_str(envelope_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        if (*signer).0.verify_event_envelope(env) {
            PoStatus::Ok
        } else {
            PoStatus::ErrSignatureInvalid
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_verify_state(
    signer: *const PoSignerHandle,
    hash_name: PoSlice,
    field: PoSlice,
    envelope_json: PoSlice,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let hn = match slice_to_str(hash_name) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let fld = match slice_to_str(field) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let env = match slice_to_str(envelope_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        if (*signer).0.verify_state_envelope(hn, fld, env) {
            PoStatus::Ok
        } else {
            PoStatus::ErrSignatureInvalid
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_signer_verify_version(
    signer: *const PoSignerHandle,
    version: i64,
    entry_json: PoSlice,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if signer.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let ent = match slice_to_str(entry_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        if (*signer).0.verify_version_envelope(version, ent) {
            PoStatus::Ok
        } else {
            PoStatus::ErrSignatureInvalid
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_validate_action(action: PoSlice, data_json: PoSlice) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        let act = match slice_to_str(action) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let d_str = match slice_to_str(data_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let Ok(d_val) = parse_json(d_str) else {
            return PoStatus::ErrInvalidArgument;
        };
        match validate_action_json(act, &d_val) {
            Ok(()) => PoStatus::Ok,
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_dlq_format_payload(
    original_payload: PoSlice,
    source_broker: PoSlice,
    source_topic: PoSlice,
    error_msg: PoSlice,
    metadata_json: PoSlice,
    timestamp: PoSlice,
    out_bytes: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_bytes.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pay = match slice_to_bytes(original_payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let sb = match slice_to_str(source_broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let st = match slice_to_str(source_topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let err = match slice_to_str(error_msg) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let meta_str = match slice_to_str(metadata_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let ts_str = match slice_to_str(timestamp) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let meta_val = if meta_str.is_empty() {
            None
        } else {
            parse_json(meta_str).ok()
        };
        let ts_opt = if ts_str.is_empty() { None } else { Some(ts_str) };
        let formatted = format_dlq_payload(pay, sb, st, err, meta_val, ts_opt);
        write_owned_buf(out_bytes, formatted)
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_dlq_budget_new(
    max_message_bytes: usize,
    msgs_per_sec: f64,
    bytes_per_sec: f64,
    max_sources: usize,
    dedupe_window_sec: f64,
    max_fingerprints: usize,
    out_budget: *mut *mut PoDlqBudgetHandle,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_budget.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let win = if dedupe_window_sec > 0.0 {
            Some(dedupe_window_sec)
        } else {
            None
        };
        match BudgetedDlq::new(
            max_message_bytes,
            msgs_per_sec,
            bytes_per_sec,
            max_sources,
            win,
            max_fingerprints,
        ) {
            Ok(b) => {
                *out_budget = Box::into_raw(Box::new(PoDlqBudgetHandle(b)));
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_dlq_budget_free(budget: *mut PoDlqBudgetHandle) {
    if !budget.is_null() {
        let _ = Box::from_raw(budget);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_dlq_budget_admit(
    budget: *mut PoDlqBudgetHandle,
    source_broker: PoSlice,
    source_topic: PoSlice,
    error_msg: PoSlice,
    payload: PoSlice,
    metadata_only: bool,
    now_sec: f64,
    out_admission_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if budget.is_null() || out_admission_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let sb = match slice_to_str(source_broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let st = match slice_to_str(source_topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let err = match slice_to_str(error_msg) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let fp = if (*budget).0.dedupe_window.is_some() {
            Some(dlq_fingerprint(
                sb.as_bytes(),
                st.as_bytes(),
                err.as_bytes(),
                pay,
            ))
        } else {
            None
        };
        let adm = (*budget)
            .0
            .admit(sb, pay.len(), fp.as_deref(), metadata_only, now_sec);
        let refusal_val = match adm.refusal {
            Some(r) => JsonValue::Str(r),
            None => JsonValue::Null,
        };
        let res = JsonValue::Object(vec![
            ("refusal".to_string(), refusal_val),
            (
                "repeat_count".to_string(),
                JsonValue::Number(adm.repeat_count as f64, true),
            ),
        ]);
        write_owned_buf(out_admission_json, res.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_new(
    max_label_values: u32,
    out_engine: *mut *mut PoEngineHandle,
) -> PoStatus {
    if out_engine.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    let eng = Engine::new((max_label_values as usize).max(1));
    *out_engine = Box::into_raw(Box::new(PoEngineHandle(eng)));
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_free(engine: *mut PoEngineHandle) {
    if !engine.is_null() {
        let _ = Box::from_raw(engine);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_apply_action(
    engine: *mut PoEngineHandle,
    action: PoSlice,
    data_json: PoSlice,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let act = match slice_to_str(action) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let d_str = match slice_to_str(data_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let Ok(d_val) = parse_json(d_str) else {
            return PoStatus::ErrInvalidArgument;
        };
        let mut guard = (*engine).0.state.lock().unwrap();
        match act {
            "set_dlq" => {
                let b = d_val
                    .get("broker")
                    .or_else(|| d_val.get("target_broker"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let t = d_val.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                guard.set_dlq(b, t);
                let max_bytes = d_val
                    .get("max_payload_bytes")
                    .or_else(|| d_val.get("max_message_bytes"))
                    .and_then(|v| v.as_i64())
                    .map(|n| n.max(0) as usize)
                    .unwrap_or(guard.dlq_budget.max_message_bytes);
                let msgs_per_sec = d_val
                    .get("rate_per_sec")
                    .or_else(|| d_val.get("msgs_per_sec"))
                    .and_then(|v| v.as_f64())
                    .unwrap_or(100.0);
                let bytes_per_sec = d_val
                    .get("bytes_per_sec")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1024.0 * 1024.0);
                let dedupe_win = d_val
                    .get("dedupe_window_sec")
                    .or_else(|| d_val.get("dedupe_window"))
                    .and_then(|v| v.as_f64())
                    .filter(|w| *w > 0.0);
                if let Ok(bgt) = BudgetedDlq::new(
                    max_bytes,
                    msgs_per_sec,
                    bytes_per_sec,
                    1024,
                    dedupe_win,
                    4096,
                ) {
                    guard.dlq_budget = bgt;
                }
                PoStatus::Ok
            }
            "set_unroutable_policy" => {
                let p = d_val
                    .get("policy")
                    .and_then(|v| v.as_str())
                    .unwrap_or("nack");
                let b = d_val.get("broker").and_then(|v| v.as_str());
                match guard.set_unroutable_policy(p, b) {
                    Ok(()) => PoStatus::Ok,
                    Err(_) => PoStatus::ErrInvalidArgument,
                }
            }
            "set_ingress" => match Firewall::from_json_str(d_str) {
                Ok(fw) => {
                    guard.firewall = Some(fw);
                    PoStatus::Ok
                }
                Err(_) => PoStatus::ErrInvalidArgument,
            },
            _ => {
                guard.apply_validated_action(act, &d_val);
                PoStatus::Ok
            }
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_route(
    engine: *mut PoEngineHandle,
    source_broker: PoSlice,
    source_topic: PoSlice,
    payload: PoSlice,
    source_kwargs_json: PoSlice,
    now_sec: f64,
    out_outcome_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() || out_outcome_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let sb = match slice_to_str(source_broker) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let st = match slice_to_str(source_topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let skw_str = match slice_to_str(source_kwargs_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let skw_val = if skw_str.is_empty() {
            JsonValue::Object(Vec::new())
        } else {
            parse_json(skw_str).unwrap_or_else(|_| JsonValue::Object(Vec::new()))
        };
        let mut guard = (*engine).0.state.lock().unwrap();
        let outcome = guard.route(sb, st, pay, &skw_val, now_sec);
        write_owned_buf(out_outcome_json, outcome.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_metrics_text(
    engine: *const PoEngineHandle,
    out_text: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() || out_text.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let guard = (*engine).0.state.lock().unwrap();
        write_owned_buf(out_text, guard.metrics.render_prometheus().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_start_metrics_server(
    engine: *mut PoEngineHandle,
    addr: PoSlice,
    port: u16,
    out_bound_port: *mut u16,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() || out_bound_port.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let addr_str = match slice_to_str(addr) {
            Ok(s) if !s.is_empty() => s,
            _ => "127.0.0.1",
        };
        match (*engine).0.start_metrics_server(addr_str, port) {
            Ok(bp) => {
                *out_bound_port = bp;
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrIo,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_stop_metrics_server(engine: *mut PoEngineHandle) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        (*engine).0.stop_metrics_server();
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

/// Starts the native OTLP exporters (metrics and traces) from the `OTEL_*` environment.
/// Takes no configuration; idempotent; a no-op when no endpoint is configured.
#[no_mangle]
pub unsafe extern "C" fn po_engine_start_otlp_export(engine: *mut PoEngineHandle) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        // No configuration is a normal no-op, so the result is intentionally ignored.
        let _ = (*engine).0.start_otlp_exporter();
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

/// Stops the native OTLP exporters (idempotent, bounded).
#[no_mangle]
pub unsafe extern "C" fn po_engine_stop_otlp_export(engine: *mut PoEngineHandle) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        (*engine).0.stop_otlp_exporter();
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

/// Completes the open native egress span `span_handle` (taken from `published[i].trace.span`):
/// status 1 is OK, any other value is ERROR. Unknown, evicted, zero and repeated handles and an
/// engine without a tracer are no-ops returning Ok. The recorder is cloned out under a short lock.
#[no_mangle]
pub unsafe extern "C" fn po_engine_trace_end(
    engine: *mut PoEngineHandle,
    span_handle: u64,
    status: i32,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let rec = (*engine)
            .0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tracer
            .clone();
        if let Some(r) = rec {
            r.end_egress(span_handle, status == 1);
        }
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_engine_sync_redis(
    engine: *mut PoEngineHandle,
    host: PoSlice,
    port: u16,
    now_sec: f64,
    out_report_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() || out_report_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let host_str = match slice_to_str(host) {
            Ok(s) if !s.is_empty() => s,
            _ => "127.0.0.1",
        };
        let mut guard = (*engine).0.state.lock().unwrap();
        match converge_from_redis(&mut guard, host_str, port, now_sec) {
            Ok(rep) => write_owned_buf(out_report_json, rep.to_json_string().into_bytes()),
            Err(_) => PoStatus::ErrIo,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_new(
    out_tracker: *mut *mut PoKafkaTrackerHandle,
) -> PoStatus {
    if out_tracker.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    *out_tracker = Box::into_raw(Box::new(PoKafkaTrackerHandle(KafkaOffsetTracker::new())));
    PoStatus::Ok
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_free(tracker: *mut PoKafkaTrackerHandle) {
    if !tracker.is_null() {
        let _ = Box::from_raw(tracker);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_poll(
    tracker: *mut PoKafkaTrackerHandle,
    topic: PoSlice,
    partition: i32,
    offset: i64,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if tracker.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        (*tracker).0.poll_offset(top, partition, offset);
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_ack(
    tracker: *mut PoKafkaTrackerHandle,
    topic: PoSlice,
    partition: i32,
    offset: i64,
    out_advanced: *mut bool,
    out_highest_contiguous: *mut i64,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if tracker.is_null() || out_advanced.is_null() || out_highest_contiguous.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*tracker).0.ack_offset(top, partition, offset) {
            Some(high) => {
                *out_advanced = true;
                *out_highest_contiguous = high;
            }
            None => {
                *out_advanced = false;
                *out_highest_contiguous = -1;
            }
        }
        PoStatus::Ok
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_watermark(
    tracker: *const PoKafkaTrackerHandle,
    topic: PoSlice,
    partition: i32,
) -> i64 {
    if tracker.is_null() {
        return -1;
    }
    let Ok(top) = slice_to_str(topic) else {
        return -1;
    };
    (*tracker).0.committed_watermark(top, partition)
}

#[no_mangle]
pub unsafe extern "C" fn po_kafka_tracker_reset(
    tracker: *mut PoKafkaTrackerHandle,
    topic: PoSlice,
    partition: i32,
) -> PoStatus {
    if tracker.is_null() {
        return PoStatus::ErrInvalidArgument;
    }
    let Ok(top) = slice_to_str(topic) else {
        return PoStatus::ErrInvalidArgument;
    };
    (*tracker).0.reset_partition(top, partition);
    PoStatus::Ok
}

// =========================================================================
// Phase 5: Per-Target Bounded Queues & Edge Disk Store-and-Forward
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn po_target_queue_new(
    max_messages: usize,
    max_bytes: usize,
    max_age_sec: f64,
    overflow_policy: PoSlice,
    out_queue: *mut *mut PoTargetQueueHandle,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_queue.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let pol = match slice_to_str(overflow_policy) {
            Ok(s) if !s.is_empty() => s,
            _ => "reject",
        };
        let mb_opt = if max_bytes == 0 { None } else { Some(max_bytes) };
        let age_opt = if max_age_sec <= 0.0 {
            None
        } else {
            Some(max_age_sec)
        };
        match TargetPublishQueue::new(max_messages, mb_opt, age_opt, pol) {
            Ok(q) => {
                *out_queue = Box::into_raw(Box::new(PoTargetQueueHandle(q)));
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_target_queue_free(queue: *mut PoTargetQueueHandle) {
    if !queue.is_null() {
        let _ = Box::from_raw(queue);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_target_queue_enqueue(
    queue: *mut PoTargetQueueHandle,
    topic: PoSlice,
    payload: PoSlice,
    kwargs_json: PoSlice,
    now_sec: f64,
    out_result_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if queue.is_null() || out_result_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let kw = match slice_to_str(kwargs_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let res = (*queue).0.enqueue(top, pay, kw, now_sec);
        write_owned_buf(out_result_json, res.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_target_queue_drain(
    queue: *mut PoTargetQueueHandle,
    limit: usize,
    now_sec: f64,
    out_result_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if queue.is_null() || out_result_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let res = (*queue).0.drain(limit, now_sec);
        write_owned_buf(out_result_json, res.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_target_queue_stats(
    queue: *const PoTargetQueueHandle,
    out_stats_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if queue.is_null() || out_stats_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let res = (*queue).0.stats();
        write_owned_buf(out_stats_json, res.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_open(
    path: PoSlice,
    size_cap_bytes: usize,
    batch_max_messages: usize,
    batch_max_bytes: usize,
    flush_interval_sec: f64,
    overflow_policy: PoSlice,
    out_store: *mut *mut PoDiskStoreHandle,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if out_store.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let p_str = match slice_to_str(path) {
            Ok(s) if !s.is_empty() => s,
            _ => return PoStatus::ErrInvalidArgument,
        };
        let pol = match slice_to_str(overflow_policy) {
            Ok(s) if !s.is_empty() => s,
            _ => "reject",
        };
        match DiskStoreAndForward::open(
            p_str,
            size_cap_bytes,
            batch_max_messages,
            batch_max_bytes,
            flush_interval_sec,
            pol,
        ) {
            Ok(store) => {
                *out_store = Box::into_raw(Box::new(PoDiskStoreHandle(store)));
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrInvalidArgument,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_free(store: *mut PoDiskStoreHandle) {
    if !store.is_null() {
        let _ = Box::from_raw(store);
    }
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_append(
    store: *mut PoDiskStoreHandle,
    topic: PoSlice,
    payload: PoSlice,
    kwargs_json: PoSlice,
    now_sec: f64,
    out_result_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if store.is_null() || out_result_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let top = match slice_to_str(topic) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let pay = match slice_to_bytes(payload) {
            Ok(b) => b,
            Err(e) => return e,
        };
        let kw = match slice_to_str(kwargs_json) {
            Ok(s) => s,
            Err(e) => return e,
        };
        match (*store).0.append(top, pay, kw, now_sec) {
            Ok(res) => write_owned_buf(out_result_json, res.to_json_string().into_bytes()),
            Err(_) => PoStatus::ErrIo,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_flush(
    store: *mut PoDiskStoreHandle,
    out_flushed_count: *mut usize,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if store.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        match (*store).0.flush() {
            Ok(n) => {
                if !out_flushed_count.is_null() {
                    *out_flushed_count = n;
                }
                PoStatus::Ok
            }
            Err(_) => PoStatus::ErrIo,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_drain(
    store: *mut PoDiskStoreHandle,
    limit: usize,
    out_messages_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if store.is_null() || out_messages_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        match (*store).0.drain(limit) {
            Ok(res) => write_owned_buf(out_messages_json, res.to_json_string().into_bytes()),
            Err(_) => PoStatus::ErrIo,
        }
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[no_mangle]
pub unsafe extern "C" fn po_disk_store_stats(
    store: *const PoDiskStoreHandle,
    out_stats_json: *mut PoOwnedBuf,
) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if store.is_null() || out_stats_json.is_null() {
            return PoStatus::ErrInvalidArgument;
        }
        let res = (*store).0.stats();
        write_owned_buf(out_stats_json, res.to_json_string().into_bytes())
    }))
    .unwrap_or(PoStatus::ErrInternal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_blake2b_128_fingerprint() {
        let fp = dlq_fingerprint(b"mqtt_edge", b"sensors/1", b"Broker down", b"{\"sensor\": 1}");
        assert_eq!(fp, "92ab550d79c5f34938d03ca1deae4c3a");
    }

    #[test]
    fn test_trie_dollar_isolation_and_idempotency() {
        let mut t = TopicTrie::new();
        assert!(t.add_route("#", "\"r1\"", true).unwrap());
        assert!(!t.add_route("#", "\"r1\"", true).unwrap());
        assert!(t.add_route("$SYS/#", "\"sys\"", true).unwrap());
        assert_eq!(t.match_topic("sensors/temp"), vec!["\"r1\""]);
        assert_eq!(t.match_topic("$SYS/broker/load"), vec!["\"sys\""]);
    }

    // ---- po_engine_trace_end (plan 12-06) ----

    use crate::otlp::trace::{AttrKey, AttrValue, SpanData, TraceRecorder};
    use std::sync::atomic::AtomicU64;
    use std::sync::Arc;

    const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    fn engine_ptr() -> *mut PoEngineHandle {
        let mut e: *mut PoEngineHandle = ptr::null_mut();
        assert_eq!(unsafe { po_engine_new(100, &mut e) }, PoStatus::Ok);
        e
    }

    fn install(e: *mut PoEngineHandle, open_cap: usize) -> Arc<TraceRecorder> {
        let rec = TraceRecorder::with_caps(1.0, Arc::new(AtomicU64::new(0)), 4096, open_cap);
        unsafe { (*e).0.state.lock().unwrap().tracer = Some(Arc::clone(&rec)) };
        rec
    }

    fn open_handles(rec: &Arc<TraceRecorder>, n: usize) -> Vec<u64> {
        let mut m = rec.begin_message("src", "mqtt", "a/b", 5, Some(TP), None);
        m.begin_route();
        let hs = (0..n).map(|_| m.start_egress("r", "t", "kafka", "x", 5).0).collect();
        m.finish();
        hs
    }

    fn egress_spans(rec: &Arc<TraceRecorder>) -> Vec<SpanData> {
        rec.drain(4096).into_iter().filter(|s| s.name == "egress").collect()
    }

    fn reason(s: &SpanData) -> Option<String> {
        s.attrs.iter().find_map(|(k, v)| match (k, v) {
            (AttrKey::Reason, AttrValue::Str(r)) => Some(r.clone()),
            _ => None,
        })
    }

    #[test]
    fn trace_end_null_engine_is_invalid_argument() {
        assert_eq!(
            unsafe { po_engine_trace_end(ptr::null_mut(), 1, 1) },
            PoStatus::ErrInvalidArgument
        );
    }

    #[test]
    fn trace_end_without_tracer_is_a_noop_ok() {
        let e = engine_ptr();
        for h in [0u64, 1, 42, u64::MAX] {
            assert_eq!(unsafe { po_engine_trace_end(e, h, 1) }, PoStatus::Ok);
        }
        unsafe { po_engine_free(e) };
    }

    #[test]
    fn trace_end_completes_ok_and_error_spans() {
        let e = engine_ptr();
        let rec = install(e, 4096);
        let hs = open_handles(&rec, 5);
        assert_eq!(rec.open_len(), 5);
        let statuses = [1, 2, 0, -1, 99];
        for (h, st) in hs.iter().zip(statuses) {
            assert_eq!(unsafe { po_engine_trace_end(e, *h, st) }, PoStatus::Ok);
        }
        assert_eq!(rec.open_len(), 0);
        let mut spans = egress_spans(&rec);
        assert_eq!(spans.len(), 5);
        spans.sort_by_key(|s| s.span_id);
        let ok: Vec<_> = spans.iter().filter(|s| s.status == 1).collect();
        let err: Vec<_> = spans.iter().filter(|s| s.status == 2).collect();
        assert_eq!((ok.len(), err.len()), (1, 4));
        assert!(reason(ok[0]).is_none());
        for s in err {
            assert_eq!(reason(s).as_deref(), Some("publish_failure"));
        }
        unsafe { po_engine_free(e) };
    }

    #[test]
    fn trace_end_unknown_zero_repeated_and_evicted_handles_change_nothing() {
        let e = engine_ptr();
        let rec = install(e, 2);
        let hs = open_handles(&rec, 3); // the first handle is evicted
        let before = rec.ring_len();
        for h in [0u64, 9_999, hs[0], u64::MAX] {
            assert_eq!(unsafe { po_engine_trace_end(e, h, 1) }, PoStatus::Ok);
        }
        assert_eq!(rec.ring_len(), before);
        assert_eq!(unsafe { po_engine_trace_end(e, hs[1], 1) }, PoStatus::Ok);
        assert_eq!(unsafe { po_engine_trace_end(e, hs[1], 2) }, PoStatus::Ok);
        assert_eq!(rec.ring_len(), before + 1);
        unsafe { po_engine_free(e) };
    }

    #[test]
    fn trace_end_concurrent_calls_on_distinct_handles_all_complete() {
        let e = engine_ptr();
        let rec = install(e, 4096);
        let hs = open_handles(&rec, 64);
        let addr = e as usize;
        let threads: Vec<_> = hs
            .chunks(16)
            .map(|c| {
                let c = c.to_vec();
                std::thread::spawn(move || {
                    for h in c {
                        let st = unsafe { po_engine_trace_end(addr as *mut PoEngineHandle, h, 1) };
                        assert_eq!(st, PoStatus::Ok);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(rec.open_len(), 0);
        assert_eq!(egress_spans(&rec).len(), 64);
        unsafe { po_engine_free(e) };
    }

    #[test]
    fn trace_end_survives_poisoned_locks() {
        let e = engine_ptr();
        let rec = install(e, 4096);
        let h = open_handles(&rec, 1)[0];
        let r2 = Arc::clone(&rec);
        let _ = std::thread::spawn(move || r2.poison_for_test()).join();
        let addr = e as usize;
        let _ = std::thread::spawn(move || {
            let eng = unsafe { &*(addr as *mut PoEngineHandle) };
            let _g = eng.0.state.lock().unwrap();
            panic!("poison the engine state");
        })
        .join();
        assert_eq!(unsafe { po_engine_trace_end(e, h, 1) }, PoStatus::Ok);
        unsafe { po_engine_free(e) };
    }
}
