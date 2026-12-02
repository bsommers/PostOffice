/*
 * PostOffice Native Core & Client SDK — Stable C ABI (`libpostoffice`)
 *
 * Ownership & Memory Safety Contract:
 *   1. All engine, trie, firewall, governor, codec, and client objects are opaque
 *      handles (`po_*_t*`) allocated and freed exclusively by `libpostoffice`.
 *   2. Input slices (`po_slice_t`) are borrowed only for the duration of the
 *      function call; `libpostoffice` never retains caller pointers after return.
 *   3. Output buffers (`po_owned_buf_t`) returned by `libpostoffice` MUST be
 *      released exclusively by calling `po_buf_free(&buf)` — callers MUST NEVER
 *      pass `buf.data` to system `free()` directly.
 *   4. Every function returns a `po_status_t` (`PO_OK == 0` on success, negative
 *      error codes on failure) and never unwinds across the FFI boundary.
 */

#ifndef POSTOFFICE_H
#define POSTOFFICE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/** Stable ABI version constant. Bumped only on breaking ABI changes. */
#define PO_ABI_VERSION 1U

/** Status codes returned across all C ABI entry points. */
typedef enum po_status_t {
    PO_OK = 0,
    PO_ERR_INVALID_ARGUMENT = -1,
    PO_ERR_NOT_FOUND = -2,
    PO_ERR_OUT_OF_MEMORY = -3,
    PO_ERR_OVERLOAD_SHED = -4,
    PO_ERR_FIREWALL_DROP = -5,
    PO_ERR_FIREWALL_REJECT = -6,
    PO_ERR_WIRE_FORMAT = -7,
    PO_ERR_SIGNATURE_INVALID = -8,
    PO_ERR_UNSUPPORTED_VERSION = -9,
    PO_ERR_IO = -10,
    PO_ERR_INTERNAL = -99
} po_status_t;

/** Firewall verdict kind matching `FirewallVerdictKind` in `postoffice.proto`. */
typedef enum po_verdict_kind_t {
    PO_VERDICT_ALLOW = 1,
    PO_VERDICT_DROP = 2,
    PO_VERDICT_REJECT = 3
} po_verdict_kind_t;

/** Borrowed read-only byte slice (not required to be NUL-terminated). */
typedef struct po_slice_t {
    const uint8_t *data;
    size_t len;
} po_slice_t;

/**
 * Heap buffer owned by `libpostoffice`.
 * Must be released via `po_buf_free(&buf)`.
 */
typedef struct po_owned_buf_t {
    uint8_t *data;
    size_t len;
    size_t cap;
} po_owned_buf_t;

/** Structured firewall verdict populated by `po_firewall_check`. */
typedef struct po_firewall_verdict_t {
    po_verdict_kind_t kind;
    char rule[32];
    char reason[128];
} po_firewall_verdict_t;

/** Opaque handle types. */
typedef struct po_engine_t po_engine_t;
typedef struct po_trie_t po_trie_t;
typedef struct po_firewall_t po_firewall_t;
typedef struct po_governor_t po_governor_t;
typedef struct po_codec_t po_codec_t;
typedef struct po_client_t po_client_t;
typedef struct po_signer_t po_signer_t;
typedef struct po_dlq_budget_t po_dlq_budget_t;
typedef struct po_kafka_tracker_t po_kafka_tracker_t;
typedef struct po_target_queue_t po_target_queue_t;
typedef struct po_disk_store_t po_disk_store_t;

/** Return the compiled `PO_ABI_VERSION` of the loaded shared library. */
uint32_t po_abi_version(void);

/** Release a buffer allocated by `libpostoffice` and zero its fields. */
void po_buf_free(po_owned_buf_t *buf);

/* =========================================================================
 * TopicTrie (`po_trie_t`)
 * ========================================================================= */

po_status_t po_trie_new(po_trie_t **out_trie);
void po_trie_free(po_trie_t *trie);

/**
 * Add an idempotent route pattern (`+` and `#` MQTT wildcards; `$` system
 * topics are never matched by root `+` or `#`).
 * `out_added` is set to `true` if inserted, `false` if duplicate.
 */
po_status_t po_trie_add_route(
    po_trie_t *trie,
    po_slice_t pattern,
    po_slice_t route_json,
    bool *out_added
);

po_status_t po_trie_remove_route(
    po_trie_t *trie,
    po_slice_t pattern,
    po_slice_t target_broker,
    po_slice_t target_topic,
    size_t *out_removed_count
);

/**
 * Match `topic` against `trie` and write a JSON array of matched route
 * objects into `out_routes_json`. Release with `po_buf_free(out_routes_json)`.
 */
po_status_t po_trie_match(
    const po_trie_t *trie,
    po_slice_t topic,
    po_owned_buf_t *out_routes_json
);

/* =========================================================================
 * Ingress Firewall + ContentGuard + SenderLedger (`po_firewall_t`)
 * ========================================================================= */

po_status_t po_firewall_new(
    po_slice_t rules_json,
    po_firewall_t **out_firewall
);
void po_firewall_free(po_firewall_t *firewall);

po_status_t po_firewall_check(
    po_firewall_t *firewall,
    po_slice_t sender_id,
    po_slice_t topic,
    po_slice_t payload,
    double now_monotonic_sec,
    po_firewall_verdict_t *out_verdict
);

po_status_t po_firewall_evaluate(
    po_firewall_t *firewall,
    po_slice_t broker,
    po_slice_t sender_id,
    po_slice_t topic,
    po_slice_t payload,
    double now_monotonic_sec,
    po_owned_buf_t *out_verdict_json
);

po_status_t po_firewall_sender_report(
    const po_firewall_t *firewall,
    uint32_t limit,
    double now_monotonic_sec,
    po_owned_buf_t *out_report_json
);

/* =========================================================================
 * MemoryGovernor (`po_governor_t`)
 * ========================================================================= */

po_status_t po_governor_new(
    uint64_t budget_bytes,
    double shed_ratio,
    po_governor_t **out_governor
);
void po_governor_free(po_governor_t *governor);

po_status_t po_governor_try_acquire(
    po_governor_t *governor,
    uint64_t bytes
);

po_status_t po_governor_release(
    po_governor_t *governor,
    uint64_t bytes
);

uint64_t po_governor_in_use_bytes(const po_governor_t *governor);
uint64_t po_governor_shed_total(const po_governor_t *governor);
uint64_t po_governor_detect_host_ram_bytes(void);

/* =========================================================================
 * Wire Codec & DLQ Fingerprinting (`po_codec_t`)
 * ========================================================================= */

po_status_t po_codec_new(po_codec_t **out_codec);
void po_codec_free(po_codec_t *codec);

po_status_t po_codec_register_schema(
    po_codec_t *codec,
    uint32_t schema_id,
    po_slice_t name,
    po_slice_t schema_type,
    po_slice_t definition_json
);

po_status_t po_codec_serialize(
    const po_codec_t *codec,
    po_slice_t record_json,
    po_slice_t format_type,
    po_slice_t schema_name,
    bool wire_format,
    po_owned_buf_t *out_bytes
);

po_status_t po_codec_deserialize(
    const po_codec_t *codec,
    po_slice_t payload,
    po_slice_t format_type,
    po_slice_t schema_name,
    bool wire_format,
    po_owned_buf_t *out_record_json
);

/** Encode Confluent 5-byte wire header (`0x00` + big-endian uint32 schema_id + payload). */
po_status_t po_codec_encode_confluent(
    uint32_t schema_id,
    po_slice_t payload,
    po_owned_buf_t *out_framed
);

/** Decode Confluent 5-byte wire header into `out_schema_id` and `out_payload`. */
po_status_t po_codec_decode_confluent(
    po_slice_t framed,
    uint32_t *out_schema_id,
    po_owned_buf_t *out_payload
);

/**
 * Compute the 32-character lowercase hex BLAKE2b-128 DLQ fingerprint
 * (`source_broker \0 source_topic \0 error \0 payload[:4096]`).
 * `out_hex` must point to a caller buffer of at least 33 bytes (32 hex + NUL).
 */
po_status_t po_dlq_fingerprint(
    po_slice_t source_broker,
    po_slice_t source_topic,
    po_slice_t error_msg,
    po_slice_t payload,
    char out_hex[33]
);

/* =========================================================================
 * Platform Client Handle (`po_client_t`)
 * ========================================================================= */

po_status_t po_client_connect(
    po_slice_t endpoint_url,
    po_slice_t bearer_token,
    po_client_t **out_client
);
void po_client_free(po_client_t *client);

po_status_t po_client_publish(
    po_client_t *client,
    po_slice_t broker,
    po_slice_t topic,
    po_slice_t payload,
    po_slice_t sender_id,
    po_owned_buf_t *out_response_json
);

/* =========================================================================
 * Phase 3: D9 Signing, Action Validation, DLQ Budget, & Engine (`po_engine_t`)
 * ========================================================================= */

po_status_t po_signer_new(po_slice_t keyring, po_signer_t **out_signer);
void po_signer_free(po_signer_t *signer);

po_status_t po_signer_sign_event(
    const po_signer_t *signer,
    po_slice_t payload,
    po_owned_buf_t *out_json
);

po_status_t po_signer_sign_state(
    const po_signer_t *signer,
    po_slice_t hash_name,
    po_slice_t field,
    po_slice_t payload,
    po_owned_buf_t *out_json
);

po_status_t po_signer_sign_version(
    const po_signer_t *signer,
    int64_t version,
    po_owned_buf_t *out_json
);

po_status_t po_signer_verify_event(
    const po_signer_t *signer,
    po_slice_t envelope_json
);

po_status_t po_signer_verify_state(
    const po_signer_t *signer,
    po_slice_t hash_name,
    po_slice_t field,
    po_slice_t envelope_json
);

po_status_t po_signer_verify_version(
    const po_signer_t *signer,
    int64_t version,
    po_slice_t entry_json
);

po_status_t po_validate_action(po_slice_t action, po_slice_t data_json);

po_status_t po_dlq_format_payload(
    po_slice_t original_payload,
    po_slice_t source_broker,
    po_slice_t source_topic,
    po_slice_t error_msg,
    po_slice_t metadata_json,
    po_slice_t timestamp,
    po_owned_buf_t *out_bytes
);

po_status_t po_dlq_budget_new(
    size_t max_message_bytes,
    double msgs_per_sec,
    double bytes_per_sec,
    size_t max_sources,
    double dedupe_window_sec,
    size_t max_fingerprints,
    po_dlq_budget_t **out_budget
);
void po_dlq_budget_free(po_dlq_budget_t *budget);

po_status_t po_dlq_budget_admit(
    po_dlq_budget_t *budget,
    po_slice_t source_broker,
    po_slice_t source_topic,
    po_slice_t error_msg,
    po_slice_t payload,
    bool metadata_only,
    double now_sec,
    po_owned_buf_t *out_admission_json
);

po_status_t po_engine_new(uint32_t max_label_values, po_engine_t **out_engine);
void po_engine_free(po_engine_t *engine);

po_status_t po_engine_apply_action(
    po_engine_t *engine,
    po_slice_t action,
    po_slice_t data_json
);

po_status_t po_engine_route(
    po_engine_t *engine,
    po_slice_t source_broker,
    po_slice_t source_topic,
    po_slice_t payload,
    po_slice_t source_kwargs_json,
    double now_sec,
    po_owned_buf_t *out_outcome_json
);

po_status_t po_engine_metrics_text(
    const po_engine_t *engine,
    po_owned_buf_t *out_text
);

po_status_t po_engine_start_metrics_server(
    po_engine_t *engine,
    po_slice_t addr,
    uint16_t port,
    uint16_t *out_bound_port
);

po_status_t po_engine_stop_metrics_server(po_engine_t *engine);

/**
 * Start / stop the native OTLP exporters (metrics, and traces when the OTEL_*
 * environment configures a traces exporter) without a metrics server.
 *
 * Neither function takes configuration beyond the engine: the exporters are
 * configured only from the OTEL_* environment. Both are idempotent and
 * start is a no-op (still PO_OK) when no OTLP endpoint is configured. The
 * exporters are also stopped automatically when the metrics server stops or
 * the engine is freed. A null engine yields PO_ERR_INVALID_ARGUMENT.
 * Additive: PO_ABI_VERSION is unchanged.
 */
po_status_t po_engine_start_otlp_export(po_engine_t *engine);
po_status_t po_engine_stop_otlp_export(po_engine_t *engine);

/**
 * Complete an open native egress span.
 *
 * When native tracing is active, each published[i] of a po_engine_route
 * outcome carries a "trace" object whose "span" member is the handle to pass
 * here once the host's publish is confirmed or has failed. status 1 is OK and
 * 2 is ERROR; any other value is treated as ERROR. A zero (unsampled), unknown,
 * evicted or already-ended handle, or an engine with no tracer installed, is a
 * no-op returning PO_OK. A null engine yields PO_ERR_INVALID_ARGUMENT.
 * Additive: PO_ABI_VERSION is unchanged.
 */
po_status_t po_engine_trace_end(
    po_engine_t *engine,
    uint64_t span_handle,
    int32_t status
);

po_status_t po_engine_sync_redis(
    po_engine_t *engine,
    po_slice_t host,
    uint16_t port,
    double now_sec,
    po_owned_buf_t *out_report_json
);

po_status_t po_kafka_tracker_new(po_kafka_tracker_t **out_tracker);
void po_kafka_tracker_free(po_kafka_tracker_t *tracker);

po_status_t po_kafka_tracker_poll(
    po_kafka_tracker_t *tracker,
    po_slice_t topic,
    int32_t partition,
    int64_t offset
);

po_status_t po_kafka_tracker_ack(
    po_kafka_tracker_t *tracker,
    po_slice_t topic,
    int32_t partition,
    int64_t offset,
    bool *out_advanced,
    int64_t *out_highest_contiguous
);

int64_t po_kafka_tracker_watermark(
    const po_kafka_tracker_t *tracker,
    po_slice_t topic,
    int32_t partition
);

po_status_t po_kafka_tracker_reset(
    po_kafka_tracker_t *tracker,
    po_slice_t topic,
    int32_t partition
);

/* =========================================================================
 * Phase 5: Per-Target Bounded Queues & Edge Disk Store-and-Forward
 * ========================================================================= */

po_status_t po_target_queue_new(
    size_t max_messages,
    size_t max_bytes,
    double max_age_sec,
    po_slice_t overflow_policy,
    po_target_queue_t **out_queue
);
void po_target_queue_free(po_target_queue_t *queue);

po_status_t po_target_queue_enqueue(
    po_target_queue_t *queue,
    po_slice_t topic,
    po_slice_t payload,
    po_slice_t kwargs_json,
    double now_sec,
    po_owned_buf_t *out_result_json
);

po_status_t po_target_queue_drain(
    po_target_queue_t *queue,
    size_t limit,
    double now_sec,
    po_owned_buf_t *out_result_json
);

po_status_t po_target_queue_stats(
    const po_target_queue_t *queue,
    po_owned_buf_t *out_stats_json
);

po_status_t po_disk_store_open(
    po_slice_t path,
    size_t size_cap_bytes,
    size_t batch_max_messages,
    size_t batch_max_bytes,
    double flush_interval_sec,
    po_slice_t overflow_policy,
    po_disk_store_t **out_store
);
void po_disk_store_free(po_disk_store_t *store);

po_status_t po_disk_store_append(
    po_disk_store_t *store,
    po_slice_t topic,
    po_slice_t payload,
    po_slice_t kwargs_json,
    double now_sec,
    po_owned_buf_t *out_result_json
);

po_status_t po_disk_store_flush(
    po_disk_store_t *store,
    size_t *out_flushed_count
);

po_status_t po_disk_store_drain(
    po_disk_store_t *store,
    size_t limit,
    po_owned_buf_t *out_messages_json
);

po_status_t po_disk_store_stats(
    const po_disk_store_t *store,
    po_owned_buf_t *out_stats_json
);

#ifdef __cplusplus
}
#endif

#endif /* POSTOFFICE_H */
