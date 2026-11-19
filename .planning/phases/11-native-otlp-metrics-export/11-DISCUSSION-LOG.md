# Phase 11 Discussion Log

**Date:** 2026-11-18

| Area | Options | Chosen |
|---|---|---|
| Exporter location | Rust thread in libpostoffice / Python via FFI | Rust thread |
| HTTPS | http-only + warn / Python TLS fallback | http-only, https warns and disables |
| Build profile | both, runtime opt-in / `otlp` cargo feature | both, runtime opt-in |
| Config & parity | native reads env + live collector diff / FFI config + golden JSON | native reads env + live collector diff |

Deferred: native TLS, protobuf, runtime config.
