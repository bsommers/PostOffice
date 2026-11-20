//! Native OTLP/HTTP JSON metrics exporter (std only, D-01..D-05).
//!
//! One worker thread (`po-otlp-metrics`) owns its bounded queue. Each tick it clones a
//! [`encode::MetricsSnapshot`] under a short, poison-tolerant lock, releases the guard, encodes,
//! and posts the head batch with [`transport::http_post`]. Routing and ack paths never touch
//! the queue or a socket.

pub mod config;
pub mod encode;
pub mod transport;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::EngineState;

use config::OtlpConfig;
use encode::{encode_otlp_json, MetricsSnapshot};
use transport::{http_post, BoundedQueue, SendOutcome};

/// Worker thread name; 15 bytes so Linux keeps it whole in `/proc/self/task/*/comm`.
pub const THREAD_NAME: &str = "po-otlp-metrics";

/// Test seam only; never exposed through the C ABI and never read from the environment.
#[derive(Clone, Debug)]
pub struct OtlpOptions {
    pub queue_maxlen: usize,
    pub queue_max_bytes: usize,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
    pub stop_join_timeout: Duration,
}

impl Default for OtlpOptions {
    fn default() -> Self {
        Self {
            queue_maxlen: 2048,
            queue_max_bytes: 16 * 1024 * 1024,
            backoff_initial: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            stop_join_timeout: Duration::from_secs(2),
        }
    }
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Handle to the running exporter thread.
pub struct ExporterHandle {
    stop_tx: Option<Sender<()>>,
    join: Option<JoinHandle<()>>,
    depth: Arc<AtomicUsize>,
    stop_join_timeout: Duration,
}

impl ExporterHandle {
    pub fn start(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        state: Arc<Mutex<EngineState>>,
        dropped: Arc<AtomicU64>,
    ) -> Result<ExporterHandle, String> {
        Self::spawn(cfg, opts, state, dropped, 0)
    }

    fn spawn(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        state: Arc<Mutex<EngineState>>,
        dropped: Arc<AtomicU64>,
        inject_panics: usize,
    ) -> Result<ExporterHandle, String> {
        #[cfg(not(test))]
        let _ = inject_panics;
        let (tx, rx) = mpsc::channel::<()>();
        let depth = Arc::new(AtomicUsize::new(0));
        let stop_join_timeout = opts.stop_join_timeout;
        let mut worker = Worker {
            queue: BoundedQueue::new(opts.queue_maxlen, opts.queue_max_bytes),
            cfg,
            opts,
            state,
            dropped,
            depth: Arc::clone(&depth),
            failures: 0,
            next_tick: Instant::now(),
            next_send: Instant::now(),
            panic_logged: false,
            #[cfg(test)]
            inject_panics,
        };
        let join = thread::Builder::new()
            .name(THREAD_NAME.to_string())
            .spawn(move || worker.run(rx))
            .map_err(|e| format!("failed to spawn OTLP exporter thread: {e}"))?;
        Ok(ExporterHandle {
            stop_tx: Some(tx),
            join: Some(join),
            depth,
            stop_join_timeout,
        })
    }

    /// Bounded stop: signals the worker, then polls `is_finished` for at most
    /// `stop_join_timeout`; a stuck worker is detached and ends on its own.
    pub fn stop(mut self) {
        self.stop_tx.take();
        if let Some(handle) = self.join.take() {
            let deadline = Instant::now() + self.stop_join_timeout;
            while !handle.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
            if handle.is_finished() {
                let _ = handle.join();
            }
        }
    }

    pub fn is_running(&self) -> bool {
        self.join.as_ref().map_or(false, |j| !j.is_finished())
    }

    pub fn queue_depth(&self) -> usize {
        self.depth.load(Ordering::Relaxed)
    }
}

struct Worker {
    cfg: OtlpConfig,
    opts: OtlpOptions,
    state: Arc<Mutex<EngineState>>,
    dropped: Arc<AtomicU64>,
    depth: Arc<AtomicUsize>,
    queue: BoundedQueue,
    failures: u32,
    next_tick: Instant,
    next_send: Instant,
    panic_logged: bool,
    #[cfg(test)]
    inject_panics: usize,
}

impl Worker {
    fn run(&mut self, rx: mpsc::Receiver<()>) {
        loop {
            // A panic inside one iteration must never kill the exporter or reach the host.
            if catch_unwind(AssertUnwindSafe(|| self.step())).is_err() {
                if !self.panic_logged {
                    self.panic_logged = true;
                    eprintln!("postoffice: OTLP metrics exporter iteration panicked; continuing");
                }
                self.next_send = Instant::now() + self.opts.backoff_initial;
            }
            let now = Instant::now();
            let mut deadline = self.next_tick;
            if !self.queue.is_empty() && self.next_send < deadline {
                deadline = self.next_send;
            }
            let wait = deadline
                .saturating_duration_since(now)
                .clamp(Duration::from_millis(1), Duration::from_millis(250));
            match rx.recv_timeout(wait) {
                Err(RecvTimeoutError::Disconnected) => break,
                Ok(()) | Err(RecvTimeoutError::Timeout) => {}
            }
        }
    }

    fn publish_depth(&self) {
        self.depth.store(self.queue.len(), Ordering::Relaxed);
    }

    fn step(&mut self) {
        let now = Instant::now();
        if now >= self.next_tick {
            self.next_tick = now + Duration::from_millis(self.cfg.interval_ms);
            // Short, poison-tolerant lock: clone only, encode after the guard is released.
            let snap = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                MetricsSnapshot::capture(&guard.metrics)
            };
            #[cfg(test)]
            if self.inject_panics > 0 {
                self.inject_panics -= 1;
                panic!("injected tick panic");
            }
            let dropped_now = self.dropped.load(Ordering::Relaxed);
            if let Some(payload) = encode_otlp_json(
                &snap,
                &self.cfg.resource_attributes,
                unix_now_ns(),
                Some(dropped_now),
            ) {
                let evicted = self.queue.offer(payload);
                if evicted > 0 {
                    self.dropped.fetch_add(evicted, Ordering::Relaxed);
                }
                self.publish_depth();
            }
        }

        if !self.queue.is_empty() && now >= self.next_send {
            let outcome = match self.queue.front() {
                Some(batch) => http_post(
                    &self.cfg.endpoint,
                    &self.cfg.headers,
                    batch,
                    Duration::from_millis(self.cfg.timeout_ms),
                ),
                None => return,
            };
            let after = Instant::now();
            match outcome {
                SendOutcome::Ok => {
                    self.queue.pop_front();
                    self.failures = 0;
                    self.next_send = after;
                }
                SendOutcome::Retry { .. } => {
                    self.failures = self.failures.saturating_add(1);
                    self.next_send = after + self.opts.backoff_initial;
                }
                SendOutcome::Drop { .. } => {
                    self.queue.pop_front();
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    self.next_send = after;
                }
            }
            self.publish_depth();
        }
    }
}

#[cfg(test)]
#[allow(dead_code)] // scripted-response helpers are consumed by plan 11-05
pub(crate) mod test_support {
    //! Std-only fake collector bound to `127.0.0.1:0` (hermetic; plan 11-05 extends it).

    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener};
    use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    pub struct FakeCollector {
        pub addr: SocketAddr,
        bodies: Arc<Mutex<Vec<Vec<u8>>>>,
        status: Arc<AtomicU16>,
        stop: Arc<AtomicBool>,
        join: Option<JoinHandle<()>>,
    }

    impl FakeCollector {
        pub fn start() -> FakeCollector {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake collector");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let bodies = Arc::new(Mutex::new(Vec::new()));
            let status = Arc::new(AtomicU16::new(200));
            let stop = Arc::new(AtomicBool::new(false));
            let (b, s, st) = (Arc::clone(&bodies), Arc::clone(&status), Arc::clone(&stop));
            let join = thread::spawn(move || {
                while !st.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                            let mut buf: Vec<u8> = Vec::new();
                            let mut chunk = [0u8; 4096];
                            let mut need: Option<usize> = None;
                            loop {
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    let head = String::from_utf8_lossy(&buf[..pos]).to_lowercase();
                                    let len = need.get_or_insert_with(|| {
                                        head.lines()
                                            .find_map(|l| l.strip_prefix("content-length:"))
                                            .and_then(|v| v.trim().parse::<usize>().ok())
                                            .unwrap_or(0)
                                    });
                                    if buf.len() >= pos + 4 + *len {
                                        let body = buf[pos + 4..pos + 4 + *len].to_vec();
                                        b.lock().unwrap_or_else(|e| e.into_inner()).push(body);
                                        break;
                                    }
                                }
                                match stream.read(&mut chunk) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                                }
                            }
                            let code = s.load(Ordering::Relaxed);
                            let resp = format!(
                                "HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        Err(_) => thread::sleep(Duration::from_millis(5)),
                    }
                }
            });
            FakeCollector {
                addr,
                bodies,
                status,
                stop,
                join: Some(join),
            }
        }

        pub fn url(&self) -> String {
            format!("http://{}", self.addr)
        }

        pub fn requests(&self) -> usize {
            self.bodies.lock().unwrap_or_else(|e| e.into_inner()).len()
        }

        pub fn bodies(&self) -> Vec<Vec<u8>> {
            self.bodies.lock().unwrap_or_else(|e| e.into_inner()).clone()
        }

        pub fn set_status(&self, code: u16) {
            self.status.store(code, Ordering::Relaxed);
        }
    }

    impl Drop for FakeCollector {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(j) = self.join.take() {
                let _ = j.join();
            }
        }
    }

    /// One scripted collector behavior; the step for connection N is `steps[min(N, last)]`.
    #[derive(Clone, Debug)]
    pub enum Step {
        /// Read the request, then answer with `status`, extra headers and a body.
        Respond {
            status: u16,
            headers: Vec<(String, String)>,
            body: Vec<u8>,
        },
        /// Read the request, write raw bytes, close.
        Raw(Vec<u8>),
        /// Read the request, never answer (held until the collector stops).
        Hang,
        /// Close immediately without reading the request (kernel resets the peer).
        Reset,
        /// Read the request, then write one byte every 20 ms forever.
        Trickle(Vec<u8>),
    }

    /// One request seen by a [`ScriptedCollector`].
    #[derive(Clone, Debug)]
    pub struct SeenRequest {
        pub head: Vec<u8>,
        pub body: Vec<u8>,
        pub at: std::time::Instant,
    }

    impl SeenRequest {
        pub fn head_text(&self) -> String {
            String::from_utf8_lossy(&self.head).into_owned()
        }
    }

    pub fn respond(status: u16) -> Step {
        Step::Respond {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    pub fn respond_with(status: u16, headers: &[(&str, &str)]) -> Step {
        Step::Respond {
            status,
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            body: Vec::new(),
        }
    }

    /// Scripted std collector on `127.0.0.1:0`: records every request (head, body, arrival
    /// time) and plays back an ordered list of [`Step`]s; the last step repeats.
    pub struct ScriptedCollector {
        pub addr: SocketAddr,
        seen: Arc<Mutex<Vec<SeenRequest>>>,
        stop: Arc<AtomicBool>,
        join: Option<JoinHandle<()>>,
    }

    fn read_request(
        stream: &mut std::net::TcpStream,
        stop: &AtomicBool,
    ) -> Option<(Vec<u8>, Vec<u8>)> {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        let started = std::time::Instant::now();
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = buf[..pos].to_vec();
                let lower = String::from_utf8_lossy(&head).to_lowercase();
                let len = lower
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + len {
                    return Some((head, buf[pos + 4..pos + 4 + len].to_vec()));
                }
            }
            if stop.load(Ordering::Relaxed) || started.elapsed() > Duration::from_secs(5) {
                return None;
            }
            match stream.read(&mut chunk) {
                Ok(0) => return None,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => return None,
            }
        }
    }

    impl ScriptedCollector {
        pub fn start(steps: Vec<Step>) -> ScriptedCollector {
            assert!(!steps.is_empty());
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind scripted collector");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let seen: Arc<Mutex<Vec<SeenRequest>>> = Arc::new(Mutex::new(Vec::new()));
            let stop = Arc::new(AtomicBool::new(false));
            let (sn, st) = (Arc::clone(&seen), Arc::clone(&stop));
            let join = thread::spawn(move || {
                let mut n = 0usize;
                while !st.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let step = steps[n.min(steps.len() - 1)].clone();
                            n += 1;
                            let (sn, st) = (Arc::clone(&sn), Arc::clone(&st));
                            thread::spawn(move || {
                                let _ = stream.set_nonblocking(false);
                                if let Step::Reset = step {
                                    thread::sleep(Duration::from_millis(30));
                                    return; // unread request data makes the kernel send RST
                                }
                                let Some((head, body)) = read_request(&mut stream, &st) else {
                                    return;
                                };
                                sn.lock().unwrap_or_else(|e| e.into_inner()).push(SeenRequest {
                                    head,
                                    body,
                                    at: std::time::Instant::now(),
                                });
                                match step {
                                    Step::Respond { status, headers, body } => {
                                        let mut out = format!("HTTP/1.1 {status} X\r\n");
                                        for (k, v) in &headers {
                                            out.push_str(&format!("{k}: {v}\r\n"));
                                        }
                                        out.push_str(&format!(
                                            "Content-Length: {}\r\nConnection: close\r\n\r\n",
                                            body.len()
                                        ));
                                        let mut bytes = out.into_bytes();
                                        bytes.extend_from_slice(&body);
                                        let _ = stream.write_all(&bytes);
                                    }
                                    Step::Raw(bytes) => {
                                        let _ = stream.write_all(&bytes);
                                    }
                                    Step::Hang => {
                                        while !st.load(Ordering::Relaxed) {
                                            thread::sleep(Duration::from_millis(10));
                                        }
                                    }
                                    Step::Trickle(bytes) => {
                                        let mut i = 0usize;
                                        while !st.load(Ordering::Relaxed) {
                                            let b = bytes[i % bytes.len().max(1)];
                                            if stream.write_all(&[b]).is_err() {
                                                break;
                                            }
                                            i += 1;
                                            thread::sleep(Duration::from_millis(20));
                                        }
                                    }
                                    Step::Reset => {}
                                }
                            });
                        }
                        Err(_) => thread::sleep(Duration::from_millis(2)),
                    }
                }
            });
            ScriptedCollector {
                addr,
                seen,
                stop,
                join: Some(join),
            }
        }

        pub fn url(&self) -> String {
            format!("http://{}", self.addr)
        }

        pub fn port(&self) -> u16 {
            self.addr.port()
        }

        pub fn requests(&self) -> Vec<SeenRequest> {
            self.seen.lock().unwrap_or_else(|e| e.into_inner()).clone()
        }

        pub fn count(&self) -> usize {
            self.seen.lock().unwrap_or_else(|e| e.into_inner()).len()
        }
    }

    impl Drop for ScriptedCollector {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(j) = self.join.take() {
                let _ = j.join();
            }
        }
    }

    /// Polls `pred` every 5 ms for up to `timeout`.
    pub fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if pred() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        pred()
    }
}

#[cfg(test)]
impl ExporterHandle {
    /// Test seam: the first `inject_panics` ticks panic inside the worker.
    pub(crate) fn start_with_injected_panics(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        state: Arc<Mutex<EngineState>>,
        dropped: Arc<AtomicU64>,
        inject_panics: usize,
    ) -> Result<ExporterHandle, String> {
        Self::spawn(cfg, opts, state, dropped, inject_panics)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{wait_until, FakeCollector};
    use super::*;
    use crate::engine::Engine;

    const WAIT: Duration = Duration::from_secs(5);

    fn cfg_for(url: &str, interval_ms: u64) -> OtlpConfig {
        let interval = interval_ms.to_string();
        let url = url.to_string();
        let lookup = move |k: &str| match k {
            "OTEL_EXPORTER_OTLP_ENDPOINT" => Some(url.clone()),
            "OTEL_METRIC_EXPORT_INTERVAL" => Some(interval.clone()),
            _ => None,
        };
        OtlpConfig::from_lookup(&lookup).expect("valid test config")
    }

    fn fast_opts() -> OtlpOptions {
        OtlpOptions {
            backoff_initial: Duration::from_millis(20),
            backoff_max: Duration::from_millis(100),
            ..OtlpOptions::default()
        }
    }

    fn record_one(state: &Arc<Mutex<EngineState>>) {
        let mut g = state.lock().unwrap_or_else(|e| e.into_inner());
        g.metrics.record_routed("src", "dst", "success");
    }

    #[test]
    fn poisoned_state_lock_does_not_kill_the_exporter() {
        let collector = FakeCollector::start();
        let mut engine = Engine::new(100);
        let st = Arc::clone(&engine.state);
        let _ = thread::spawn(move || {
            let _g = st.lock().unwrap();
            panic!("poison the state lock");
        })
        .join();
        assert!(engine.state.is_poisoned());
        record_one(&engine.state);

        assert!(engine.start_otlp_exporter_with(cfg_for(&collector.url(), 20), fast_opts()));
        assert!(wait_until(WAIT, || collector.requests() >= 1));
        assert!(engine.otlp_running());
        engine.stop_otlp_exporter();
    }

    #[test]
    fn panic_inside_a_tick_is_contained_and_the_next_tick_runs() {
        let collector = FakeCollector::start();
        let engine = Engine::new(100);
        record_one(&engine.state);
        let dropped = Arc::new(AtomicU64::new(0));
        let handle = ExporterHandle::start_with_injected_panics(
            cfg_for(&collector.url(), 20),
            fast_opts(),
            Arc::clone(&engine.state),
            dropped,
            2,
        )
        .expect("start");
        assert!(wait_until(WAIT, || collector.requests() >= 1));
        assert!(handle.is_running());
        handle.stop();
    }

    #[test]
    fn start_is_idempotent_stop_is_idempotent_and_restart_exports_again() {
        let collector = FakeCollector::start();
        let mut engine = Engine::new(100);
        record_one(&engine.state);
        assert!(!engine.otlp_running());
        assert!(engine.start_otlp_exporter_with(cfg_for(&collector.url(), 20), fast_opts()));
        assert!(engine.start_otlp_exporter_with(cfg_for(&collector.url(), 20), fast_opts()));
        assert!(engine.otlp_running());
        assert!(wait_until(WAIT, || collector.requests() >= 1));

        engine.stop_otlp_exporter();
        engine.stop_otlp_exporter();
        assert!(!engine.otlp_running());

        let seen = collector.requests();
        assert!(engine.start_otlp_exporter_with(cfg_for(&collector.url(), 20), fast_opts()));
        assert!(wait_until(WAIT, || collector.requests() > seen));
        engine.stop_otlp_exporter();
    }

    #[test]
    fn dropped_counter_is_created_lazily_and_rendered_after_start() {
        let collector = FakeCollector::start();
        let mut engine = Engine::new(100);
        {
            let g = engine.state.lock().unwrap();
            assert!(g.metrics.otel_dropped.is_none());
            assert!(!g.metrics.render_prometheus().contains("postoffice_otel_dropped"));
        }
        assert!(engine.start_otlp_exporter_with(cfg_for(&collector.url(), 1000), fast_opts()));
        engine.stop_otlp_exporter();
        let text = engine.state.lock().unwrap().metrics.render_prometheus();
        assert!(text.contains("postoffice_otel_dropped_total{signal=\"metrics\"} 0.0\n"));
        assert!(text.contains("# TYPE postoffice_otel_dropped_total counter\n"));
    }

    #[test]
    fn stop_is_bounded_while_a_request_is_in_flight() {
        // A listener that accepts but never answers holds the worker inside http_post.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let url = format!("http://{}", silent.local_addr().unwrap());
        let mut engine = Engine::new(100);
        record_one(&engine.state);
        let opts = OtlpOptions {
            stop_join_timeout: Duration::from_millis(300),
            ..fast_opts()
        };
        let mut cfg = cfg_for(&url, 20);
        cfg.timeout_ms = 5_000;
        assert!(engine.start_otlp_exporter_with(cfg, opts));
        thread::sleep(Duration::from_millis(150));
        let started = Instant::now();
        engine.stop_otlp_exporter();
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(silent);
    }
}
