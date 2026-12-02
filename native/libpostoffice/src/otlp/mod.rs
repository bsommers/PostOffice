//! Native OTLP/HTTP JSON exporter for metrics and traces (std only, D-01..D-06).
//!
//! One worker thread per signal (`po-otlp-metrics`, `po-otlp-traces`) owns its bounded queue and
//! runs the same loop, backoff and stop flag. A metrics tick clones a [`encode::MetricsSnapshot`]
//! under a short, poison-tolerant lock, releases the guard and encodes; a traces tick drains the
//! span ring of its [`trace::TraceRecorder`] (never the engine state lock) and encodes. Both
//! post the head batch with [`transport::http_post`]. Routing and ack paths never touch the
//! queue or a socket.

pub mod config;
pub mod encode;
pub mod trace;
pub mod transport;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::EngineState;

use config::OtlpConfig;
use encode::{encode_otlp_json, MetricsSnapshot};
use trace::{encode_trace_batch, TraceRecorder, MAX_BATCH_SPANS, RING_CAP};
use transport::{compute_backoff, http_post, sanitize, BoundedQueue, JitterRng, SendOutcome};

/// Worker thread name; 15 bytes so Linux keeps it whole in `/proc/self/task/*/comm`.
pub const THREAD_NAME: &str = "po-otlp-metrics";
/// Traces worker thread name (14 bytes).
pub const TRACES_THREAD_NAME: &str = "po-otlp-traces";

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

/// Stable insertion sort for the short attribute lists (a handful of entries): same order as
/// `sort_by` for equal keys, without instantiating the large std stable-sort machinery.
pub(crate) fn sort_stable_by<T>(v: &mut [T], mut greater: impl FnMut(&T, &T) -> bool) {
    for i in 1..v.len() {
        let mut j = i;
        while j > 0 && greater(&v[j - 1], &v[j]) {
            v.swap(j - 1, j);
            j -= 1;
        }
    }
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Shared stop flag with a timed wait (a Mutex + Condvar; smaller than an mpsc channel).
struct StopFlag {
    stopped: Mutex<bool>,
    cv: Condvar,
}

impl StopFlag {
    fn new() -> Arc<StopFlag> {
        Arc::new(StopFlag {
            stopped: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn is_stopped(&self) -> bool {
        *self.stopped.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn signal(&self) {
        *self.stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.cv.notify_all();
    }

    /// Waits up to `wait` or until stop is signalled; returns true when stopped.
    fn wait_stopped(&self, wait: Duration) -> bool {
        let guard = self.stopped.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .cv
            .wait_timeout_while(guard, wait, |stopped| !*stopped)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }
}

/// Owned by the handle; dropping it (explicit stop or handle drop) wakes the worker at once.
struct StopToken(Arc<StopFlag>);

impl Drop for StopToken {
    fn drop(&mut self) {
        self.0.signal();
    }
}

/// Handle to the running exporter thread.
pub struct ExporterHandle {
    stop_tx: Option<StopToken>,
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
        let worker = Worker::new(cfg, opts, state, dropped);
        Self::spawn_worker(worker)
    }

    /// Starts the traces exporter; drops are counted into the recorder's shared counter.
    pub fn start_traces(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        recorder: Arc<TraceRecorder>,
    ) -> Result<ExporterHandle, String> {
        Self::spawn_worker(Worker::for_traces(cfg, opts, recorder))
    }

    fn spawn_worker(mut worker: Worker) -> Result<ExporterHandle, String> {
        let flag = StopFlag::new();
        let tx = StopToken(Arc::clone(&flag));
        let depth = Arc::clone(&worker.depth);
        let stop_join_timeout = worker.opts.stop_join_timeout;
        let join = thread::Builder::new()
            .name(worker.thread_name().to_string())
            .spawn(move || worker.run(&flag))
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

    #[cfg(test)]
    pub(crate) fn thread_name(&self) -> Option<String> {
        self.join
            .as_ref()
            .and_then(|j| j.thread().name().map(str::to_string))
    }
}

/// What a worker tick turns into a payload.
#[derive(Clone)]
enum Source {
    Metrics(Arc<Mutex<EngineState>>),
    Traces(Arc<TraceRecorder>),
}

struct Worker {
    cfg: OtlpConfig,
    opts: OtlpOptions,
    source: Source,
    /// `metrics` or `traces`, used in log lines.
    signal: &'static str,
    dropped: Arc<AtomicU64>,
    depth: Arc<AtomicUsize>,
    queue: BoundedQueue,
    rng: JitterRng,
    /// Consecutive failed attempts (0 when the collector last answered).
    failures: u32,
    /// A non-retryable response was already logged in the current streak.
    drop_logged: bool,
    next_tick: Instant,
    next_send: Instant,
    panic_logged: bool,
    #[cfg(test)]
    inject_panics: usize,
    #[cfg(test)]
    log_sink: Option<Arc<Mutex<Vec<String>>>>,
}

impl Worker {
    fn new(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        state: Arc<Mutex<EngineState>>,
        dropped: Arc<AtomicU64>,
    ) -> Worker {
        Self::with_source(cfg, opts, Source::Metrics(state), "metrics", dropped)
    }

    fn for_traces(cfg: OtlpConfig, opts: OtlpOptions, recorder: Arc<TraceRecorder>) -> Worker {
        let dropped = recorder.dropped_counter();
        Self::with_source(cfg, opts, Source::Traces(recorder), "traces", dropped)
    }

    fn with_source(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        source: Source,
        signal: &'static str,
        dropped: Arc<AtomicU64>,
    ) -> Worker {
        Worker {
            queue: BoundedQueue::new(opts.queue_maxlen, opts.queue_max_bytes),
            cfg,
            opts,
            source,
            signal,
            dropped,
            depth: Arc::new(AtomicUsize::new(0)),
            rng: JitterRng::new(),
            failures: 0,
            drop_logged: false,
            next_tick: Instant::now(),
            next_send: Instant::now(),
            panic_logged: false,
            #[cfg(test)]
            inject_panics: 0,
            #[cfg(test)]
            log_sink: None,
        }
    }

    fn thread_name(&self) -> &'static str {
        match self.source {
            Source::Metrics(_) => THREAD_NAME,
            Source::Traces(_) => TRACES_THREAD_NAME,
        }
    }

    /// One log line on stderr. Callers pass only fixed text, status numbers, io error kinds
    /// and the redacted endpoint display; `sanitize` bounds whatever is left.
    fn log(&self, msg: &str) {
        let line = format!("postoffice: {}", sanitize(msg, 200));
        eprintln!("{line}");
        #[cfg(test)]
        if let Some(sink) = &self.log_sink {
            sink.lock().unwrap_or_else(|e| e.into_inner()).push(line);
        }
    }

    fn run(&mut self, rx: &StopFlag) {
        loop {
            // A panic inside one iteration must never kill the exporter or reach the host.
            match catch_unwind(AssertUnwindSafe(|| self.step(rx))) {
                Ok(true) => {}
                Ok(false) => break,
                Err(_) => {
                    if !self.panic_logged {
                        self.panic_logged = true;
                        eprintln!(
                            "postoffice: OTLP {} exporter iteration panicked; continuing",
                            self.signal
                        );
                    }
                    self.next_send = Instant::now() + self.opts.backoff_initial;
                }
            }
            let now = Instant::now();
            let mut deadline = self.next_tick;
            if !self.queue.is_empty() && self.next_send < deadline {
                deadline = self.next_send;
            }
            let wait = deadline
                .saturating_duration_since(now)
                .clamp(Duration::from_millis(1), Duration::from_millis(250));
            // A dropped sender (stop) wakes the wait at once, including a long backoff.
            if rx.wait_stopped(wait) {
                break;
            }
        }
    }

    fn publish_depth(&self) {
        self.depth.store(self.queue.len(), Ordering::Relaxed);
    }

    /// One loop iteration: tick when due, then send while due. Returns false to stop.
    fn step(&mut self, rx: &StopFlag) -> bool {
        let now = Instant::now();
        if now >= self.next_tick {
            self.tick(now);
        }
        self.send_due(rx)
    }

    fn tick(&mut self, now: Instant) {
        self.next_tick = now + Duration::from_millis(self.cfg.interval_ms);
        #[cfg(test)]
        if self.inject_panics > 0 {
            self.inject_panics -= 1;
            panic!("injected tick panic");
        }
        match self.source.clone() {
            Source::Metrics(state) => {
                // Short, poison-tolerant lock: clone only, encode after the guard is released.
                let snap = {
                    let guard = state.lock().unwrap_or_else(|e| e.into_inner());
                    MetricsSnapshot::capture(&guard.metrics)
                };
                let dropped_now = self.dropped.load(Ordering::Relaxed);
                if let Some(payload) = encode_otlp_json(
                    &snap,
                    &self.cfg.resource_attributes,
                    unix_now_ns(),
                    Some(dropped_now),
                ) {
                    self.offer(payload);
                }
            }
            Source::Traces(recorder) => {
                // The recorder has its own lock; the engine state is never touched. A whole
                // ring is drained per tick in payloads of at most 512 spans.
                recorder.reap_open(unix_now_ns());
                for _ in 0..=(RING_CAP / MAX_BATCH_SPANS) {
                    let spans = recorder.drain(MAX_BATCH_SPANS);
                    let full = spans.len() >= MAX_BATCH_SPANS;
                    if let Some(payload) = encode_trace_batch(&spans, &self.cfg.resource_attributes)
                    {
                        self.offer(payload);
                    }
                    if !full {
                        break;
                    }
                }
            }
        }
    }

    /// Queues one payload; evicted batches are counted as drops.
    fn offer(&mut self, payload: Vec<u8>) {
        let evicted = self.queue.offer(payload);
        if evicted > 0 {
            self.dropped.fetch_add(evicted, Ordering::Relaxed);
        }
        self.publish_depth();
    }

    /// Sends the head batch while one is due. Returns false when stop was requested.
    fn send_due(&mut self, rx: &StopFlag) -> bool {
        loop {
            if self.queue.is_empty() || Instant::now() < self.next_send {
                return true;
            }
            let outcome = match self.queue.front() {
                Some(batch) => http_post(
                    &self.cfg.endpoint,
                    &self.cfg.headers,
                    batch,
                    Duration::from_millis(self.cfg.timeout_ms),
                ),
                None => return true,
            };
            let after = Instant::now();
            match outcome {
                SendOutcome::Ok => {
                    self.queue.pop_front();
                    if self.failures > 0 {
                        self.log(&format!(
                            "OTLP {} export to {} recovered",
                            self.signal, self.cfg.endpoint.display
                        ));
                    }
                    self.failures = 0;
                    self.drop_logged = false;
                    self.next_send = after;
                }
                SendOutcome::Retry { retry_after, detail } => {
                    self.failures = self.failures.saturating_add(1);
                    if self.failures == 1 {
                        self.log(&format!(
                            "OTLP {} export to {} failed ({}); retrying with backoff",
                            self.signal, self.cfg.endpoint.display, detail
                        ));
                    }
                    let rng = &mut self.rng;
                    let delay = compute_backoff(
                        self.failures,
                        self.opts.backoff_initial,
                        self.opts.backoff_max,
                        &mut || rng.next_f64(),
                        retry_after,
                    );
                    self.next_send = after + delay;
                    self.publish_depth();
                    return true;
                }
                SendOutcome::Drop { detail } => {
                    self.queue.pop_front();
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    // The collector answered, so it is reachable: restart the failure streak.
                    self.failures = 0;
                    if !self.drop_logged {
                        self.drop_logged = true;
                        self.log(&format!(
                            "OTLP {} batch dropped by {} ({})",
                            self.signal, self.cfg.endpoint.display, detail
                        ));
                    }
                    self.next_send = after;
                }
            }
            self.publish_depth();
            // Keep ticking while draining a backlog, and notice stop between sends.
            if Instant::now() >= self.next_tick {
                return true;
            }
            if rx.is_stopped() {
                return false;
            }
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
        let mut worker = Worker::new(cfg, opts, state, dropped);
        worker.inject_panics = inject_panics;
        Self::spawn_worker(worker)
    }

    /// Test seam: the first `inject_panics` ticks of a traces worker panic.
    pub(crate) fn start_traces_with_injected_panics(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        recorder: Arc<TraceRecorder>,
        inject_panics: usize,
    ) -> Result<ExporterHandle, String> {
        let mut worker = Worker::for_traces(cfg, opts, recorder);
        worker.inject_panics = inject_panics;
        Self::spawn_worker(worker)
    }

    /// Test seam: every log line is also pushed into `sink`.
    pub(crate) fn start_with_log_sink(
        cfg: OtlpConfig,
        opts: OtlpOptions,
        state: Arc<Mutex<EngineState>>,
        dropped: Arc<AtomicU64>,
        sink: Arc<Mutex<Vec<String>>>,
    ) -> Result<ExporterHandle, String> {
        let mut worker = Worker::new(cfg, opts, state, dropped);
        worker.log_sink = Some(sink);
        Self::spawn_worker(worker)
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

    mod pipeline {
        use super::super::test_support::{
            respond, respond_with, wait_until, ScriptedCollector, Step,
        };
        use super::*;

        type Sink = Arc<Mutex<Vec<String>>>;

        struct Rig {
            handle: ExporterHandle,
            dropped: Arc<AtomicU64>,
            logs: Sink,
            _engine: Engine,
        }

        fn start(cfg: OtlpConfig, opts: OtlpOptions) -> Rig {
            let engine = Engine::new(100);
            record_one(&engine.state);
            let dropped = Arc::new(AtomicU64::new(0));
            let logs: Sink = Arc::new(Mutex::new(Vec::new()));
            let handle = ExporterHandle::start_with_log_sink(
                cfg,
                opts,
                Arc::clone(&engine.state),
                Arc::clone(&dropped),
                Arc::clone(&logs),
            )
            .expect("start");
            Rig {
                handle,
                dropped,
                logs,
                _engine: engine,
            }
        }

        fn log_lines(rig: &Rig) -> Vec<String> {
            rig.logs.lock().unwrap().clone()
        }

        fn closed_port_url() -> String {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", l.local_addr().unwrap())
        }

        #[test]
        fn delivers_each_tick_and_drains_the_queue() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let rig = start(cfg_for(&c.url(), 10), fast_opts());
            assert!(wait_until(WAIT, || c.count() >= 3));
            assert!(wait_until(WAIT, || rig.handle.queue_depth() <= 1));
            assert_eq!(rig.dropped.load(Ordering::Relaxed), 0);
            assert!(log_lines(&rig).is_empty());
            rig.handle.stop();
        }

        #[test]
        fn outage_keeps_the_queue_bounded_counts_drops_and_keeps_ticking() {
            let url = closed_port_url();
            let opts = OtlpOptions {
                queue_maxlen: 3,
                ..fast_opts()
            };
            let rig = start(cfg_for(&url, 1), opts);
            let started = Instant::now();
            let mut max_depth = 0;
            while started.elapsed() < Duration::from_millis(800) {
                max_depth = max_depth.max(rig.handle.queue_depth());
                thread::sleep(Duration::from_millis(2));
            }
            assert!(max_depth <= 3, "depth {max_depth}");
            // Nothing ever leaves the queue, so every drop is an eviction by a later tick;
            // far more evictions than backoff-spaced attempts proves ticks continued.
            let dropped = rig.dropped.load(Ordering::Relaxed);
            assert!(dropped >= 50, "dropped {dropped}");
            assert!(rig.handle.is_running());
            // Exactly one warning, however many attempts failed.
            assert_eq!(log_lines(&rig).len(), 1, "{:?}", log_lines(&rig));
            rig.handle.stop();
        }

        #[test]
        fn recovers_after_503s_replays_oldest_first_and_logs_once() {
            let c = ScriptedCollector::start(vec![respond(503), respond(503), respond(200)]);
            // One tick only (long interval) so the replayed batch is the same one each time.
            let rig = start(cfg_for(&c.url(), 60_000), fast_opts());
            assert!(wait_until(WAIT, || c.count() >= 3));
            assert!(wait_until(WAIT, || rig.handle.queue_depth() == 0));
            let reqs = c.requests();
            assert_eq!(reqs[0].body, reqs[1].body);
            assert_eq!(reqs[1].body, reqs[2].body);
            assert_eq!(rig.dropped.load(Ordering::Relaxed), 0);
            let logs = log_lines(&rig);
            assert_eq!(logs.len(), 2, "{logs:?}");
            assert!(logs[0].contains("failed"), "{logs:?}");
            assert!(logs[1].contains("recovered"), "{logs:?}");
            rig.handle.stop();
        }

        #[test]
        fn non_retryable_statuses_drop_once_and_the_next_batch_follows_immediately() {
            for code in [400u16, 500, 301] {
                let c = ScriptedCollector::start(vec![respond(code), respond(200)]);
                let rig = start(cfg_for(&c.url(), 30), fast_opts());
                assert!(wait_until(WAIT, || c.count() >= 2), "{code}");
                assert!(wait_until(WAIT, || rig.handle.queue_depth() <= 1), "{code}");
                assert_eq!(rig.dropped.load(Ordering::Relaxed), 1, "{code}");
                assert_ne!(c.requests()[0].body, c.requests()[1].body, "{code}");
                rig.handle.stop();
            }
        }

        #[test]
        fn retryable_statuses_are_retried_not_dropped() {
            for code in [429u16, 502, 504] {
                let c = ScriptedCollector::start(vec![respond(code), respond(200)]);
                let rig = start(cfg_for(&c.url(), 60_000), fast_opts());
                assert!(wait_until(WAIT, || c.count() >= 2), "{code}");
                assert!(wait_until(WAIT, || rig.handle.queue_depth() == 0), "{code}");
                assert_eq!(rig.dropped.load(Ordering::Relaxed), 0, "{code}");
                assert_eq!(c.requests()[0].body, c.requests()[1].body, "{code}");
                rig.handle.stop();
            }
        }

        #[test]
        fn retry_after_is_honored_and_clamped_to_backoff_max() {
            let c = ScriptedCollector::start(vec![
                respond_with(503, &[("Retry-After", "5")]),
                respond(200),
            ]);
            let opts = OtlpOptions {
                backoff_initial: Duration::from_millis(10),
                backoff_max: Duration::from_millis(150),
                ..fast_opts()
            };
            let rig = start(cfg_for(&c.url(), 60_000), opts);
            assert!(wait_until(WAIT, || c.count() >= 2));
            let reqs = c.requests();
            let gap = reqs[1].at.duration_since(reqs[0].at);
            assert!(gap >= Duration::from_millis(140), "{gap:?}");
            assert!(gap <= Duration::from_millis(600), "{gap:?}");
            rig.handle.stop();
        }

        #[test]
        fn hung_collector_ends_each_attempt_at_the_timeout_and_stop_is_bounded() {
            let c = ScriptedCollector::start(vec![Step::Hang]);
            let mut cfg = cfg_for(&c.url(), 60_000);
            cfg.timeout_ms = 200;
            let opts = OtlpOptions {
                stop_join_timeout: Duration::from_secs(1),
                ..fast_opts()
            };
            let rig = start(cfg, opts);
            assert!(wait_until(WAIT, || c.count() >= 3));
            let reqs = c.requests();
            for pair in reqs.windows(2) {
                let gap = pair[1].at.duration_since(pair[0].at);
                assert!(gap >= Duration::from_millis(190), "{gap:?}");
                assert!(gap <= Duration::from_millis(900), "{gap:?}");
            }
            assert!(rig.handle.is_running());
            let started = Instant::now();
            rig.handle.stop();
            assert!(started.elapsed() < Duration::from_millis(700));
        }

        #[test]
        fn stop_during_a_long_backoff_wait_is_prompt() {
            let c = ScriptedCollector::start(vec![respond(503)]);
            let opts = OtlpOptions {
                backoff_initial: Duration::from_secs(30),
                backoff_max: Duration::from_secs(60),
                stop_join_timeout: Duration::from_secs(2),
                ..fast_opts()
            };
            let rig = start(cfg_for(&c.url(), 60_000), opts);
            assert!(wait_until(WAIT, || c.count() >= 1));
            thread::sleep(Duration::from_millis(50));
            let started = Instant::now();
            rig.handle.stop();
            assert!(started.elapsed() < Duration::from_millis(300));
        }

        #[test]
        fn oversize_batch_is_dropped_and_counted_without_being_sent() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let opts = OtlpOptions {
                queue_max_bytes: 10,
                ..fast_opts()
            };
            let rig = start(cfg_for(&c.url(), 5), opts);
            assert!(wait_until(WAIT, || rig.dropped.load(Ordering::Relaxed) >= 2));
            assert_eq!(c.count(), 0);
            assert_eq!(rig.handle.queue_depth(), 0);
            rig.handle.stop();
        }

        #[test]
        fn log_lines_never_carry_path_query_header_values_or_response_text() {
            let c = ScriptedCollector::start(vec![
                Step::Raw(b"HTTP/1.1 503 LEAK-REASON\r\nX-Leak: LEAK-HEADER\r\n\r\nLEAK-BODY".to_vec()),
                Step::Raw(b"HTTP/1.1 400 LEAK-REASON\r\n\r\nLEAK-BODY".to_vec()),
                respond(200),
            ]);
            let url = format!("{}/secret/path?token=abc123", c.url());
            let mut cfg = cfg_for(&url, 60_000);
            cfg.headers = vec![("authorization".to_string(), "hunter2".to_string())];
            let rig = start(cfg, fast_opts());
            assert!(wait_until(WAIT, || c.count() >= 2));
            assert!(wait_until(WAIT, || rig.handle.queue_depth() == 0));
            let logs = log_lines(&rig);
            assert!(!logs.is_empty());
            for line in &logs {
                assert!(line.starts_with("postoffice: "), "{line}");
                for bad in ["secret", "path", "token", "abc123", "hunter2", "LEAK"] {
                    assert!(!line.contains(bad), "{bad} in {line}");
                }
            }
            rig.handle.stop();
        }
    }

    mod traces {
        use super::super::test_support::{respond, wait_until, ScriptedCollector};
        use super::*;
        use crate::json::parse_json;
        use crate::otlp::trace::{TraceRecorder, TraceSettings, MAX_BATCH_SPANS};

        fn traces_cfg(url: &str, delay_ms: u64) -> (OtlpConfig, TraceSettings) {
            let delay = delay_ms.to_string();
            let url = url.to_string();
            let lookup = move |k: &str| match k {
                "OTEL_EXPORTER_OTLP_ENDPOINT" => Some(url.clone()),
                "OTEL_BSP_SCHEDULE_DELAY" => Some(delay.clone()),
                _ => None,
            };
            let (out, settings) = OtlpConfig::parse_traces(&lookup);
            (out.config.expect("traces config"), settings)
        }

        fn recorder() -> (Arc<TraceRecorder>, Arc<AtomicU64>) {
            let dropped = Arc::new(AtomicU64::new(0));
            (TraceRecorder::new(1.0, Arc::clone(&dropped)), dropped)
        }

        fn record(rec: &Arc<TraceRecorder>, topic: &str) {
            let mut m = rec.begin_message("src", "mqtt", topic, 3, None, None);
            m.begin_route();
            m.finish();
        }

        fn span_count(body: &[u8]) -> usize {
            let root = parse_json(std::str::from_utf8(body).expect("utf-8")).expect("json");
            root.get("resourceSpans")
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|rs| rs.get("scopeSpans"))
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|ss| ss.get("spans"))
                .and_then(|v| v.as_array())
                .map_or(0, |s| s.len())
        }

        fn closed_port_url() -> String {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", l.local_addr().unwrap())
        }

        #[test]
        fn spans_reach_v1_traces_in_the_c8_shape_on_a_named_thread() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let (rec, dropped) = recorder();
            let (cfg, _) = traces_cfg(&c.url(), 20);
            let handle =
                ExporterHandle::start_traces(cfg, fast_opts(), Arc::clone(&rec)).expect("start");
            assert_eq!(handle.thread_name().as_deref(), Some("po-otlp-traces"));
            assert!(handle.is_running());
            record(&rec, "a/b");
            assert!(wait_until(WAIT, || c.count() >= 1));
            let req = &c.requests()[0];
            let head = req.head_text();
            assert!(head.starts_with("POST /v1/traces HTTP/1.1"), "{head}");
            assert!(head.to_ascii_lowercase().contains("content-type: application/json"), "{head}");
            let root = parse_json(std::str::from_utf8(&req.body).unwrap()).unwrap();
            let names: Vec<String> = root
                .get("resourceSpans")
                .and_then(|v| v.as_array())
                .and_then(|a| a[0].get("scopeSpans"))
                .and_then(|v| v.as_array())
                .and_then(|a| a[0].get("spans"))
                .and_then(|v| v.as_array())
                .unwrap()
                .iter()
                .map(|s| s.get("name").and_then(|n| n.as_str()).unwrap().to_string())
                .collect();
            assert_eq!(names, vec!["route", "ingress"]);
            assert_eq!(dropped.load(Ordering::Relaxed), 0);
            handle.stop();
        }

        #[test]
        fn the_flush_tick_reaps_aged_open_egress_spans_and_exports_them_unfinished() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let (rec, dropped) = recorder();
            rec.set_open_max_age_ns(1);
            let mut m = rec.begin_message("src", "mqtt", "a/b", 3, None, None);
            m.begin_route();
            let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
            m.finish();
            assert!(h != 0 && rec.open_len() == 1);
            let (cfg, _) = traces_cfg(&c.url(), 10);
            let handle =
                ExporterHandle::start_traces(cfg, fast_opts(), Arc::clone(&rec)).expect("start");
            assert!(wait_until(WAIT, || rec.open_len() == 0));
            assert!(wait_until(WAIT, || {
                c.requests().iter().any(|r| {
                    String::from_utf8_lossy(&r.body).contains("\"unfinished\"")
                })
            }));
            assert_eq!(dropped.load(Ordering::Relaxed), 0);
            handle.stop();
        }

        #[test]
        fn more_than_one_batch_is_drained_in_chunks_of_at_most_512() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let (rec, _) = recorder();
            for i in 0..700 {
                record(&rec, &format!("t{i}"));
            }
            let (cfg, _) = traces_cfg(&c.url(), 10);
            let handle =
                ExporterHandle::start_traces(cfg, fast_opts(), Arc::clone(&rec)).expect("start");
            assert!(wait_until(WAIT, || {
                c.requests().iter().map(|r| span_count(&r.body)).sum::<usize>() >= 1400
            }));
            let counts: Vec<usize> = c.requests().iter().map(|r| span_count(&r.body)).collect();
            assert!(counts.iter().all(|&n| n <= MAX_BATCH_SPANS), "{counts:?}");
            assert!(counts.len() >= 3, "{counts:?}");
            assert_eq!(counts.iter().sum::<usize>(), 1400);
            handle.stop();
        }

        #[test]
        fn a_dead_collector_never_blocks_recording_and_everything_stays_bounded() {
            let dropped = Arc::new(AtomicU64::new(0));
            let rec = TraceRecorder::with_caps(1.0, Arc::clone(&dropped), 8, 8);
            let (cfg, _) = traces_cfg(&closed_port_url(), 5);
            let opts = OtlpOptions {
                queue_maxlen: 3,
                ..fast_opts()
            };
            let handle = ExporterHandle::start_traces(cfg, opts, Arc::clone(&rec)).expect("start");
            let started = Instant::now();
            let mut slowest = Duration::ZERO;
            for i in 0..2000 {
                let t0 = Instant::now();
                let mut m = rec.begin_message("s", "mqtt", &format!("t{i}"), 1, None, None);
                m.begin_route();
                let (h, _, _) = m.start_egress("r", "t", "mqtt", "x", 1);
                m.finish();
                rec.end_egress(h, true);
                let _ = rec.drain(0);
                slowest = slowest.max(t0.elapsed());
                if i % 100 == 0 {
                    thread::sleep(Duration::from_millis(3));
                }
            }
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(slowest < Duration::from_millis(250), "{slowest:?}");
            assert!(rec.ring_len() <= 8 && rec.open_len() <= 8);
            assert!(handle.queue_depth() <= 3, "depth {}", handle.queue_depth());
            assert!(dropped.load(Ordering::Relaxed) > 0);
            assert!(handle.is_running());
            handle.stop();
        }

        #[test]
        fn export_resumes_after_the_collector_recovers_without_a_restart() {
            let c = ScriptedCollector::start(vec![respond(503), respond(503), respond(200)]);
            let (rec, dropped) = recorder();
            let (cfg, _) = traces_cfg(&c.url(), 10);
            let handle =
                ExporterHandle::start_traces(cfg, fast_opts(), Arc::clone(&rec)).expect("start");
            record(&rec, "before-outage-ends");
            assert!(wait_until(WAIT, || c.count() >= 3));
            assert!(wait_until(WAIT, || handle.queue_depth() == 0));
            record(&rec, "after-recovery");
            assert!(wait_until(WAIT, || c.count() >= 4));
            let last = String::from_utf8_lossy(&c.requests()[3].body).into_owned();
            assert!(last.contains("after-recovery"), "{last}");
            assert_eq!(dropped.load(Ordering::Relaxed), 0);
            handle.stop();
        }

        #[test]
        fn non_retryable_responses_drop_the_batch_and_count_it() {
            let c = ScriptedCollector::start(vec![respond(400), respond(200)]);
            let (rec, dropped) = recorder();
            let (cfg, _) = traces_cfg(&c.url(), 60_000);
            record(&rec, "x");
            let handle =
                ExporterHandle::start_traces(cfg, fast_opts(), Arc::clone(&rec)).expect("start");
            assert!(wait_until(WAIT, || c.count() >= 1));
            assert!(wait_until(WAIT, || dropped.load(Ordering::Relaxed) == 1));
            assert_eq!(rec.dropped(), 1, "the worker counts into the recorder's counter");
            handle.stop();
        }

        #[test]
        fn stop_is_bounded_even_during_a_long_backoff() {
            let c = ScriptedCollector::start(vec![respond(503)]);
            let (rec, _) = recorder();
            let (cfg, _) = traces_cfg(&c.url(), 10);
            let opts = OtlpOptions {
                backoff_initial: Duration::from_secs(30),
                backoff_max: Duration::from_secs(60),
                ..fast_opts()
            };
            record(&rec, "x");
            let handle = ExporterHandle::start_traces(cfg, opts, Arc::clone(&rec)).expect("start");
            assert!(wait_until(WAIT, || c.count() >= 1));
            thread::sleep(Duration::from_millis(50));
            let started = Instant::now();
            handle.stop();
            assert!(started.elapsed() < Duration::from_millis(500));
        }

        #[test]
        fn a_panic_inside_one_iteration_is_contained() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let (rec, _) = recorder();
            record(&rec, "survivor");
            let (cfg, _) = traces_cfg(&c.url(), 10);
            let handle = ExporterHandle::start_traces_with_injected_panics(
                cfg,
                fast_opts(),
                Arc::clone(&rec),
                2,
            )
            .expect("start");
            assert!(wait_until(WAIT, || c.count() >= 1));
            assert!(handle.is_running());
            let body = String::from_utf8_lossy(&c.requests()[0].body).into_owned();
            assert!(body.contains("survivor"));
            handle.stop();
        }

        #[test]
        fn the_traces_worker_never_takes_the_engine_state_lock() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let mut engine = Engine::new(100);
            let (cfg, settings) = traces_cfg(&c.url(), 10);
            assert!(engine.start_traces_exporter_with(cfg, settings, fast_opts()));
            let rec = engine.state.lock().unwrap().tracer.clone().expect("tracer installed");
            let guard = engine.state.lock().unwrap();
            record(&rec, "while-locked");
            assert!(wait_until(WAIT, || c.count() >= 1), "export needs no engine lock");
            drop(guard);
            engine.stop_otlp_exporter();
        }

        fn tracer_of(engine: &Engine) -> Option<Arc<TraceRecorder>> {
            engine.state.lock().unwrap_or_else(|e| e.into_inner()).tracer.clone()
        }

        #[test]
        fn traces_only_installs_a_recorder_and_stop_clears_it_idempotently() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let mut engine = Engine::new(100);
            assert!(tracer_of(&engine).is_none());
            assert!(!engine.traces_running());
            let (cfg, settings) = traces_cfg(&c.url(), 10);
            assert!(engine.start_traces_exporter_with(cfg.clone(), settings, fast_opts()));
            assert!(engine.traces_running());
            assert!(!engine.otlp_running(), "otlp_running keeps its metrics-only meaning");
            let first = tracer_of(&engine).expect("installed");
            // Starting again keeps the same recorder and the same thread.
            assert!(engine.start_traces_exporter_with(cfg, settings, fast_opts()));
            assert!(Arc::ptr_eq(&first, &tracer_of(&engine).unwrap()));

            engine.stop_otlp_exporter();
            engine.stop_otlp_exporter();
            assert!(!engine.traces_running());
            assert!(tracer_of(&engine).is_none());
        }

        fn render(engine: &Engine) -> String {
            engine.state.lock().unwrap().metrics.render_prometheus()
        }

        #[test]
        fn the_traces_dropped_counter_is_the_registry_counter_and_counts_evictions() {
            let c = ScriptedCollector::start(vec![respond(200)]);
            let mut engine = Engine::new(100);
            assert!(engine.state.lock().unwrap().metrics.otel_dropped_traces.is_none());
            assert!(!render(&engine).contains("signal=\"traces\""));
            // A long delay keeps the exporter from draining while the ring overflows.
            let (cfg, settings) = traces_cfg(&c.url(), 60_000);
            assert!(engine.start_traces_exporter_with(cfg, settings, fast_opts()));
            let rec = tracer_of(&engine).expect("tracer");
            let shared = engine
                .state
                .lock()
                .unwrap()
                .metrics
                .otel_dropped_traces
                .clone()
                .expect("created when the traces exporter starts");
            assert!(Arc::ptr_eq(&shared, &rec.dropped_counter()));
            assert!(engine.state.lock().unwrap().metrics.otel_dropped.is_none());
            let before = render(&engine);
            assert!(before.contains("postoffice_otel_dropped_total{signal=\"traces\"} 0.0\n"));
            assert!(!before.contains("signal=\"metrics\""));
            for _ in 0..5000 {
                record(&rec, "overflow");
            }
            assert!(rec.dropped() >= 1);
            let text = render(&engine);
            assert!(!text.contains("signal=\"traces\"} 0.0\n"), "{text}");
            let want = format!("signal=\"traces\"}} {}.0\n", rec.dropped());
            assert!(text.contains(&want), "{want} in {text}");
            engine.stop_otlp_exporter();
            assert!(render(&engine).contains("signal=\"traces\""), "kept after stop");
        }

        #[test]
        fn a_metrics_only_start_never_creates_the_traces_counter() {
            let c = FakeCollector::start();
            let mut engine = Engine::new(100);
            assert!(engine.start_otlp_exporter_with(cfg_for(&c.url(), 1000), fast_opts()));
            assert!(engine.state.lock().unwrap().metrics.otel_dropped_traces.is_none());
            assert!(!render(&engine).contains("signal=\"traces\""));
            engine.stop_otlp_exporter();
        }

        #[test]
        fn metrics_and_traces_start_independently_and_both_deliver() {
            let m = FakeCollector::start();
            let t = ScriptedCollector::start(vec![respond(200)]);
            let mut engine = Engine::new(100);
            record_one(&engine.state);
            assert!(engine.start_otlp_exporter_with(cfg_for(&m.url(), 20), fast_opts()));
            let (cfg, settings) = traces_cfg(&t.url(), 20);
            assert!(engine.start_traces_exporter_with(cfg, settings, fast_opts()));
            assert!(engine.otlp_running() && engine.traces_running());
            let rec = tracer_of(&engine).expect("tracer");
            record(&rec, "both");
            assert!(wait_until(WAIT, || m.requests() >= 1));
            assert!(wait_until(WAIT, || t.count() >= 1));
            engine.stop_otlp_exporter();
            assert!(!engine.otlp_running() && !engine.traces_running());
            assert!(tracer_of(&engine).is_none());
        }

        #[test]
        fn the_environment_matrix_decides_which_exporters_start() {
            let c = FakeCollector::start();
            let url = c.url();
            // (variables, metrics expected, traces expected)
            let table: Vec<(Vec<(&str, String)>, bool, bool)> = vec![
                (vec![], false, false),
                (vec![("OTEL_EXPORTER_OTLP_ENDPOINT", url.clone())], true, true),
                (
                    vec![
                        ("OTEL_EXPORTER_OTLP_ENDPOINT", url.clone()),
                        ("OTEL_TRACES_EXPORTER", "none".to_string()),
                    ],
                    true,
                    false,
                ),
                (vec![("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", url.clone())], false, true),
                (vec![("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", url.clone())], true, false),
                (
                    vec![
                        ("OTEL_EXPORTER_OTLP_ENDPOINT", url.clone()),
                        ("OTEL_SDK_DISABLED", "true".to_string()),
                    ],
                    false,
                    false,
                ),
                (
                    vec![
                        ("OTEL_EXPORTER_OTLP_ENDPOINT", url.clone()),
                        ("OTEL_TRACES_SAMPLER", "bogus".to_string()),
                    ],
                    true,
                    false,
                ),
            ];
            for (vars, want_metrics, want_traces) in table {
                let mut engine = Engine::new(100);
                let lookup = |k: &str| vars.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
                let any = engine.start_otlp_exporters_with_lookup(&lookup, fast_opts());
                assert_eq!(any, want_metrics || want_traces, "{vars:?}");
                assert_eq!(engine.otlp_running(), want_metrics, "{vars:?}");
                assert_eq!(engine.traces_running(), want_traces, "{vars:?}");
                assert_eq!(tracer_of(&engine).is_some(), want_traces, "{vars:?}");
                engine.stop_otlp_exporter();
            }
        }
    }
}
