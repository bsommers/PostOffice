//! Native OTLP/HTTP JSON metrics exporter (std only, D-01..D-05).
//!
//! One worker thread (`po-otlp-metrics`) owns its bounded queue. Each tick it clones a
//! [`encode::MetricsSnapshot`] under a short, poison-tolerant lock, releases the guard, encodes,
//! and posts the head batch with [`transport::http_post`]. Routing and ack paths never touch
//! the queue or a socket.

pub mod config;
pub mod encode;
pub mod transport;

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
}

impl Worker {
    fn run(&mut self, rx: mpsc::Receiver<()>) {
        loop {
            self.step();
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
            if let Some(payload) = encode_otlp_json(
                &snap,
                &self.cfg.resource_attributes,
                unix_now_ns(),
                None,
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
