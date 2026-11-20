//! Bounded export queue and a minimal plain-HTTP/1.1 POST client (tracer subset; plan 11-05
//! hardens status classification, `Retry-After` and hostile responses).

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use super::config::Endpoint;

/// Cap on how much of the response head is read.
const RESPONSE_READ_CAP: usize = 64 * 1024;

/// FIFO of encoded batches bounded by batch count and total bytes; oldest evicted first.
#[derive(Debug)]
pub struct BoundedQueue {
    maxlen: usize,
    max_bytes: usize,
    items: VecDeque<Vec<u8>>,
    bytes: usize,
}

impl BoundedQueue {
    pub fn new(maxlen: usize, max_bytes: usize) -> Self {
        Self {
            maxlen: maxlen.max(1),
            max_bytes: max_bytes.max(1),
            items: VecDeque::new(),
            bytes: 0,
        }
    }

    /// Adds a batch and returns how many batches were dropped to make room. A single batch
    /// larger than the byte cap is dropped itself (counted as one) and nothing is evicted.
    pub fn offer(&mut self, payload: Vec<u8>) -> u64 {
        let size = payload.len();
        if size > self.max_bytes {
            return 1;
        }
        let mut evicted = 0u64;
        while !self.items.is_empty()
            && (self.items.len() >= self.maxlen || self.bytes + size > self.max_bytes)
        {
            if let Some(old) = self.items.pop_front() {
                self.bytes -= old.len();
                evicted += 1;
            }
        }
        self.items.push_back(payload);
        self.bytes += size;
        evicted
    }

    pub fn front(&self) -> Option<&Vec<u8>> {
        self.items.front()
    }

    pub fn pop_front(&mut self) -> bool {
        match self.items.pop_front() {
            Some(old) => {
                self.bytes -= old.len();
                true
            }
            None => false,
        }
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    #[cfg(test)]
    fn recount(&self) -> usize {
        self.items.iter().map(|b| b.len()).sum()
    }
}

/// Backoff exponent cap (matches the Python reference).
const MAX_BACKOFF_EXPONENT: u32 = 30;

/// Delay before the next attempt. A `Retry-After` is honored and clamped to `maximum`;
/// otherwise capped exponential backoff with equal jitter: `base/2 + uniform(0, base/2)`.
pub fn compute_backoff(
    failures: u32,
    initial: Duration,
    maximum: Duration,
    rng: &mut dyn FnMut() -> f64,
    retry_after: Option<Duration>,
) -> Duration {
    if let Some(ra) = retry_after {
        return ra.min(maximum);
    }
    let exponent = failures.max(1).saturating_sub(1).min(MAX_BACKOFF_EXPONENT);
    let max_s = maximum.as_secs_f64();
    let base = (initial.as_secs_f64() * 2f64.powi(exponent as i32)).min(max_s);
    let r = rng();
    let r = if r.is_finite() { r.clamp(0.0, 1.0) } else { 0.0 };
    let delay = base / 2.0 + r * (base / 2.0);
    if delay.is_finite() && delay >= 0.0 {
        Duration::from_secs_f64(delay.min(max_s))
    } else {
        maximum
    }
}

/// `Retry-After` as whole seconds only (1-9 ASCII digits after trimming); dates, negatives,
/// fractions and anything else yield `None`.
pub fn parse_retry_after(value: &str) -> Option<Duration> {
    let v = value.trim();
    if v.is_empty() || v.len() > 9 || !v.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    v.parse::<u64>().ok().map(Duration::from_secs)
}

/// Truncates collector-controlled text to `limit` characters and replaces control characters
/// (below 0x20, 0x7f, 0x80-0x9f) with a space.
pub fn sanitize(text: &str, limit: usize) -> String {
    text.chars()
        .take(limit)
        .map(|c| {
            let n = c as u32;
            if n < 0x20 || n == 0x7f || (0x80..0xa0).contains(&n) {
                ' '
            } else {
                c
            }
        })
        .collect()
}

/// Small xorshift64 generator for backoff jitter (std only; not for security).
#[derive(Debug)]
pub struct JitterRng {
    state: u64,
}

impl JitterRng {
    pub fn new() -> Self {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        let mut h = RandomState::new().build_hasher();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        h.write_u64(nanos);
        Self::from_seed(h.finish())
    }

    pub fn from_seed(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed },
        }
    }

    /// Uniform value in `0.0..1.0`.
    pub fn next_f64(&mut self) -> f64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        (x >> 11) as f64 / (1u64 << 53) as f64
    }
}

impl Default for JitterRng {
    fn default() -> Self {
        Self::new()
    }
}

/// Result of one POST attempt. `detail` is a short fixed-vocabulary string that never carries
/// response text, header values or URL parts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Ok,
    Retry {
        retry_after: Option<Duration>,
        detail: String,
    },
    Drop {
        detail: String,
    },
}

fn retry(detail: &str) -> SendOutcome {
    SendOutcome::Retry {
        retry_after: None,
        detail: detail.to_string(),
    }
}

fn io_detail(kind: std::io::ErrorKind) -> &'static str {
    use std::io::ErrorKind::*;
    match kind {
        TimedOut | WouldBlock => "timeout",
        ConnectionRefused => "connection refused",
        ConnectionReset | ConnectionAborted | BrokenPipe => "connection reset",
        _ => "io error",
    }
}

fn remaining(deadline: Instant) -> Option<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        None
    } else {
        Some(left)
    }
}

/// POSTs `body` to `endpoint`. Never blocks past `timeout` in connect, write or read (name
/// resolution aside, which the caller bounds by detaching the worker on stop).
pub fn http_post(
    endpoint: &Endpoint,
    headers: &[(String, String)],
    body: &[u8],
    timeout: Duration,
) -> SendOutcome {
    let deadline = Instant::now() + timeout;
    let addrs: Vec<_> = match (endpoint.host.as_str(), endpoint.port).to_socket_addrs() {
        Ok(a) => a.collect(),
        Err(_) => return retry("resolve failed"),
    };
    let mut stream: Option<TcpStream> = None;
    let mut last = "connect failed";
    for addr in addrs {
        let left = match remaining(deadline) {
            Some(l) => l,
            None => {
                last = "timeout";
                break;
            }
        };
        match TcpStream::connect_timeout(&addr, left) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last = io_detail(e.kind()),
        }
    }
    let mut stream = match stream {
        Some(s) => s,
        None => return retry(last),
    };

    let mut head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nUser-Agent: postoffice-otel/1\r\n",
        endpoint.target,
        endpoint.host_header,
        body.len()
    );
    for (name, value) in headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");

    let left = match remaining(deadline) {
        Some(l) => l,
        None => return retry("timeout"),
    };
    let _ = stream.set_write_timeout(Some(left));
    if let Err(e) = stream
        .write_all(head.as_bytes())
        .and_then(|_| stream.write_all(body))
        .and_then(|_| stream.flush())
    {
        return retry(io_detail(e.kind()));
    }

    // Read the response head only (never to EOF), bounded in size and time.
    let mut buf: Vec<u8> = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    loop {
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() >= RESPONSE_READ_CAP {
            break;
        }
        let left = match remaining(deadline) {
            Some(l) => l,
            None => return retry("timeout"),
        };
        let _ = stream.set_read_timeout(Some(left));
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) => return retry(io_detail(e.kind())),
        }
    }

    let status = std::str::from_utf8(&buf[..buf.len().min(64)])
        .ok()
        .and_then(|s| s.lines().next())
        .and_then(|l| l.strip_prefix("HTTP/1."))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok());
    match status {
        Some(code) if (200..300).contains(&code) => SendOutcome::Ok,
        Some(code) => SendOutcome::Retry {
            retry_after: None,
            detail: format!("HTTP {code}"),
        },
        None => retry("bad response"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_evicts_oldest_by_count_and_bytes() {
        let mut q = BoundedQueue::new(2, 100);
        assert_eq!(q.offer(vec![1; 10]), 0);
        assert_eq!(q.offer(vec![2; 10]), 0);
        assert_eq!(q.offer(vec![3; 10]), 1);
        assert_eq!(q.len(), 2);
        assert_eq!(q.front().unwrap()[0], 2);
        assert_eq!(q.bytes(), 20);

        let mut q = BoundedQueue::new(10, 25);
        assert_eq!(q.offer(vec![1; 10]), 0);
        assert_eq!(q.offer(vec![2; 10]), 0);
        assert_eq!(q.offer(vec![3; 10]), 1);
        assert_eq!(q.bytes(), 20);
        assert_eq!(q.offer(vec![9; 26]), 1);
        assert_eq!(q.len(), 2);
        assert!(q.pop_front());
        assert!(q.pop_front());
        assert!(!q.pop_front());
        assert!(q.is_empty());
        assert_eq!(q.bytes(), 0);
    }

    #[test]
    fn queue_keeps_three_newest_in_fifo_order() {
        let mut q = BoundedQueue::new(3, 1000);
        let evicted: Vec<u64> = (1u8..=5).map(|i| q.offer(vec![i])).collect();
        assert_eq!(evicted, vec![0, 0, 0, 1, 1]);
        let mut seen = Vec::new();
        while let Some(f) = q.front() {
            seen.push(f[0]);
            q.pop_front();
        }
        assert_eq!(seen, vec![3, 4, 5]);
    }

    #[test]
    fn queue_byte_cap_evicts_and_oversize_is_dropped_without_eviction() {
        let mut q = BoundedQueue::new(10, 100);
        assert_eq!(q.offer(vec![1; 60]), 0);
        assert_eq!(q.offer(vec![2; 60]), 1);
        assert_eq!(q.len(), 1);
        assert_eq!(q.front().unwrap()[0], 2);
        assert_eq!(q.offer(vec![3; 101]), 1);
        assert_eq!(q.len(), 1);
        assert_eq!(q.bytes(), 60);
        assert_eq!(q.front().unwrap()[0], 2);
    }

    #[test]
    fn queue_bytes_always_equals_sum_of_lengths() {
        let mut q = BoundedQueue::new(4, 50);
        for i in 0..40usize {
            q.offer(vec![0; 1 + (i * 7) % 23]);
            if i % 5 == 0 {
                q.pop_front();
            }
            assert_eq!(q.recount(), q.bytes());
            assert!(q.bytes() <= 50);
            assert!(q.len() <= 4);
        }
        while q.pop_front() {}
        assert_eq!(q.bytes(), 0);
    }

    #[test]
    fn queue_zero_limits_are_clamped_to_one() {
        let mut q = BoundedQueue::new(0, 0);
        assert_eq!(q.offer(vec![1]), 0);
        assert_eq!(q.offer(vec![2]), 1);
        assert_eq!(q.len(), 1);
        assert_eq!(q.front().unwrap()[0], 2);
        assert_eq!(q.offer(vec![1, 2]), 1);
        assert_eq!(q.len(), 1);
    }

    fn secs(d: Duration) -> f64 {
        d.as_secs_f64()
    }

    #[test]
    fn backoff_with_zero_and_one_jitter_matches_the_table() {
        let (i, m) = (Duration::from_secs(1), Duration::from_secs(60));
        let lo: Vec<f64> = (1..=8)
            .map(|f| secs(compute_backoff(f, i, m, &mut || 0.0, None)))
            .collect();
        assert_eq!(lo, vec![0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]);
        let hi: Vec<f64> = (1..=8)
            .map(|f| secs(compute_backoff(f, i, m, &mut || 1.0, None)))
            .collect();
        assert_eq!(hi, vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0]);
    }

    #[test]
    fn backoff_floors_failures_and_never_overflows() {
        let (i, m) = (Duration::from_secs(1), Duration::from_secs(60));
        assert_eq!(
            compute_backoff(0, i, m, &mut || 0.0, None),
            compute_backoff(1, i, m, &mut || 0.0, None)
        );
        for f in [31u32, 64, 1000, u32::MAX] {
            let d = compute_backoff(f, i, m, &mut || 1.0, None);
            assert_eq!(d, m);
        }
    }

    #[test]
    fn backoff_honors_and_clamps_retry_after() {
        let (i, m) = (Duration::from_secs(1), Duration::from_secs(60));
        let five = Some(Duration::from_secs(5));
        assert_eq!(compute_backoff(3, i, m, &mut || 0.0, five), Duration::from_secs(5));
        assert_eq!(compute_backoff(3, i, m, &mut || 1.0, five), Duration::from_secs(5));
        assert_eq!(
            compute_backoff(1, i, m, &mut || 0.0, Some(Duration::from_secs(500))),
            m
        );
    }

    #[test]
    fn retry_after_accepts_only_short_integer_seconds() {
        assert_eq!(parse_retry_after("0"), Some(Duration::from_secs(0)));
        assert_eq!(parse_retry_after("7"), Some(Duration::from_secs(7)));
        assert_eq!(parse_retry_after(" 12 "), Some(Duration::from_secs(12)));
        assert_eq!(parse_retry_after("999999999"), Some(Duration::from_secs(999_999_999)));
        for bad in [
            "",
            "-1",
            "1.5",
            "Wed, 21 Oct 2015 07:28:00 GMT",
            "1234567890",
            "\u{0663}",
            "+5",
            "5s",
        ] {
            assert_eq!(parse_retry_after(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn sanitize_truncates_and_replaces_control_characters() {
        assert_eq!(sanitize("abcdef", 3), "abc");
        assert_eq!(sanitize("a\r\nb\0c\u{7f}d\u{85}e", 100), "a  b c d e");
        assert_eq!(sanitize("caf\u{e9}", 100), "caf\u{e9}");
        assert_eq!(sanitize("", 5), "");
    }

    #[test]
    fn jitter_rng_stays_in_unit_interval_and_differs_across_instances() {
        let mut a = JitterRng::new();
        for _ in 0..10_000 {
            let v = a.next_f64();
            assert!((0.0..1.0).contains(&v), "{v}");
        }
        let mut x = JitterRng::new();
        std::thread::sleep(Duration::from_millis(2));
        let mut y = JitterRng::new();
        let xs: Vec<u64> = (0..4).map(|_| x.next_f64().to_bits()).collect();
        let ys: Vec<u64> = (0..4).map(|_| y.next_f64().to_bits()).collect();
        assert_ne!(xs, ys);
    }

    #[test]
    fn jitter_rng_with_zero_seed_does_not_stick_at_zero() {
        let mut r = JitterRng::from_seed(0);
        let a = r.next_f64();
        let b = r.next_f64();
        assert!(a != b || a != 0.0);
    }

    #[test]
    fn backoff_never_exceeds_max_even_when_initial_is_larger() {
        let d = compute_backoff(
            1,
            Duration::from_secs(100),
            Duration::from_secs(10),
            &mut || 1.0,
            None,
        );
        assert_eq!(d, Duration::from_secs(10));
        let d = compute_backoff(2, Duration::from_millis(1), Duration::from_secs(1), &mut || f64::NAN, None);
        assert!(d <= Duration::from_secs(1));
    }

    #[test]
    fn sanitize_limits_by_characters_not_bytes() {
        assert_eq!(sanitize("\u{e9}\u{e9}\u{e9}", 2), "\u{e9}\u{e9}");
    }

    #[test]
    fn oversize_first_offer_on_empty_queue_is_dropped() {
        let mut q = BoundedQueue::new(5, 10);
        assert_eq!(q.offer(vec![0; 11]), 1);
        assert!(q.is_empty());
        assert_eq!(q.bytes(), 0);
    }
}
