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

    /// Next raw 64-bit value (xorshift64).
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    /// Uniform value in `0.0..1.0`.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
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

/// Fixed-vocabulary description of an I/O failure (never carries OS error text).
fn io_detail(kind: std::io::ErrorKind) -> String {
    use std::io::ErrorKind::*;
    match kind {
        TimedOut | WouldBlock => "timeout".to_string(),
        ConnectionRefused => "connection refused".to_string(),
        ConnectionReset | ConnectionAborted | BrokenPipe => "connection reset".to_string(),
        other => format!("io error: {other:?}"),
    }
}

fn retry_io(kind: std::io::ErrorKind) -> SendOutcome {
    retry(&io_detail(kind))
}

fn remaining(deadline: Instant) -> Option<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        None
    } else {
        Some(left)
    }
}

/// Header names the client always sets itself; user headers with these names are dropped.
const RESERVED_HEADERS: [&str; 6] = [
    "content-type",
    "content-length",
    "host",
    "connection",
    "transfer-encoding",
    "user-agent",
];

fn is_token_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
        })
}

/// Latin-1 bytes of a header value, or `None` when it holds CR, LF, NUL or a character above
/// U+00FF (such headers are skipped rather than sent).
fn latin1_value(value: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(value.len());
    for c in value.chars() {
        let n = c as u32;
        if n == 0 || n == 0x0a || n == 0x0d || n > 0xff {
            return None;
        }
        out.push(n as u8);
    }
    Some(out)
}

/// Builds the request head: fixed headers first, then the filtered user headers.
fn build_head(endpoint: &Endpoint, headers: &[(String, String)], body_len: usize) -> Vec<u8> {
    let mut head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nUser-Agent: postoffice-otel/1\r\n",
        endpoint.target, endpoint.host_header, body_len
    )
    .into_bytes();
    for (name, value) in headers {
        if !is_token_name(name) || RESERVED_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        let Some(v) = latin1_value(value) else {
            continue;
        };
        head.extend_from_slice(name.as_bytes());
        head.extend_from_slice(b": ");
        head.extend_from_slice(&v);
        head.extend_from_slice(b"\r\n");
    }
    head.extend_from_slice(b"\r\n");
    head
}

/// Parses `HTTP/1.<d> <ddd>[ reason]` strictly; the code must lie in 100..=599.
fn parse_status_line(line: &[u8]) -> Option<u16> {
    let rest = line.strip_prefix(b"HTTP/1.")?;
    let (&minor, rest) = rest.split_first()?;
    if !minor.is_ascii_digit() {
        return None;
    }
    let rest = rest.strip_prefix(b" ")?;
    if rest.len() < 3 || !rest[..3].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if rest.len() > 3 && rest[3] != b' ' {
        return None;
    }
    let code = (rest[0] - b'0') as u16 * 100 + (rest[1] - b'0') as u16 * 10 + (rest[2] - b'0') as u16;
    (100..=599).contains(&code).then_some(code)
}

/// Value of the first header named `name` (case-insensitive) in the head lines after the
/// status line.
fn find_header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then_some(v)
    })
}

/// POSTs `body` to `endpoint`. Never blocks past `timeout` in connect, write or read (name
/// resolution aside, which the caller bounds by detaching the worker on stop). Total: no
/// panics on hostile input, response head capped at 64 KiB and the body is never read.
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
    let mut last = "connect failed".to_string();
    for addr in addrs {
        let left = match remaining(deadline) {
            Some(l) => l,
            None => {
                last = "timeout".to_string();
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
        None => return retry(&last),
    };
    let _ = stream.set_nodelay(true);

    let head = build_head(endpoint, headers, body.len());
    let left = match remaining(deadline) {
        Some(l) => l,
        None => return retry("timeout"),
    };
    let _ = stream.set_write_timeout(Some(left));
    if let Err(e) = stream
        .write_all(&head)
        .and_then(|_| stream.write_all(body))
        .and_then(|_| stream.flush())
    {
        return retry_io(e.kind());
    }

    // Read the response head only (never to EOF), bounded in size and, via one overall
    // deadline, in time: the read timeout is reset to the remaining time before every read.
    let mut buf: Vec<u8> = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= RESPONSE_READ_CAP {
            return retry("response head too large");
        }
        let left = match remaining(deadline) {
            Some(l) => l,
            None => return retry("timeout"),
        };
        let _ = stream.set_read_timeout(Some(left));
        let want = chunk.len().min(RESPONSE_READ_CAP - buf.len());
        match stream.read(&mut chunk[..want]) {
            Ok(0) => return retry("connection closed"),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) => return retry_io(e.kind()),
        }
    };

    let head_bytes = &buf[..head_end];
    let first_line = head_bytes
        .split(|&b| b == b'\n')
        .next()
        .map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .unwrap_or(&[]);
    let code = match parse_status_line(first_line) {
        Some(c) => c,
        None => return retry("bad response"),
    };
    let head_text = String::from_utf8_lossy(head_bytes);

    // A declared body larger than we are willing to read marks a hostile or broken server.
    if let Some(len) = find_header(&head_text, "content-length") {
        let len = len.trim();
        let well_formed = !len.is_empty() && len.bytes().all(|b| b.is_ascii_digit());
        let too_big = well_formed
            && (len.len() > 12 || len.parse::<u64>().map_or(true, |n| n > RESPONSE_READ_CAP as u64));
        if too_big {
            return retry("response too large");
        }
    }

    match code {
        200..=299 => SendOutcome::Ok,
        429 | 502 | 503 | 504 => SendOutcome::Retry {
            retry_after: find_header(&head_text, "retry-after").and_then(parse_retry_after),
            detail: format!("HTTP {code}"),
        },
        _ => SendOutcome::Drop {
            detail: format!("HTTP {code}"),
        },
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

    // ---- http_post against a scripted collector ----
    use crate::otlp::test_support::{respond, respond_with, ScriptedCollector, Step};

    fn ep(port: u16) -> Endpoint {
        Endpoint {
            host: "127.0.0.1".to_string(),
            port,
            target: "/v1/metrics".to_string(),
            host_header: format!("127.0.0.1:{port}"),
            display: format!("http://127.0.0.1:{port}"),
        }
    }

    fn post(c: &ScriptedCollector, headers: &[(&str, &str)], body: &[u8]) -> SendOutcome {
        let hs: Vec<(String, String)> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        http_post(&ep(c.port()), &hs, body, Duration::from_secs(2))
    }

    fn post_step(step: Step) -> (SendOutcome, usize) {
        let c = ScriptedCollector::start(vec![step]);
        let out = post(&c, &[], b"{}");
        (out, c.count())
    }

    fn is_retry(o: &SendOutcome) -> bool {
        matches!(o, SendOutcome::Retry { .. })
    }

    #[test]
    fn wire_format_has_fixed_headers_and_exact_body() {
        let c = ScriptedCollector::start(vec![respond(200)]);
        let body = br#"{"a":1}"#;
        assert_eq!(post(&c, &[("x-token", "abc")], body), SendOutcome::Ok);
        let reqs = c.requests();
        assert_eq!(reqs.len(), 1);
        let head = reqs[0].head_text();
        let lines: Vec<&str> = head.split("\r\n").collect();
        assert_eq!(lines[0], "POST /v1/metrics HTTP/1.1");
        assert_eq!(lines[1], format!("Host: 127.0.0.1:{}", c.port()));
        assert_eq!(lines[2], "Content-Type: application/json");
        assert_eq!(lines[3], format!("Content-Length: {}", body.len()));
        assert_eq!(lines[4], "Connection: close");
        assert_eq!(lines[5], "User-Agent: postoffice-otel/1");
        assert_eq!(lines[6], "x-token: abc");
        assert_eq!(lines.len(), 7);
        assert_eq!(reqs[0].body, body.to_vec());
    }

    #[test]
    fn reserved_user_headers_cannot_override_fixed_ones() {
        let c = ScriptedCollector::start(vec![respond(200)]);
        let out = post(
            &c,
            &[
                ("Content-Type", "text/evil"),
                ("CONTENT-LENGTH", "1"),
                ("host", "evil.example"),
                ("Connection", "keep-alive"),
                ("Transfer-Encoding", "chunked"),
                ("user-agent", "evil"),
                ("x-keep", "yes"),
            ],
            b"{}",
        );
        assert_eq!(out, SendOutcome::Ok);
        let head = c.requests()[0].head_text().to_lowercase();
        assert_eq!(head.matches("content-type:").count(), 1);
        assert_eq!(head.matches("content-length:").count(), 1);
        assert_eq!(head.matches("host:").count(), 1);
        assert_eq!(head.matches("connection:").count(), 1);
        assert_eq!(head.matches("user-agent:").count(), 1);
        assert!(!head.contains("transfer-encoding"));
        assert!(!head.contains("evil"));
        assert!(head.contains("x-keep: yes"));
    }

    #[test]
    fn unsafe_header_values_are_skipped_and_latin1_is_one_byte() {
        let c = ScriptedCollector::start(vec![respond(200)]);
        let out = post(
            &c,
            &[
                ("x-crlf", "a\r\nInjected: 1"),
                ("x-nul", "a\0b"),
                ("x-wide", "\u{20ac}"),
                ("x-latin", "caf\u{e9}"),
                ("bad name", "v"),
                ("x-ok", "fine"),
            ],
            b"{}",
        );
        assert_eq!(out, SendOutcome::Ok);
        let raw = &c.requests()[0].head;
        let text = String::from_utf8_lossy(raw).to_lowercase();
        assert!(!text.contains("injected"));
        assert!(!text.contains("x-crlf"));
        assert!(!text.contains("x-nul"));
        assert!(!text.contains("x-wide"));
        assert!(!text.contains("bad name"));
        assert!(text.contains("x-ok: fine"));
        assert!(raw.windows(8).any(|w| w == b"caf\xe9\r\nx-"));
    }

    #[test]
    fn any_2xx_is_ok() {
        for code in [200u16, 202, 204, 299] {
            let (o, n) = post_step(respond(code));
            assert_eq!(o, SendOutcome::Ok, "{code}");
            assert_eq!(n, 1);
        }
    }

    #[test]
    fn retryable_statuses_retry_and_carry_retry_after() {
        for code in [429u16, 502, 503, 504] {
            let (o, _) = post_step(respond(code));
            assert_eq!(
                o,
                SendOutcome::Retry {
                    retry_after: None,
                    detail: format!("HTTP {code}")
                }
            );
            let (o, _) = post_step(respond_with(code, &[("retry-after", "7")]));
            match o {
                SendOutcome::Retry { retry_after, .. } => {
                    assert_eq!(retry_after, Some(Duration::from_secs(7)), "{code}")
                }
                other => panic!("{other:?}"),
            }
        }
        // Header name is matched case-insensitively; dates and junk are ignored.
        let (o, _) = post_step(respond_with(503, &[("Retry-After", "3")]));
        assert!(
            matches!(o, SendOutcome::Retry { retry_after: Some(d), .. } if d == Duration::from_secs(3))
        );
        let (o, _) = post_step(respond_with(
            503,
            &[("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT")],
        ));
        assert!(matches!(o, SendOutcome::Retry { retry_after: None, .. }));
    }

    #[test]
    fn non_retryable_statuses_drop_and_redirects_are_not_followed() {
        for code in [301u16, 307, 400, 401, 404, 413, 500, 501] {
            let c = ScriptedCollector::start(vec![respond_with(
                code,
                &[("Location", "http://127.0.0.1:1/elsewhere")],
            )]);
            let o = post(&c, &[], b"{}");
            assert_eq!(
                o,
                SendOutcome::Drop {
                    detail: format!("HTTP {code}")
                },
                "{code}"
            );
            assert_eq!(c.count(), 1, "{code} must not be followed or repeated");
        }
    }

    #[test]
    fn connection_refused_retries() {
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let o = http_post(&ep(port), &[], b"{}", Duration::from_secs(2));
        assert!(is_retry(&o), "{o:?}");
    }

    #[test]
    fn reset_before_response_retries() {
        let (o, _) = post_step(Step::Reset);
        assert!(is_retry(&o), "{o:?}");
    }

    #[test]
    fn eof_before_status_line_retries() {
        let (o, n) = post_step(Step::Raw(Vec::new()));
        assert!(is_retry(&o), "{o:?}");
        assert_eq!(n, 1);
    }

    #[test]
    fn garbage_status_lines_retry() {
        for raw in [
            &b"garbage\r\n\r\n"[..],
            b"HTTP/2 200 OK\r\n\r\n",
            b"HTTP/1.1 OK\r\n\r\n",
            b"HTTP/1.1 20 X\r\n\r\n",
            b"HTTP/1.1 2000 X\r\n\r\n",
            b"\xff\xfe\x00\x01\r\n\r\n",
            b"HTTP/1.1 200\r\n", // no head terminator, then EOF
        ] {
            let (o, _) = post_step(Step::Raw(raw.to_vec()));
            assert!(is_retry(&o), "{raw:?} -> {o:?}");
        }
    }

    #[test]
    fn status_codes_outside_100_599_retry() {
        for raw in [
            &b"HTTP/1.1 099 X\r\n\r\n"[..],
            b"HTTP/1.1 600 X\r\n\r\n",
            b"HTTP/1.1 999 X\r\n\r\n",
            b"HTTP/1.1 000 X\r\n\r\n",
        ] {
            let (o, _) = post_step(Step::Raw(raw.to_vec()));
            assert!(is_retry(&o), "{raw:?} -> {o:?}");
        }
    }

    #[test]
    fn oversize_response_head_retries_without_buffering_it_all() {
        let mut raw = b"HTTP/1.1 200 OK\r\nX-Big: ".to_vec();
        raw.extend(std::iter::repeat(b'a').take(300 * 1024));
        let (o, _) = post_step(Step::Raw(raw));
        assert!(is_retry(&o), "{o:?}");
    }

    #[test]
    fn huge_content_length_with_no_body_does_not_hang_or_allocate() {
        let started = Instant::now();
        let (o, _) = post_step(Step::Raw(
            b"HTTP/1.1 200 OK\r\nContent-Length: 99999999999\r\n\r\n".to_vec(),
        ));
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(is_retry(&o), "{o:?}");
    }

    #[test]
    fn response_body_is_never_needed_for_the_decision() {
        let (o, _) = post_step(Step::Respond {
            status: 200,
            headers: Vec::new(),
            body: vec![b'x'; 1024],
        });
        assert_eq!(o, SendOutcome::Ok);
    }

    #[test]
    fn hung_collector_ends_near_the_timeout() {
        let c = ScriptedCollector::start(vec![Step::Hang]);
        let started = Instant::now();
        let o = http_post(&ep(c.port()), &[], b"{}", Duration::from_millis(250));
        let took = started.elapsed();
        assert!(is_retry(&o), "{o:?}");
        assert!(took >= Duration::from_millis(200), "{took:?}");
        assert!(took < Duration::from_millis(900), "{took:?}");
    }

    #[test]
    fn trickling_collector_hits_the_overall_deadline_not_per_read() {
        let c = ScriptedCollector::start(vec![Step::Trickle(b"HTTP/1.1 200 OK\r\nX: ".to_vec())]);
        let started = Instant::now();
        let o = http_post(&ep(c.port()), &[], b"{}", Duration::from_millis(300));
        let took = started.elapsed();
        assert!(is_retry(&o), "{o:?}");
        assert!(took < Duration::from_millis(1000), "{took:?}");
    }

    #[test]
    fn detail_never_carries_response_text() {
        let c = ScriptedCollector::start(vec![Step::Raw(
            b"HTTP/1.1 503 TOP-SECRET-REASON\r\nX-Secret: hunter2\r\n\r\nbody-secret".to_vec(),
        )]);
        let o = post(&c, &[], b"{}");
        match o {
            SendOutcome::Retry { detail, .. } => {
                assert_eq!(detail, "HTTP 503");
                assert!(!detail.contains("SECRET") && !detail.contains("hunter2"));
            }
            other => panic!("{other:?}"),
        }
    }
}
