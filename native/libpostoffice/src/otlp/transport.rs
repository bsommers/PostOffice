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
}
