use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const CHUNK_SIZE: u64 = 4 * 1024 * 1024; // 4 MiB bounded Range chunks bypass YouTube's unbounded GET throttle
const MAX_TRACKED_URLS: usize = 256;
const MAX_HEADER_LINES: usize = 64;

struct UrlStore {
    map: HashMap<String, String>,
    order: VecDeque<String>,
}

impl UrlStore {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn insert(&mut self, token: String, url: String) {
        if self.map.len() >= MAX_TRACKED_URLS {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
        self.order.push_back(token.clone());
        self.map.insert(token, url);
    }

    fn get(&mut self, token: &str) -> Option<String> {
        let val = self.map.get(token).cloned()?;
        // LRU touch so long-lived pop-out players aren't evicted
        if let Some(pos) = self.order.iter().position(|t| t == token) {
            self.order.remove(pos);
            self.order.push_back(token.to_string());
        }
        Some(val)
    }
}

/// Local loopback HTTP proxy that translates mpv's unbounded GET requests into 4 MiB bounded
/// `Range: bytes=...` requests against `googlevideo.com`, avoiding YouTube's ~32 KB/s audio /
/// ~1 MB/s video throttle on unbounded streams.
pub struct StreamProxy {
    port: u16,
    store: Arc<Mutex<UrlStore>>,
    next_id: AtomicU64,
}

impl StreamProxy {
    pub fn start() -> Option<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").ok()?;
        let port = listener.local_addr().ok()?.port();
        let store = Arc::new(Mutex::new(UrlStore::new()));
        let agent = Arc::new(
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(8))
                .timeout_read(Duration::from_secs(15))
                .build(),
        );

        let store_accept = store.clone();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(stream) = conn else { continue };
                let s = store_accept.clone();
                let ag = agent.clone();
                thread::spawn(move || {
                    handle_client(stream, s, ag);
                });
            }
        });

        Some(Self {
            port,
            store,
            next_id: AtomicU64::new(1),
        })
    }

    pub fn wrap_url(&self, upstream: &str) -> String {
        if !should_proxy(upstream) {
            return upstream.to_string();
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let token = format!("{:x}-{id}", std::process::id());
        if let Ok(mut guard) = self.store.lock() {
            guard.insert(token.clone(), upstream.to_string());
        }
        format!("http://127.0.0.1:{}/s/{token}", self.port)
    }
}

fn extract_host(url: &str) -> Option<&str> {
    let rest = if let Some(r) = url.strip_prefix("https://") {
        r
    } else if let Some(r) = url.strip_prefix("http://") {
        r
    } else {
        return None;
    };
    let authority = rest.split(&['/', '?', '#'][..]).next()?;
    Some(authority.split(':').next().unwrap_or(authority))
}

fn should_proxy(url: &str) -> bool {
    let Some(host) = extract_host(url) else {
        return false;
    };
    let host_l = host.to_ascii_lowercase();
    if !host_l.ends_with(".googlevideo.com") || host_l.starts_with("manifest.") {
        return false;
    }
    let lower = url.to_ascii_lowercase();
    !lower.contains(".m3u8")
        && !lower.contains("manifest/hls")
        && !lower.contains("manifest/dash")
}

fn parse_clen(url: &str) -> Option<u64> {
    for marker in ["?clen=", "&clen="] {
        if let Some(pos) = url.find(marker) {
            let rest = &url[pos + marker.len()..];
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u64>() {
                if n > 0 {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn content_type_from_url(url: &str) -> &'static str {
    let lower = url.to_ascii_lowercase();
    if lower.contains("mime=audio%2fmp4") || lower.contains("mime=audio/mp4") {
        "audio/mp4"
    } else if lower.contains("mime=audio%2fwebm") || lower.contains("mime=audio/webm") {
        "audio/webm"
    } else if lower.contains("mime=video%2fwebm") || lower.contains("mime=video/webm") {
        "video/webm"
    } else if lower.contains("mime=video%2fmp4") || lower.contains("mime=video/mp4") {
        "video/mp4"
    } else {
        "application/octet-stream"
    }
}

/// Parses an HTTP `Range: bytes=...` header value against `total_len`, returning inclusive `(start, end)`.
fn parse_range_header(val: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let trimmed = val.trim();
    let spec = trimmed
        .get(..6)
        .filter(|p| p.eq_ignore_ascii_case("bytes="))
        .map(|_| trimmed[6..].trim())?;
    let (start_str, end_str) = spec.split_once('-')?;
    let s_str = start_str.trim();
    let e_str = end_str.trim();
    if s_str.is_empty() {
        let suffix = e_str.parse::<u64>().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some((start, total_len - 1));
    }
    let start = s_str.parse::<u64>().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if e_str.is_empty() {
        total_len - 1
    } else {
        e_str.parse::<u64>().ok()?.min(total_len - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

fn content_range_start(header_val: &str) -> Option<u64> {
    let trimmed = header_val.trim();
    let spec = trimmed
        .get(..6)
        .filter(|p| p.eq_ignore_ascii_case("bytes "))
        .map(|_| trimmed[6..].trim())?;
    let (start_str, _) = spec.split_once('-')?;
    start_str.trim().parse::<u64>().ok()
}

fn fetch_chunk(
    agent: &ureq::Agent,
    upstream: &str,
    cur: u64,
    chunk_end: u64,
) -> Result<ureq::Response, u16> {
    let range_val = format!("bytes={cur}-{chunk_end}");
    match agent.get(upstream).set("Range", &range_val).call() {
        Ok(r) => {
            let status = r.status();
            if status == 206 {
                if let Some(cr) = r.header("Content-Range") {
                    if let Some(start) = content_range_start(cr) {
                        if start != cur {
                            return Err(502);
                        }
                    }
                }
                Ok(r)
            } else if status == 200 && cur == 0 {
                Ok(r)
            } else {
                Err(502)
            }
        }
        Err(ureq::Error::Status(code, _)) => Err(code),
        Err(_) => Err(502),
    }
}

fn probe_total_len(agent: &ureq::Agent, upstream: &str) -> Option<u64> {
    if let Some(len) = parse_clen(upstream) {
        return Some(len);
    }
    let resp = agent.get(upstream).set("Range", "bytes=0-0").call().ok()?;
    let cr = resp.header("Content-Range")?;
    let (_, total_str) = cr.rsplit_once('/')?;
    total_str.trim().parse::<u64>().ok().filter(|&n| n > 0)
}

fn write_error_response(stream: &mut TcpStream, code: u16, reason: &str) {
    let msg = format!("HTTP/1.1 {code} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(msg.as_bytes());
}

fn handle_client(
    mut stream: TcpStream,
    store: Arc<Mutex<UrlStore>>,
    agent: Arc<ureq::Agent>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));

    let mut reader = match stream.try_clone() {
        Ok(c) => BufReader::new(c),
        Err(_) => return,
    };

    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    let is_head = method.eq_ignore_ascii_case("HEAD");
    if !is_head && !method.eq_ignore_ascii_case("GET") {
        write_error_response(&mut stream, 405, "Method Not Allowed");
        return;
    }

    let mut range_header: Option<String> = None;
    let mut line = String::new();
    for _ in 0..MAX_HEADER_LINES {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.trim().eq_ignore_ascii_case("range") {
                range_header = Some(v.trim().to_string());
            }
        }
    }

    let Some(token) = path.strip_prefix("/s/") else {
        write_error_response(&mut stream, 404, "Not Found");
        return;
    };
    let upstream = store.lock().ok().and_then(|mut g| g.get(token));
    let Some(upstream) = upstream else {
        write_error_response(&mut stream, 404, "Not Found");
        return;
    };

    let Some(total_len) = probe_total_len(&agent, &upstream) else {
        write_error_response(&mut stream, 502, "Bad Gateway");
        return;
    };

    let (is_partial, start, end) = match range_header {
        Some(ref r) => match parse_range_header(r, total_len) {
            Some((s, e)) => (true, s, e),
            None => {
                let hdr = format!(
                    "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total_len}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(hdr.as_bytes());
                return;
            }
        },
        None => (false, 0, total_len - 1),
    };

    // Open the first chunk BEFORE committing 200/206 headers so upstream 403/410/5xx propagate cleanly
    let first_chunk_end = (start + CHUNK_SIZE - 1).min(end);
    let mut pending_resp = if is_head {
        None
    } else {
        match fetch_chunk(&agent, &upstream, start, first_chunk_end) {
            Ok(r) => Some(r),
            Err(code) => {
                let reason = match code {
                    403 => "Forbidden",
                    404 => "Not Found",
                    410 => "Gone",
                    _ => "Bad Gateway",
                };
                write_error_response(&mut stream, code, reason);
                return;
            }
        }
    };

    let content_len = end - start + 1;
    let ctype = content_type_from_url(&upstream);
    let headers = if is_partial {
        format!(
            "HTTP/1.1 206 Partial Content\r\n\
             Content-Type: {ctype}\r\n\
             Content-Length: {content_len}\r\n\
             Content-Range: bytes {start}-{end}/{total_len}\r\n\
             Accept-Ranges: bytes\r\n\
             Connection: close\r\n\r\n"
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\n\
             Content-Type: {ctype}\r\n\
             Content-Length: {content_len}\r\n\
             Accept-Ranges: bytes\r\n\
             Connection: close\r\n\r\n"
        )
    };
    if stream.write_all(headers.as_bytes()).is_err() {
        return;
    }
    if is_head {
        let _ = stream.flush();
        return;
    }

    let mut cur = start;
    let mut buf = [0u8; 65536];
    let mut zero_progress_retries = 0u32;
    while cur <= end {
        let chunk_end = (cur + CHUNK_SIZE - 1).min(end);
        let expected = chunk_end - cur + 1;
        let resp = match pending_resp.take() {
            Some(r) => r,
            None => match fetch_chunk(&agent, &upstream, cur, chunk_end) {
                Ok(r) => r,
                Err(_) => {
                    zero_progress_retries += 1;
                    if zero_progress_retries > 2 {
                        return;
                    }
                    thread::sleep(Duration::from_millis(120));
                    continue;
                }
            },
        };

        let mut rdr = resp.into_reader();
        let mut sent_chunk: u64 = 0;
        loop {
            let remaining = (expected - sent_chunk) as usize;
            if remaining == 0 {
                break;
            }
            let to_read = remaining.min(buf.len());
            match rdr.read(&mut buf[..to_read]) {
                Ok(0) => break,
                Ok(n) => {
                    if stream.write_all(&buf[..n]).is_err() {
                        return;
                    }
                    sent_chunk += n as u64;
                }
                Err(_) => break,
            }
        }
        cur += sent_chunk;
        if sent_chunk == expected {
            zero_progress_retries = 0;
        } else if sent_chunk > 0 {
            // Forward progress made; reset retry budget and continue from updated `cur`
            zero_progress_retries = 0;
        } else {
            zero_progress_retries += 1;
            if zero_progress_retries > 2 {
                return;
            }
            thread::sleep(Duration::from_millis(120));
        }
    }
    let _ = stream.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_clen_extracts_content_length() {
        assert_eq!(
            parse_clen("https://rr.googlevideo.com/videoplayback?itag=140&clen=14595353&dur=901"),
            Some(14_595_353)
        );
        assert_eq!(
            parse_clen("https://rr.googlevideo.com/videoplayback?clen=42&x=1"),
            Some(42)
        );
        assert_eq!(
            parse_clen("https://rr.googlevideo.com/videoplayback?xclen=999"),
            None
        );
    }

    #[test]
    fn parse_range_header_handles_open_and_closed_ranges() {
        assert_eq!(parse_range_header("bytes=0-", 1000), Some((0, 999)));
        assert_eq!(parse_range_header("bytes=100-499", 1000), Some((100, 499)));
        assert_eq!(parse_range_header("bytes=900-5000", 1000), Some((900, 999)));
        assert_eq!(parse_range_header("bytes=-100", 1000), Some((900, 999)));
        assert_eq!(parse_range_header("bytes=1000-", 1000), None);
        assert_eq!(parse_range_header("bytes=500-200", 1000), None);
        // Non-ASCII multi-byte UTF-8 must never panic on byte-index slicing
        assert_eq!(parse_range_header("a€€", 1000), None);
    }

    #[test]
    fn wrap_url_only_proxies_googlevideo_streams() {
        assert!(should_proxy("https://rr1---sn.googlevideo.com/videoplayback?itag=140"));
        assert!(!should_proxy("https://manifest.googlevideo.com/api/manifest/hls_variant/x.m3u8"));
        assert!(!should_proxy("https://manifest.googlevideo.com/api/manifest/dash/x"));
        assert!(!should_proxy("https://example.com/video.mp4?ref=googlevideo.com"));

        let proxy = StreamProxy::start().unwrap();
        let raw = "https://example.com/video.mp4";
        assert_eq!(proxy.wrap_url(raw), raw);
        let wrapped = proxy.wrap_url("https://rr1---sn.googlevideo.com/videoplayback?itag=140&clen=10");
        assert!(wrapped.starts_with(&format!("http://127.0.0.1:{}/s/", proxy.port)));
    }
}
