//! Minimal blocking HTTP/1.1 client with keep-alive connection pooling and cached TLS config.
//! Used for S3-compatible storage and for the `kvistdb` command's remote mode.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Error, ErrorKind, Read, Result, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest status line or header line.
const MAX_LINE: u64 = 64 * 1024;
/// How long an idle keep-alive socket may stay in the pool before being closed.
const IDLE_TTL: Duration = Duration::from_secs(30);
/// Maximum idle keep-alive sockets kept per `(scheme, host, port)`.
const MAX_IDLE_PER_HOST: usize = 16;
/// Upper bound on distinct hosts tracked in the idle pool.
const MAX_IDLE_HOSTS: usize = 64;

static TLS_CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
static POOL: LazyLock<Pool> = LazyLock::new(Pool::new);

pub(crate) struct Request<'a> {
    /// `host:port`
    pub authority: &'a str,
    pub tls: bool,
    pub method: &'a str,
    /// Path and query.
    pub target: &'a str,
    /// Headers except `Host`, `Content-Length` and `Connection`. Must not contain line breaks.
    pub headers: &'a [(&'a str, &'a str)],
    pub body: &'a [u8],
    /// For each read and write.
    pub timeout: Duration,
    /// Fail when the response body is larger than this.
    pub max_response: u64,
}

pub(crate) fn send(req: &Request<'_>) -> Result<(u16, Vec<u8>)> {
    let resp = POOL.send_response(req)?;
    Ok((resp.status, resp.body))
}

pub(crate) fn send_response(req: &Request<'_>) -> Result<Response> {
    POOL.send_response(req)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PoolKey {
    scheme: &'static str,
    host: String,
    port: u16,
}

impl PoolKey {
    fn from_request(tls: bool, authority: &str) -> Self {
        let scheme = if tls { "https" } else { "http" };
        let default_port = if tls { 443 } else { 80 };
        if let Some(rest) = authority.strip_prefix('[')
            && let Some((host, after)) = rest.split_once(']')
        {
            let port = after
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(default_port);
            return Self {
                scheme,
                host: host.to_ascii_lowercase(),
                port,
            };
        }
        if let Some((host, port_str)) = authority.rsplit_once(':')
            && let Ok(port) = port_str.parse::<u16>()
        {
            return Self {
                scheme,
                host: host.to_ascii_lowercase(),
                port,
            };
        }
        Self {
            scheme,
            host: authority.to_ascii_lowercase(),
            port: default_port,
        }
    }
}

enum HttpStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl HttpStream {
    fn tcp(&self) -> &TcpStream {
        match self {
            Self::Plain(s) => s,
            Self::Tls(s) => s.get_ref(),
        }
    }

    fn set_timeouts(&self, timeout: Duration) -> Result<()> {
        let tcp = self.tcp();
        tcp.set_read_timeout(Some(timeout))?;
        tcp.set_write_timeout(Some(timeout))?;
        Ok(())
    }

    /// Best-effort non-blocking liveness probe before reusing an idle socket.
    fn is_alive(&mut self) -> bool {
        match self {
            Self::Plain(tcp) => {
                if tcp.set_nonblocking(true).is_err() {
                    return false;
                }
                let mut probe = [0u8; 1];
                let peek = tcp.peek(&mut probe);
                if tcp.set_nonblocking(false).is_err() {
                    return false;
                }
                matches!(peek, Err(e) if e.kind() == ErrorKind::WouldBlock)
            }
            Self::Tls(tls) => {
                // Check whether rustls already buffered a close_notify or unexpected plaintext.
                match tls.conn.process_new_packets() {
                    Ok(state)
                        if !state.peer_has_closed() && state.plaintext_bytes_to_read() == 0 => {}
                    _ => return false,
                }
                if tls.sock.set_nonblocking(true).is_err() {
                    return false;
                }
                let mut alive = false;
                // Drain any idle TLS 1.3 post-handshake records (e.g. NewSessionTicket) while
                // rejecting close_notify alerts, fatal alerts, TCP EOF, or unsolicited plaintext.
                for _ in 0..8 {
                    match tls.conn.read_tls(&mut tls.sock) {
                        Ok(0) => break,
                        Ok(_) => match tls.conn.process_new_packets() {
                            Ok(state)
                                if !state.peer_has_closed()
                                    && state.plaintext_bytes_to_read() == 0 => {}
                            _ => break,
                        },
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {
                            alive = true;
                            break;
                        }
                        Err(_) => break,
                    }
                }
                if tls.sock.set_nonblocking(false).is_err() {
                    return false;
                }
                alive
            }
        }
    }
}

impl Read for HttpStream {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for HttpStream {
    fn write(&mut self, buf: &[u8]) -> Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

struct IdleConn {
    stream: HttpStream,
    idle_since: Instant,
}

struct Pool {
    idle: Mutex<HashMap<PoolKey, Vec<IdleConn>>>,
    idle_ttl: Duration,
    max_idle_per_host: usize,
}

impl Pool {
    fn new() -> Self {
        Self::with_limits(IDLE_TTL, MAX_IDLE_PER_HOST)
    }

    fn with_limits(idle_ttl: Duration, max_idle_per_host: usize) -> Self {
        Self {
            idle: Mutex::new(HashMap::new()),
            idle_ttl,
            max_idle_per_host,
        }
    }

    fn checkout(&self, key: &PoolKey) -> Option<HttpStream> {
        loop {
            let mut expired = Vec::new();
            let candidate = {
                let mut map = self.idle.lock().unwrap_or_else(|e| e.into_inner());
                let mut chosen = None;
                let mut remove_key = false;
                if let Some(list) = map.get_mut(key) {
                    while let Some(conn) = list.pop() {
                        if conn.idle_since.elapsed() < self.idle_ttl {
                            chosen = Some(conn.stream);
                            break;
                        }
                        expired.push(conn);
                    }
                    remove_key = list.is_empty();
                }
                if remove_key {
                    map.remove(key);
                }
                chosen
            };
            drop(expired);
            let mut stream = candidate?;
            if stream.is_alive() {
                return Some(stream);
            }
        }
    }

    fn checkin(&self, key: PoolKey, stream: HttpStream) {
        if self.max_idle_per_host == 0 || self.idle_ttl.is_zero() {
            return;
        }
        let mut dropped = Vec::new();
        {
            let mut map = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            if !map.contains_key(&key) && map.len() >= MAX_IDLE_HOSTS {
                map.retain(|_, list| {
                    let mut i = 0;
                    while i < list.len() {
                        if list[i].idle_since.elapsed() >= self.idle_ttl {
                            dropped.push(list.remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    !list.is_empty()
                });
                if map.len() >= MAX_IDLE_HOSTS {
                    drop(map);
                    drop(dropped);
                    return;
                }
            }
            let list = map.entry(key).or_default();
            let mut i = 0;
            while i < list.len() {
                if list[i].idle_since.elapsed() >= self.idle_ttl {
                    dropped.push(list.remove(i));
                } else {
                    i += 1;
                }
            }
            while list.len() >= self.max_idle_per_host {
                dropped.push(list.remove(0));
            }
            list.push(IdleConn {
                stream,
                idle_since: Instant::now(),
            });
        }
        drop(dropped);
    }

    fn send_response(&self, req: &Request<'_>) -> Result<Response> {
        let mut head = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
            req.method,
            req.target,
            req.authority,
            req.body.len()
        );
        for (name, value) in req.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");

        let key = PoolKey::from_request(req.tls, req.authority);
        let result = if let Some(stream) = self.checkout(&key) {
            match self.run_on(stream, head.as_bytes(), req, &key) {
                Ok(resp) => Ok(resp),
                Err(ExchangeError::BeforeResponse(_)) => {
                    let fresh = open_stream(req)?;
                    self.run_on(fresh, head.as_bytes(), req, &key)
                        .map_err(ExchangeError::into_io)
                }
                Err(e) => Err(e.into_io()),
            }
        } else {
            let fresh = open_stream(req)?;
            self.run_on(fresh, head.as_bytes(), req, &key)
                .map_err(ExchangeError::into_io)
        };

        result.map_err(|e| match is_timeout(&e) {
            // The system calls it "resource temporarily unavailable".
            true => Error::new(
                ErrorKind::TimedOut,
                format!("no answer within {:?}", req.timeout),
            ),
            false => e,
        })
    }

    #[cfg(test)]
    fn send(&self, req: &Request<'_>) -> Result<(u16, Vec<u8>)> {
        let resp = self.send_response(req)?;
        Ok((resp.status, resp.body))
    }

    fn run_on(
        &self,
        stream: HttpStream,
        head: &[u8],
        req: &Request<'_>,
        key: &PoolKey,
    ) -> std::result::Result<Response, ExchangeError> {
        if let Err(e) = stream.set_timeouts(req.timeout) {
            return Err(ExchangeError::BeforeResponse(e));
        }
        let (resp, stream) = exchange(stream, head, req)?;
        if resp.keep_alive {
            self.checkin(key.clone(), stream);
        }
        Ok(resp)
    }
}

fn is_timeout(e: &Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

fn is_connection_closed(e: &Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::UnexpectedEof
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
    )
}

fn open_stream(req: &Request<'_>) -> Result<HttpStream> {
    let stream = connect(req.authority)?;
    let _ = stream.set_nodelay(true);
    stream.set_read_timeout(Some(req.timeout))?;
    stream.set_write_timeout(Some(req.timeout))?;
    if req.tls {
        Ok(HttpStream::Tls(Box::new(tls(stream, req.authority)?)))
    } else {
        Ok(HttpStream::Plain(stream))
    }
}

fn connect(authority: &str) -> Result<TcpStream> {
    let mut last = Error::new(ErrorKind::NotFound, "the host has no address");
    let addrs = authority.to_socket_addrs().map_err(|e| match e.kind() {
        ErrorKind::InvalidInput => e,
        // The resolver has no kinds of its own for this.
        _ => Error::new(ErrorKind::HostUnreachable, e),
    })?;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn tls_config() -> Result<Arc<rustls::ClientConfig>> {
    if let Some(cfg) = TLS_CONFIG.get() {
        return Ok(Arc::clone(cfg));
    }
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let cfg = Arc::new(config);
    Ok(Arc::clone(TLS_CONFIG.get_or_init(|| cfg)))
}

fn tls(
    stream: TcpStream,
    authority: &str,
) -> Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let host = authority.rsplit_once(':').map_or(authority, |(h, _)| h);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    let conn = rustls::ClientConnection::new(tls_config()?, name).map_err(Error::other)?;
    Ok(rustls::StreamOwned::new(conn, stream))
}

#[derive(Debug)]
pub(crate) struct Response {
    pub status: u16,
    pub body: Vec<u8>,
    pub etag: Option<String>,
    keep_alive: bool,
}

#[derive(Debug)]
enum ExchangeError {
    /// Connection failed before any response byte arrived (safe to retry on a reused socket).
    BeforeResponse(Error),
    /// Timeout or error after response bytes started arriving.
    Other(Error),
}

impl ExchangeError {
    fn into_io(self) -> Error {
        match self {
            Self::BeforeResponse(e) | Self::Other(e) => e,
        }
    }
}

fn exchange<S: Read + Write>(
    mut stream: S,
    head: &[u8],
    req: &Request<'_>,
) -> std::result::Result<(Response, S), ExchangeError> {
    let sent = stream
        .write_all(head)
        .and_then(|()| stream.write_all(req.body))
        .and_then(|()| stream.flush());
    match sent {
        Ok(()) => read_response(stream, req.method, req.max_response),
        Err(e) if is_timeout(&e) => Err(ExchangeError::Other(e)),
        // A server that refuses a request may answer and hang up before it has read all of it. This
        // has no effect with TLS, where a connection does not read after a failed write.
        Err(e) => match read_response(stream, req.method, req.max_response) {
            Ok((mut resp, stream)) if resp.status >= 400 => {
                // Only part of the request was written, so never reuse this socket.
                resp.keep_alive = false;
                Ok((resp, stream))
            }
            _ => Err(if is_connection_closed(&e) {
                ExchangeError::BeforeResponse(e)
            } else {
                ExchangeError::Other(e)
            }),
        },
    }
}

fn invalid(what: &str) -> Error {
    Error::new(
        ErrorKind::InvalidData,
        format!("invalid HTTP response: {what}"),
    )
}

fn read_line(reader: &mut impl BufRead) -> Result<String> {
    let mut line = Vec::new();
    reader.take(MAX_LINE).read_until(b'\n', &mut line)?;
    // Headers can have any encoding.
    let mut line = String::from_utf8_lossy(&line).into_owned();
    if !line.ends_with('\n') {
        return Err(if line.is_empty() {
            Error::new(ErrorKind::UnexpectedEof, "the server closed the connection")
        } else {
            invalid("unfinished line")
        });
    }
    line.truncate(line.trim_end().len());
    Ok(line)
}

fn read_status_line(
    reader: &mut impl BufRead,
    before_any_response: bool,
) -> std::result::Result<String, ExchangeError> {
    let mut line = Vec::new();
    match reader.take(MAX_LINE).read_until(b'\n', &mut line) {
        Ok(_) => {}
        Err(e) => {
            return Err(
                if before_any_response && line.is_empty() && is_connection_closed(&e) {
                    ExchangeError::BeforeResponse(e)
                } else {
                    ExchangeError::Other(e)
                },
            );
        }
    }
    let mut line = String::from_utf8_lossy(&line).into_owned();
    if !line.ends_with('\n') {
        return Err(if line.is_empty() {
            let e = Error::new(ErrorKind::UnexpectedEof, "the server closed the connection");
            if before_any_response {
                ExchangeError::BeforeResponse(e)
            } else {
                ExchangeError::Other(e)
            }
        } else {
            ExchangeError::Other(invalid("unfinished line"))
        });
    }
    line.truncate(line.trim_end().len());
    Ok(line)
}

fn read_response<S: Read>(
    stream: S,
    method: &str,
    max: u64,
) -> std::result::Result<(Response, S), ExchangeError> {
    let mut reader = BufReader::new(stream);
    let mut saw_any_response = false;
    loop {
        let status_line = read_status_line(&mut reader, !saw_any_response)?;
        saw_any_response = true;
        let is_http11 = status_line.starts_with("HTTP/1.1 ") || status_line == "HTTP/1.1";
        let status: u16 = status_line
            .strip_prefix("HTTP/1.")
            .and_then(|rest| rest.split_whitespace().nth(1)?.parse().ok())
            .ok_or_else(|| ExchangeError::Other(invalid("status line")))?;

        let mut length: Option<u64> = None;
        let mut has_transfer_encoding = false;
        let mut chunked = false;
        let mut server_close = false;
        let mut server_keep_alive = false;
        let mut etag: Option<String> = None;
        loop {
            let line = read_line(&mut reader).map_err(ExchangeError::Other)?;
            if line.is_empty() {
                break;
            }
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("content-length") {
                let parsed: u64 = value
                    .parse()
                    .map_err(|_| ExchangeError::Other(invalid("content-length")))?;
                if let Some(prev) = length
                    && prev != parsed
                {
                    return Err(ExchangeError::Other(invalid("conflicting content-length")));
                }
                length = Some(parsed);
            } else if name.eq_ignore_ascii_case("transfer-encoding") {
                has_transfer_encoding = true;
                chunked = value
                    .rsplit(',')
                    .next()
                    .is_some_and(|t| t.trim().eq_ignore_ascii_case("chunked"));
            } else if name.eq_ignore_ascii_case("connection") {
                for token in value.split(',').map(str::trim) {
                    if token.eq_ignore_ascii_case("close") {
                        server_close = true;
                    } else if token.eq_ignore_ascii_case("keep-alive") {
                        server_keep_alive = true;
                    }
                }
            } else if name.eq_ignore_ascii_case("etag") && !value.is_empty() {
                etag = Some(value.to_string());
            }
        }
        if (100..200).contains(&status) {
            continue;
        }

        let no_body = method.eq_ignore_ascii_case("HEAD") || status == 204 || status == 304;
        if has_transfer_encoding && (!chunked || length.is_some()) {
            // Ambiguous or non-chunked Transfer-Encoding framing: never reuse this connection.
            server_close = true;
        }
        let delimited = no_body || chunked || length.is_some();
        let mut body = Vec::new();
        let body_drained = if no_body {
            true
        } else {
            match read_body(&mut reader, &mut body, chunked, length, max) {
                Ok(()) => true,
                // The request failed, whatever happened to the explanation.
                Err(_) if status >= 400 => false,
                Err(e) => return Err(ExchangeError::Other(e)),
            }
        };

        let keep_alive = !server_close
            && (is_http11 || server_keep_alive)
            && delimited
            && body_drained
            && reader.buffer().is_empty();

        return Ok((
            Response {
                status,
                body,
                etag,
                keep_alive,
            },
            reader.into_inner(),
        ));
    }
}

fn read_body(
    reader: &mut impl BufRead,
    body: &mut Vec<u8>,
    chunked: bool,
    length: Option<u64>,
    max: u64,
) -> Result<()> {
    if chunked {
        return read_chunks(reader, body, max);
    }
    if let Some(length) = length {
        if length > max {
            return Err(invalid("body too large"));
        }
        reader.take(length).read_to_end(body)?;
        if body.len() as u64 != length {
            return Err(Error::new(ErrorKind::UnexpectedEof, "body cut off"));
        }
        return Ok(());
    }
    reader.take(max + 1).read_to_end(body)?;
    if body.len() as u64 > max {
        return Err(invalid("body too large"));
    }
    Ok(())
}

fn read_chunks(reader: &mut impl BufRead, body: &mut Vec<u8>, max: u64) -> Result<()> {
    loop {
        let line = read_line(reader)?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let size = u64::from_str_radix(size, 16).map_err(|_| invalid("chunk size"))?;
        if size == 0 {
            // Trailers.
            while !read_line(reader)?.is_empty() {}
            return Ok(());
        }
        let before = body.len() as u64;
        if size > max.saturating_sub(before) {
            return Err(invalid("body too large"));
        }
        reader.by_ref().take(size).read_to_end(body)?;
        if body.len() as u64 != before + size || !read_line(reader)?.is_empty() {
            return Err(invalid("chunk"));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn read(raw: &str, max: u64) -> Result<(u16, String)> {
        read_response(raw.as_bytes(), "GET", max)
            .map_err(ExchangeError::into_io)
            .map(|(resp, _)| (resp.status, String::from_utf8(resp.body).unwrap()))
    }

    #[test]
    fn reads_every_kind_of_body() {
        for (raw, want) in [
            (
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi there",
                (200, "hi"),
            ),
            (
                "HTTP/1.0 404 Not Found\r\n\r\nuntil the end",
                (404, "until the end"),
            ),
            ("HTTP/1.1 204\r\n\r\n", (204, "")),
            (
                "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\n\r\n\
                 3\r\nabc\r\nA;x=y\r\n0123456789\r\n0\r\nTrailer: x\r\n\r\n",
                (201, "abc0123456789"),
            ),
        ] {
            let (status, body) = read(raw, 100).unwrap();
            assert_eq!((status, body.as_str()), want);
        }
    }

    #[test]
    fn refuses_broken_and_oversized_responses() {
        for raw in [
            "",
            "SSH-2.0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhi",
            "HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n01234567890",
            "HTTP/1.1 200 OK\r\n\r\n01234567890",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n",
        ] {
            assert!(read(raw, 10).is_err(), "{raw}");
        }
    }

    fn ask(addr: std::net::SocketAddr, body: &[u8]) -> Result<(u16, Vec<u8>)> {
        send(&Request {
            authority: &addr.to_string(),
            tls: false,
            method: "POST",
            target: "/",
            headers: &[],
            body,
            timeout: Duration::from_millis(300),
            max_response: 1000,
        })
    }

    #[test]
    fn a_silent_server_is_a_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let e = ask(listener.local_addr().unwrap(), b"").unwrap_err();
        assert_eq!(e.kind(), ErrorKind::TimedOut);
        assert_eq!(e.to_string(), "no answer within 300ms");
    }

    #[test]
    fn an_early_refusal_is_not_lost() {
        /// Takes the start of a request, and has the answer ready when the rest does not fit.
        #[derive(Debug)]
        struct Refusing(std::io::Cursor<&'static [u8]>, usize);
        impl Read for Refusing {
            fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
                self.0.read(buf)
            }
        }
        impl Write for Refusing {
            fn write(&mut self, buf: &[u8]) -> Result<usize> {
                if self.1 == 0 {
                    return Err(ErrorKind::BrokenPipe.into());
                }
                let n = buf.len().min(self.1);
                self.1 -= n;
                Ok(n)
            }
            fn flush(&mut self) -> Result<()> {
                Ok(())
            }
        }
        let refused = |answer: &'static str| {
            let req = Request {
                authority: "h:1",
                tls: false,
                method: "POST",
                target: "/",
                headers: &[],
                body: &[b'x'; 1000],
                timeout: Duration::from_secs(1),
                max_response: 1000,
            };
            exchange(
                Refusing(std::io::Cursor::new(answer.as_bytes()), 100),
                b"head",
                &req,
            )
            .map_err(ExchangeError::into_io)
        };
        let (resp, _) = refused("HTTP/1.1 413 X\r\nContent-Length: 3\r\n\r\nbig").unwrap();
        assert_eq!((resp.status, resp.body.as_slice()), (413, &b"big"[..]));
        assert!(!resp.keep_alive);
        // Without all of the request, this can not be the answer to it.
        for answer in ["", "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"] {
            assert_eq!(refused(answer).unwrap_err().kind(), ErrorKind::BrokenPipe);
        }
    }

    #[test]
    fn tls_config_is_cached_once() {
        let a = tls_config().unwrap();
        let b = tls_config().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    /// Reads one HTTP/1.1 request (request line, headers, and Content-Length body) from `reader`.
    /// Returns `Ok(None)` on clean EOF before the request line.
    fn read_http_request(
        reader: &mut BufReader<&mut TcpStream>,
    ) -> Result<Option<(String, Vec<u8>)>> {
        let mut req_line = String::new();
        let n = reader.read_line(&mut req_line)?;
        if n == 0 {
            return Ok(None);
        }
        let mut content_len = 0usize;
        loop {
            let mut hdr = String::new();
            reader.read_line(&mut hdr)?;
            if hdr == "\r\n" || hdr == "\n" || hdr.is_empty() {
                break;
            }
            if let Some((k, v)) = hdr.split_once(':')
                && k.eq_ignore_ascii_case("content-length")
            {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0u8; content_len];
        reader.read_exact(&mut body)?;
        Ok(Some((req_line.trim().to_string(), body)))
    }

    #[test]
    fn reuses_keep_alive_connection_across_sequential_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let mut count = 0usize;
            while count < 4 {
                let req = {
                    let mut reader = BufReader::new(&mut stream);
                    read_http_request(&mut reader).unwrap()
                };
                let Some((req_line, body)) = req else {
                    break;
                };
                count += 1;
                match count {
                    1 => {
                        assert!(req_line.starts_with("GET /one HTTP/1.1"));
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
                            .unwrap();
                    }
                    2 => {
                        assert!(req_line.starts_with("PUT /two HTTP/1.1"));
                        assert_eq!(body, b"payload");
                        stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nfoo\r\n3\r\nbar\r\n0\r\n\r\n",
                            )
                            .unwrap();
                    }
                    3 => {
                        assert!(req_line.starts_with("HEAD /three HTTP/1.1"));
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9999\r\n\r\n")
                            .unwrap();
                    }
                    4 => {
                        assert!(req_line.starts_with("DELETE /four HTTP/1.1"));
                        stream
                            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                stream.flush().unwrap();
            }
        });

        let pool = Pool::new();
        let auth = addr.to_string();
        let call = |method, target, body| {
            pool.send(&Request {
                authority: &auth,
                tls: false,
                method,
                target,
                headers: &[],
                body,
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap()
        };

        assert_eq!(call("GET", "/one", b""), (200, b"hello".to_vec()));
        assert_eq!(call("PUT", "/two", b"payload"), (200, b"foobar".to_vec()));
        assert_eq!(call("HEAD", "/three", b""), (200, Vec::new()));
        assert_eq!(call("DELETE", "/four", b""), (204, Vec::new()));
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        drop(pool);
        server.join().unwrap();
    }

    #[test]
    fn respects_server_connection_close_and_close_delimited_responses() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            for i in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader).unwrap().unwrap();
                drop(reader);
                match i {
                    0 => {
                        stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nc1",
                            )
                            .unwrap();
                    }
                    1 => {
                        // Close-delimited body (no Content-Length or Transfer-Encoding).
                        stream.write_all(b"HTTP/1.1 200 OK\r\n\r\nc2").unwrap();
                    }
                    _ => {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nc3")
                            .unwrap();
                    }
                }
                stream.flush().unwrap();
            }
        });

        let pool = Pool::new();
        let auth = addr.to_string();
        let key = PoolKey::from_request(false, &auth);
        let get = |target| {
            pool.send(&Request {
                authority: &auth,
                tls: false,
                method: "GET",
                target,
                headers: &[],
                body: b"",
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap()
        };

        assert_eq!(get("/1"), (200, b"c1".to_vec()));
        assert!(!pool.idle.lock().unwrap().contains_key(&key));
        assert_eq!(get("/2"), (200, b"c2".to_vec()));
        assert!(!pool.idle.lock().unwrap().contains_key(&key));
        assert_eq!(get("/3"), (200, b"c3".to_vec()));
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        drop(pool);
        server.join().unwrap();
    }

    #[test]
    fn transparently_recovers_when_server_closes_idle_pooled_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            // Connection 1: responds keep-alive to req 1, then closes immediately while idle.
            {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader).unwrap().unwrap();
                drop(reader);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nr1")
                    .unwrap();
                stream.flush().unwrap();
                // Drop closes the socket while client considers it idle.
            }

            // Connection 2: responds keep-alive to req 2, then waits for req 3 bytes to arrive
            // and closes WITHOUT sending headers (simulates in-flight stale-socket EOF race).
            {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader).unwrap().unwrap();
                drop(reader);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nr2")
                    .unwrap();
                stream.flush().unwrap();
                // Wait for next request bytes, then hang up without answering.
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader);
            }

            // Connection 3: serves the retried req 3 cleanly.
            {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader).unwrap().unwrap();
                drop(reader);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nr3")
                    .unwrap();
                stream.flush().unwrap();
            }
        });

        let pool = Pool::new();
        let auth = addr.to_string();
        let get = |target| {
            pool.send(&Request {
                authority: &auth,
                tls: false,
                method: "GET",
                target,
                headers: &[],
                body: b"",
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap()
        };

        assert_eq!(get("/1"), (200, b"r1".to_vec()));
        // Give the server thread a moment to drop connection 1 (sending FIN while idle).
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(get("/2"), (200, b"r2".to_vec()));
        // Connection 2 is still open when req 3 checks it out, then drops before response headers;
        // single transparent retry on Connection 3 must succeed.
        assert_eq!(get("/3"), (200, b"r3".to_vec()));
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        drop(pool);
        server.join().unwrap();
    }

    #[test]
    fn evicts_idle_sockets_past_ttl_and_bounds_pool_size() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let _ = read_http_request(&mut reader).unwrap().unwrap();
                drop(reader);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .unwrap();
                stream.flush().unwrap();
                // Keep socket open briefly so TTL (not server close) triggers eviction.
                let mut buf = [0u8; 1];
                let _ = stream.read(&mut buf);
            }
        });

        let pool = Pool::with_limits(Duration::from_millis(30), 2);
        let auth = addr.to_string();
        let get = || {
            pool.send(&Request {
                authority: &auth,
                tls: false,
                method: "GET",
                target: "/",
                headers: &[],
                body: b"",
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap()
        };

        assert_eq!(get(), (200, b"ok".to_vec()));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(get(), (200, b"ok".to_vec()));
        assert_eq!(accepts.load(Ordering::SeqCst), 2);

        drop(pool);
        server.join().unwrap();

        // Also verify the per-host idle cap is strictly bounded.
        let bounded = Pool::with_limits(Duration::from_secs(30), 2);
        let bound_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let bound_addr = bound_listener.local_addr().unwrap();
        let key = PoolKey::from_request(false, &bound_addr.to_string());
        for _ in 0..3 {
            let client = TcpStream::connect(bound_addr).unwrap();
            let _accepted = bound_listener.accept().unwrap();
            bounded.checkin(key.clone(), HttpStream::Plain(client));
        }
        assert_eq!(
            bounded.idle.lock().unwrap().get(&key).map(Vec::len),
            Some(2)
        );
    }

    #[test]
    fn framing_and_version_edge_cases_disable_keep_alive_safely() {
        // HTTP/1.0 without Connection: keep-alive -> not reusable; with keep-alive -> reusable.
        let (r10_close, _) = read_response(
            b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok".as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert!(!r10_close.keep_alive);

        let (r10_ka, _) = read_response(
            b"HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\nok".as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert!(r10_ka.keep_alive);

        // Conflicting Content-Length headers are rejected.
        assert!(
            read_response(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 3\r\n\r\nok".as_slice(),
                "GET",
                100,
            )
            .is_err()
        );

        // Both Transfer-Encoding: chunked and Content-Length -> never reused.
        let (both, _) = read_response(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\n2\r\nok\r\n0\r\n\r\n"
                .as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert_eq!(both.body, b"ok");
        assert!(!both.keep_alive);

        // Non-chunked Transfer-Encoding with Content-Length -> never reused.
        let (non_chunked_te, _) = read_response(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nContent-Length: 2\r\n\r\nok".as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert!(!non_chunked_te.keep_alive);

        // 4xx with truncated body still returns status, but must NOT mark keep_alive.
        let (trunc_err, _) = read_response(
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 10\r\n\r\nshort".as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert_eq!(trunc_err.status, 400);
        assert!(!trunc_err.keep_alive);
    }

    #[test]
    fn recovers_across_post_get_delete_when_server_closes_without_header() {
        // Reproduces one-shot HTTP/1.1 servers (like `cli_hardening::fake_server`) that omit
        // `Connection: close` and drop the socket right after `write_all` — including when the
        // server's close races with the client's next `POST`/`GET`/`DELETE` on the pooled socket.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            for (i, want_method) in ["GET", "POST", "GET", "DELETE"].into_iter().enumerate() {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(&mut stream);
                let (req_line, _) = read_http_request(&mut reader).unwrap().unwrap();
                assert!(
                    req_line.starts_with(want_method),
                    "expected {want_method}, got {req_line}"
                );
                drop(reader);
                let body = format!("ok-{i}");
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
                stream.flush().unwrap();
                // On the first connection, wait for the client's next POST bytes to race onto the
                // pooled socket before dropping without answering (deterministic FIN/RST race).
                if i == 0 {
                    let mut reader = BufReader::new(&mut stream);
                    let _ = read_http_request(&mut reader);
                }
            }
        });

        let pool = Pool::new();
        let auth = addr.to_string();
        let call = |method, target, body| {
            pool.send(&Request {
                authority: &auth,
                tls: false,
                method,
                target,
                headers: &[],
                body,
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap()
        };

        assert_eq!(call("GET", "/branches/tmp", b""), (200, b"ok-0".to_vec()));
        assert_eq!(
            call("POST", "/branches", b"{\"name\":\"tmp\"}"),
            (200, b"ok-1".to_vec())
        );
        assert_eq!(
            call("GET", "/branches/tmp/connection", b""),
            (200, b"ok-2".to_vec())
        );
        assert_eq!(
            call("DELETE", "/branches/tmp", b""),
            (200, b"ok-3".to_vec())
        );
        assert_eq!(accepts.load(Ordering::SeqCst), 4);

        drop(pool);
        server.join().unwrap();
    }

    #[test]
    fn fresh_connection_eof_is_never_retried() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let mut reader = BufReader::new(&mut stream);
            let _ = read_http_request(&mut reader);
            // Close immediately without answering.
        });

        let pool = Pool::new();
        let auth = addr.to_string();
        let err = pool
            .send(&Request {
                authority: &auth,
                tls: false,
                method: "GET",
                target: "/",
                headers: &[],
                body: b"",
                timeout: Duration::from_secs(2),
                max_response: 4096,
            })
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        drop(pool);
        server.join().unwrap();
    }

    #[test]
    fn extracts_etag_case_insensitively_and_preserves_keep_alive_on_412() {
        let (r1, _) = read_response(
            b"HTTP/1.1 200 OK\r\netag: \"abc123\"\r\nContent-Length: 2\r\n\r\nok".as_slice(),
            "GET",
            100,
        )
        .unwrap();
        assert_eq!(r1.status, 200);
        assert_eq!(r1.etag.as_deref(), Some("\"abc123\""));
        assert!(r1.keep_alive);

        let (r2, _) = read_response(
            b"HTTP/1.1 100 Continue\r\nETag: \"ignored\"\r\n\r\nHTTP/1.1 200 OK\r\nETAG:   W/\"weak-1\"  \r\nContent-Length: 0\r\n\r\n"
                .as_slice(),
            "PUT",
            100,
        )
        .unwrap();
        assert_eq!(r2.status, 200);
        assert_eq!(r2.etag.as_deref(), Some("W/\"weak-1\""));
        assert!(r2.keep_alive);

        let (r3, _) = read_response(
            b"HTTP/1.1 412 Precondition Failed\r\nETag:   \r\nContent-Length: 4\r\n\r\nfail"
                .as_slice(),
            "PUT",
            100,
        )
        .unwrap();
        assert_eq!(r3.status, 412);
        assert_eq!(r3.etag, None);
        assert_eq!(r3.body, b"fail");
        assert!(r3.keep_alive);
    }
}
