//! Minimal HTTP/1.1 implementation tuned for Hawser's needs: exact header
//! control, streaming bodies in both directions, connection hijacking for
//! exec, and unix-socket / TCP transports. This replaces Go's net/http
//! client+server for the agent's proxy paths.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

pub type Headers = Vec<(String, String)>;

pub trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
pub type BoxStream = Box<dyn AsyncStream>;

/// Canonicalize a header name like Go's `textproto.CanonicalMIMEHeaderKey`.
pub fn canonical_header(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut upper = true;
    for c in name.chars() {
        if upper && c.is_ascii_alphabetic() {
            out.push(c.to_ascii_uppercase());
        } else if !upper && c.is_ascii_alphabetic() {
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
        upper = c == '-';
    }
    out
}

pub fn header_get<'a>(headers: &'a Headers, name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

pub fn header_set(headers: &mut Headers, name: &str, value: &str) {
    let canon = canonical_header(name);
    headers.retain(|(k, _)| !k.eq_ignore_ascii_case(&canon));
    headers.push((canon, value.to_string()));
}

pub fn header_add(headers: &mut Headers, name: &str, value: &str) {
    headers.push((canonical_header(name), value.to_string()));
}

pub fn is_hop_by_hop(header: &str) -> bool {
    [
        "Connection",
        "Keep-Alive",
        "Proxy-Authenticate",
        "Proxy-Authorization",
        "Te",
        "Trailers",
        "Transfer-Encoding",
        "Upgrade",
    ]
    .iter()
    .any(|h| header.eq_ignore_ascii_case(h))
}

/// A stream with a pushback buffer (bytes read past an HTTP head).
pub struct BufferedStream {
    inner: BoxStream,
    buf: Vec<u8>,
    pos: usize,
}

impl BufferedStream {
    pub fn new(inner: BoxStream) -> Self {
        BufferedStream {
            inner,
            buf: Vec::new(),
            pos: 0,
        }
    }
    pub fn with_leftover(inner: BoxStream, leftover: Vec<u8>) -> Self {
        BufferedStream {
            inner,
            buf: leftover,
            pos: 0,
        }
    }
    pub fn buffered(&self) -> &[u8] {
        &self.buf[self.pos..]
    }
    pub fn into_inner(self) -> (BoxStream, Vec<u8>) {
        (self.inner, self.buf[self.pos..].to_vec())
    }
    /// Put bytes back in front of the buffered leftover (pool return).
    pub fn prepend(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut buf = Vec::with_capacity(bytes.len() + (self.buf.len() - self.pos));
        buf.extend_from_slice(bytes);
        buf.extend_from_slice(&self.buf[self.pos..]);
        self.buf = buf;
        self.pos = 0;
    }

    /// Read until the end of an HTTP head (`\r\n\r\n` or `\n\n`), returning
    /// the head bytes (without terminator). Leftover stays buffered.
    pub async fn read_head(&mut self, max: usize) -> io::Result<Vec<u8>> {
        loop {
            if let Some(idx) = find_subslice(&self.buf[self.pos..], b"\r\n\r\n") {
                let head = self.buf[self.pos..self.pos + idx].to_vec();
                self.pos += idx + 4;
                self.compact();
                return Ok(head);
            }
            if let Some(idx) = find_subslice(&self.buf[self.pos..], b"\n\n") {
                let head = self.buf[self.pos..self.pos + idx].to_vec();
                self.pos += idx + 2;
                self.compact();
                return Ok(head);
            }
            if self.buf.len() - self.pos > max {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP headers too long",
                ));
            }
            let mut chunk = [0u8; 4096];
            let n = self.inner.read(&mut chunk).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF",
                ));
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    fn compact(&mut self) {
        if self.pos > 0 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
    }
}

impl AsyncRead for BufferedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.buf.len() {
            let avail = &self.buf[self.pos..];
            let n = avail.len().min(out.remaining());
            out.put_slice(&avail[..n]);
            self.pos += n;
            if self.pos == self.buf.len() {
                self.buf.clear();
                self.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, out)
    }
}

impl AsyncWrite for BufferedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[derive(Debug, Clone)]
pub struct RequestHead {
    pub method: String,
    pub uri: String,
    pub version: String,
    pub headers: Headers,
}

impl RequestHead {
    /// Path portion of the request URI (no query), like Go's `r.URL.Path`.
    pub fn path(&self) -> String {
        let uri = self.uri.as_str();
        // Absolute-form (proxy style): strip scheme://authority.
        let rest = if let Some(idx) = uri.find("://") {
            match uri[idx + 3..].find('/') {
                Some(p) => &uri[idx + 3 + p..],
                None => "/",
            }
        } else {
            uri
        };
        let path = rest.split('?').next().unwrap_or("/");
        percent_decode_path(path)
    }
    /// Path + query as sent, like Go's `r.URL.RequestURI()`.
    pub fn request_uri(&self) -> String {
        let uri = self.uri.as_str();
        if let Some(idx) = uri.find("://") {
            match uri[idx + 3..].find('/') {
                Some(p) => return uri[idx + 3 + p..].to_string(),
                None => return "/".to_string(),
            }
        }
        if uri.is_empty() {
            "/".to_string()
        } else {
            uri.to_string()
        }
    }
    pub fn keep_alive(&self) -> bool {
        let conn = header_get(&self.headers, "Connection").unwrap_or("");
        if conn.eq_ignore_ascii_case("close") {
            return false;
        }
        if self.version == "HTTP/1.0" {
            return conn.eq_ignore_ascii_case("keep-alive");
        }
        true
    }
}

fn percent_decode_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&path[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Go `url.PathEscape` (segment mode).
pub fn path_escape(s: &str) -> String {
    let mut out = String::new();
    for &b in s.as_bytes() {
        let c = b as char;
        let unreserved = c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~');
        // Sub-delims allowed in a path segment (Go escapes ';', ',' and '?').
        let sub = matches!(
            c,
            '!' | '$' | '&' | '\'' | '(' | ')' | '*' | '+' | '=' | ':' | '@'
        );
        if unreserved || sub {
            out.push(c);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn parse_request_head(head: &[u8]) -> io::Result<RequestHead> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split('\n').map(|l| l.trim_end_matches('\r'));
    let first = lines.next().unwrap_or("");
    let parts: Vec<&str> = first.splitn(3, ' ').collect();
    if parts.len() < 3 || parts[0].is_empty() {
        return Err(invalid("malformed HTTP request"));
    }
    Ok(RequestHead {
        method: parts[0].to_string(),
        uri: parts[1].to_string(),
        version: parts[2].trim().to_string(),
        headers: parse_header_lines(lines),
    })
}

#[derive(Debug, Clone)]
pub struct ResponseHead {
    pub status: u16,
    pub reason: String,
    pub version: String,
    pub headers: Headers,
}

pub fn parse_response_head(head: &[u8]) -> io::Result<ResponseHead> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split('\n').map(|l| l.trim_end_matches('\r'));
    let first = lines.next().unwrap_or("");
    // HTTP/1.1 200 OK
    let mut split = first.splitn(3, ' ');
    let version = split.next().unwrap_or("").to_string();
    let status: u16 = split
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("malformed HTTP response"))?;
    let reason = split.next().unwrap_or("").trim().to_string();
    Ok(ResponseHead {
        status,
        reason,
        version,
        headers: parse_header_lines(lines),
    })
}

fn parse_header_lines<'a>(lines: impl Iterator<Item = &'a str>) -> Headers {
    let mut headers: Headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if (line.starts_with(' ') || line.starts_with('\t')) && !headers.is_empty() {
            // Obs-fold continuation.
            let last = headers.last_mut().unwrap();
            last.1.push(' ');
            last.1.push_str(line.trim());
            continue;
        }
        if let Some(idx) = line.find(':') {
            let name = canonical_header(line[..idx].trim());
            let value = line[idx + 1..].trim().to_string();
            headers.push((name, value));
        }
    }
    headers
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BodyKind {
    Empty,
    Length(u64),
    Chunked,
    UntilClose,
}

pub fn request_body_kind(headers: &Headers) -> BodyKind {
    if let Some(te) = header_get(headers, "Transfer-Encoding") {
        if te.to_ascii_lowercase().contains("chunked") {
            return BodyKind::Chunked;
        }
    }
    if let Some(cl) = header_get(headers, "Content-Length") {
        if let Ok(n) = cl.trim().parse::<u64>() {
            return BodyKind::Length(n);
        }
    }
    BodyKind::Empty
}

pub fn response_body_kind(method: &str, head: &ResponseHead) -> BodyKind {
    if method.eq_ignore_ascii_case("HEAD")
        || head.status == 204
        || head.status == 304
        || (100..200).contains(&head.status)
    {
        return BodyKind::Empty;
    }
    if let Some(te) = header_get(&head.headers, "Transfer-Encoding") {
        if te.to_ascii_lowercase().contains("chunked") {
            return BodyKind::Chunked;
        }
    }
    if let Some(cl) = header_get(&head.headers, "Content-Length") {
        if let Ok(n) = cl.trim().parse::<u64>() {
            return BodyKind::Length(n);
        }
    }
    BodyKind::UntilClose
}

/// Buffered async reader with pushback, used inside BodyReader.
/// The `Stream` variant keeps the connection recoverable so a fully-read
/// response body can return it to the Docker connection pool (Go's
/// http.Transport idle-connection reuse).
pub struct BufferedReader {
    inner: ReaderInner,
    buf: Vec<u8>,
    pos: usize,
}

enum ReaderInner {
    Generic(Pin<Box<dyn AsyncRead + Send>>),
    Stream(BufferedStream),
}

impl BufferedReader {
    pub fn new<R: AsyncRead + Send + 'static>(inner: R) -> Self {
        BufferedReader {
            inner: ReaderInner::Generic(Box::pin(inner)),
            buf: Vec::new(),
            pos: 0,
        }
    }
    pub fn from_stream(stream: BufferedStream) -> Self {
        BufferedReader {
            inner: ReaderInner::Stream(stream),
            buf: Vec::new(),
            pos: 0,
        }
    }
    pub fn buffered(&self) -> &[u8] {
        &self.buf[self.pos..]
    }
    /// Recover the underlying connection, if this reader wraps one.
    /// Any outer-buffered leftover is prepended back onto it.
    pub fn into_stream(self) -> Option<BufferedStream> {
        match self.inner {
            ReaderInner::Stream(mut stream) => {
                let leftover: Vec<u8> = self.buf[self.pos..].to_vec();
                stream.prepend(&leftover);
                Some(stream)
            }
            ReaderInner::Generic(_) => None,
        }
    }
    fn poll_read_inner(
        &mut self,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.inner {
            ReaderInner::Generic(r) => r.as_mut().poll_read(cx, out),
            ReaderInner::Stream(s) => Pin::new(s).poll_read(cx, out),
        }
    }
}

impl AsyncRead for BufferedReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.buf.len() {
            let avail = &self.buf[self.pos..];
            let n = avail.len().min(out.remaining());
            out.put_slice(&avail[..n]);
            self.pos += n;
            if self.pos == self.buf.len() {
                self.buf.clear();
                self.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        self.poll_read_inner(cx, out)
    }
}

/// Idle Docker connections available for reuse (Go Transport:
/// MaxIdleConnsPerHost=100).
pub type ConnPool = Arc<Mutex<Vec<BufferedStream>>>;
pub const MAX_IDLE_CONNS: usize = 100;

/// Async reader over an HTTP body with chunked/length/close framing.
pub struct BodyReader {
    conn: Option<BufferedReader>,
    kind: BodyKind,
    remaining: u64,
    chunk_remaining: u64,
    state: ChunkState,
    done: bool,
    /// Return the connection here on drop when the body was read to a
    /// clean end and the response allows keep-alive.
    pool: Option<ConnPool>,
}

impl Drop for BodyReader {
    fn drop(&mut self) {
        if !self.done {
            return;
        }
        if let (Some(pool), Some(conn)) = (self.pool.take(), self.conn.take()) {
            if let Some(stream) = conn.into_stream() {
                if let Ok(mut idle) = pool.lock() {
                    if idle.len() < MAX_IDLE_CONNS {
                        idle.push(stream);
                    }
                }
            }
        }
    }
}

#[derive(PartialEq)]
enum ChunkState {
    Size,
    Data,
    Trailer,
}

impl BodyReader {
    pub fn new(conn: BufferedStream, kind: BodyKind) -> Self {
        Self::with_reader(BufferedReader::from_stream(conn), kind)
    }

    pub fn new_reader<R: AsyncRead + Send + 'static>(reader: R, kind: BodyKind) -> Self {
        Self::with_reader(BufferedReader::new(reader), kind)
    }

    fn with_reader(conn: BufferedReader, kind: BodyKind) -> Self {
        let remaining = match kind {
            BodyKind::Length(n) => n,
            _ => 0,
        };
        BodyReader {
            conn: Some(conn),
            kind,
            remaining,
            chunk_remaining: 0,
            state: ChunkState::Size,
            done: kind == BodyKind::Empty || (kind == BodyKind::Length(0)),
            pool: None,
        }
    }

    /// Mark this body poolable: on drop after a clean EOF the connection
    /// returns to `pool` instead of closing.
    pub fn set_pool(&mut self, pool: ConnPool) {
        self.pool = Some(pool);
    }

    fn conn(&mut self) -> &mut BufferedReader {
        self.conn.as_mut().expect("body reader connection present")
    }

    pub fn into_reader(mut self) -> BufferedReader {
        self.pool = None;
        self.conn.take().expect("body reader connection present")
    }
    pub fn kind(&self) -> BodyKind {
        self.kind
    }
    pub fn is_done(&self) -> bool {
        self.done
    }
    pub async fn read_to_end_limit(&mut self, limit: usize) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; 32768];
        loop {
            if out.len() >= limit {
                break;
            }
            let want = buf.len().min(limit - out.len());
            let n = self.read(&mut buf[..want]).await?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        Ok(out)
    }
    pub async fn read_to_end(&mut self) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        self.read_to_end_into(&mut out).await?;
        Ok(out)
    }
    async fn read_to_end_into(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        let mut buf = vec![0u8; 32768];
        loop {
            let n = self.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            out.extend_from_slice(&buf[..n]);
        }
    }
}

impl AsyncRead for BodyReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.done || out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        match self.kind {
            BodyKind::Empty => Poll::Ready(Ok(())),
            BodyKind::Length(_) => {
                if self.remaining == 0 {
                    self.done = true;
                    return Poll::Ready(Ok(()));
                }
                let cap = (self.remaining as usize).min(out.remaining());
                let mut limited = out.take(cap);
                let before = limited.filled().len();
                match Pin::new(self.conn()).poll_read(cx, &mut limited) {
                    Poll::Ready(Ok(())) => {
                        let n = limited.filled().len() - before;
                        // SAFETY: `limited` borrowed `out`; advance the parent.
                        unsafe { out.assume_init(n) };
                        out.advance(n);
                        self.remaining -= n as u64;
                        if n == 0 {
                            self.done = true;
                            if self.remaining > 0 {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF",
                                )));
                            }
                        }
                        if self.remaining == 0 {
                            self.done = true;
                        }
                        Poll::Ready(Ok(()))
                    }
                    other => other,
                }
            }
            BodyKind::UntilClose => match Pin::new(self.conn()).poll_read(cx, out) {
                Poll::Ready(Ok(())) => {
                    if out.filled().is_empty() {
                        self.done = true;
                    }
                    Poll::Ready(Ok(()))
                }
                other => other,
            },
            BodyKind::Chunked => self.poll_read_chunked(cx, out),
        }
    }
}

impl BodyReader {
    fn poll_read_chunked(
        &mut self,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            match self.state {
                ChunkState::Size => {
                    // Need a full line buffered.
                    match self.conn_line(cx)? {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(line) => {
                            let size_str = line.split(';').next().unwrap_or("").trim();
                            let size = u64::from_str_radix(size_str, 16)
                                .map_err(|_| invalid("invalid chunk size"))?;
                            if size == 0 {
                                self.state = ChunkState::Trailer;
                            } else {
                                self.chunk_remaining = size;
                                self.state = ChunkState::Data;
                            }
                        }
                    }
                }
                ChunkState::Data => {
                    if self.chunk_remaining == 0 {
                        // Consume trailing CRLF after chunk data.
                        match self.conn_exact(cx, 2)? {
                            Poll::Pending => return Poll::Pending,
                            Poll::Ready(()) => {
                                self.state = ChunkState::Size;
                                continue;
                            }
                        }
                    }
                    let cap = (self.chunk_remaining as usize).min(out.remaining());
                    let mut limited = out.take(cap);
                    let before = limited.filled().len();
                    match Pin::new(self.conn()).poll_read(cx, &mut limited) {
                        Poll::Ready(Ok(())) => {
                            let n = limited.filled().len() - before;
                            unsafe { out.assume_init(n) };
                            out.advance(n);
                            self.chunk_remaining -= n as u64;
                            if n == 0 {
                                self.done = true;
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF",
                                )));
                            }
                            return Poll::Ready(Ok(()));
                        }
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    }
                }
                ChunkState::Trailer => match self.conn_line(cx)? {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(line) => {
                        if line.is_empty() {
                            self.done = true;
                            return Poll::Ready(Ok(()));
                        }
                    }
                },
            }
        }
    }

    /// Read one CRLF/LF-terminated line from the buffered connection.
    /// Returns Pending if more data is needed (buffering partial lines).
    fn conn_line(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<String>> {
        loop {
            let buffered: Vec<u8> = self.conn().buffered().to_vec();
            let buffered = &buffered[..];
            if let Some(idx) = buffered.iter().position(|&b| b == b'\n') {
                let line = String::from_utf8_lossy(&buffered[..idx])
                    .trim_end_matches('\r')
                    .to_string();
                // Consume idx+1 bytes via a scratch read.
                let mut scratch = vec![0u8; idx + 1];
                let mut rb = ReadBuf::new(&mut scratch);
                match Pin::new(self.conn()).poll_read(cx, &mut rb) {
                    Poll::Ready(Ok(())) => return Poll::Ready(Ok(line)),
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            if buffered.len() > 65536 {
                return Poll::Ready(Err(invalid("chunk header too long")));
            }
            // Pull more data into the buffer by reading through a temp.
            // We read into the connection's pushback via a small staging vec
            // stored in `buf` directly.
            let mut tmp = [0u8; 4096];
            let mut rb = ReadBuf::new(&mut tmp);
            match self.conn().poll_read_inner(cx, &mut rb) {
                Poll::Ready(Ok(())) => {
                    let filled = rb.filled();
                    if filled.is_empty() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "unexpected EOF",
                        )));
                    }
                    self.conn().buf.extend_from_slice(filled);
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            }
        }
    }

    fn conn_exact(&mut self, cx: &mut Context<'_>, n: usize) -> Poll<io::Result<()>> {
        while self.conn().buffered().len() < n {
            let mut tmp = [0u8; 4096];
            let mut rb = ReadBuf::new(&mut tmp);
            match self.conn().poll_read_inner(cx, &mut rb) {
                Poll::Ready(Ok(())) => {
                    let filled = rb.filled();
                    if filled.is_empty() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "unexpected EOF",
                        )));
                    }
                    self.conn().buf.extend_from_slice(filled);
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            }
        }
        let mut scratch = vec![0u8; n];
        let mut rb = ReadBuf::new(&mut scratch);
        match Pin::new(self.conn()).poll_read(cx, &mut rb) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub fn status_text(status: u16) -> &'static str {
    match status {
        100 => "Continue",
        101 => "Switching Protocols",
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Request Entity Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    }
}

pub async fn write_head(
    w: &mut (impl AsyncWrite + Unpin),
    first_line: &str,
    headers: &Headers,
) -> io::Result<()> {
    let mut out = String::with_capacity(512);
    out.push_str(first_line);
    out.push_str("\r\n");
    for (k, v) in headers {
        out.push_str(k);
        out.push_str(": ");
        out.push_str(v);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    w.write_all(out.as_bytes()).await
}

/// Write a complete response with Content-Length (Go `http.Error`-style
/// headers when `text_error` is set).
pub async fn write_simple_response(
    w: &mut (impl AsyncWrite + Unpin),
    status: u16,
    content_type: &str,
    body: &[u8],
    extra: &Headers,
) -> io::Result<()> {
    let mut headers: Headers = Vec::new();
    header_add(&mut headers, "Content-Type", content_type);
    for (k, v) in extra {
        header_add(&mut headers, k, v);
    }
    header_add(&mut headers, "Content-Length", &body.len().to_string());
    write_head(
        w,
        &format!("HTTP/1.1 {} {}", status, status_text(status)),
        &headers,
    )
    .await?;
    w.write_all(body).await?;
    w.flush().await
}

/// Go `http.Error`: body + "\n", text/plain, nosniff.
pub async fn write_http_error(
    w: &mut (impl AsyncWrite + Unpin),
    status: u16,
    message: &str,
) -> io::Result<()> {
    let body = format!("{message}\n");
    let mut extra = Vec::new();
    header_add(&mut extra, "X-Content-Type-Options", "nosniff");
    write_simple_response(
        w,
        status,
        "text/plain; charset=utf-8",
        body.as_bytes(),
        &extra,
    )
    .await
}

pub enum RequestBody {
    Empty,
    Bytes(Vec<u8>),
    /// Streaming body; `Some(len)` sends Content-Length, `None` chunked.
    Stream(Pin<Box<dyn AsyncRead + Send>>, Option<u64>),
}

pub fn response_keep_alive(resp: &ResponseHead) -> bool {
    let conn = header_get(&resp.headers, "Connection").unwrap_or("");
    if conn.eq_ignore_ascii_case("close") {
        return false;
    }
    if resp.version == "HTTP/1.0" {
        return conn.eq_ignore_ascii_case("keep-alive");
    }
    true
}

/// Send an HTTP request and read the response head, skipping interim
/// 1xx responses (except 101). Caller owns timeout/cancellation.
pub async fn send_request(
    mut conn: BufferedStream,
    method: &str,
    uri: &str,
    headers: &Headers,
    body: RequestBody,
    pool: Option<ConnPool>,
) -> io::Result<(ResponseHead, BodyReader)> {
    let mut hdrs = headers.clone();
    // Framing headers are owned here.
    hdrs.retain(|(k, _)| {
        !k.eq_ignore_ascii_case("Content-Length") && !k.eq_ignore_ascii_case("Transfer-Encoding")
    });
    match &body {
        RequestBody::Empty => {
            // Go's transport sends Content-Length: 0 for POST/PUT/PATCH
            // with no body; some Docker-compatible daemons/proxies
            // (Podman, socket proxies) reject or hang on its absence,
            // which breaks e.g. image-create update pulls.
            if matches!(method, "POST" | "PUT" | "PATCH") {
                header_add(&mut hdrs, "Content-Length", "0");
            }
        }
        RequestBody::Bytes(b) => {
            header_add(&mut hdrs, "Content-Length", &b.len().to_string());
        }
        RequestBody::Stream(_, Some(len)) => {
            header_add(&mut hdrs, "Content-Length", &len.to_string());
        }
        RequestBody::Stream(_, None) => {
            header_add(&mut hdrs, "Transfer-Encoding", "chunked");
        }
    }
    write_head(&mut conn, &format!("{method} {uri} HTTP/1.1"), &hdrs).await?;
    match body {
        RequestBody::Empty => {}
        RequestBody::Bytes(b) => conn.write_all(&b).await?,
        RequestBody::Stream(mut reader, len) => {
            if len.is_some() {
                tokio::io::copy(&mut reader, &mut conn).await?;
            } else {
                let mut buf = vec![0u8; 32768];
                loop {
                    let n = reader.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    conn.write_all(format!("{n:x}\r\n").as_bytes()).await?;
                    conn.write_all(&buf[..n]).await?;
                    conn.write_all(b"\r\n").await?;
                }
                conn.write_all(b"0\r\n\r\n").await?;
            }
        }
    }
    conn.flush().await?;

    loop {
        let head = conn.read_head(1 << 20).await?;
        let resp = parse_response_head(&head)?;
        if (100..200).contains(&resp.status) && resp.status != 101 {
            continue;
        }
        let kind = response_body_kind(method, &resp);
        let mut body = BodyReader::new(conn, kind);
        if let Some(pool) = pool {
            if kind != BodyKind::UntilClose && response_keep_alive(&resp) {
                body.set_pool(pool);
            }
        }
        return Ok((resp, body));
    }
}

/// Copy a body reader to a writer with chunked framing, flushing per chunk
/// (streaming semantics).
pub async fn copy_chunked(
    body: &mut BodyReader,
    w: &mut (impl AsyncWrite + Unpin),
) -> io::Result<u64> {
    let mut buf = vec![0u8; 32768];
    let mut total = 0u64;
    let result = async {
        loop {
            let n = body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            total += n as u64;
            w.write_all(format!("{n:x}\r\n").as_bytes()).await?;
            w.write_all(&buf[..n]).await?;
            w.write_all(b"\r\n").await?;
            w.flush().await?;
        }
        w.write_all(b"0\r\n\r\n").await?;
        w.flush().await?;
        Ok::<u64, io::Error>(total)
    }
    .await;
    result
}

/// Copy a body reader raw (Content-Length framing already declared).
pub async fn copy_raw(
    body: &mut BodyReader,
    w: &mut (impl AsyncWrite + Unpin),
    flush_each: bool,
) -> io::Result<u64> {
    let mut buf = vec![0u8; 32768];
    let mut total = 0u64;
    let result = async {
        loop {
            let n = body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            total += n as u64;
            w.write_all(&buf[..n]).await?;
            if flush_each {
                w.flush().await?;
            }
        }
        w.flush().await?;
        Ok::<u64, io::Error>(total)
    }
    .await;
    result
}

pub fn boxed_future<F: Future + Send + 'static>(
    f: F,
) -> Pin<Box<dyn Future<Output = F::Output> + Send>> {
    Box::pin(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_headers() {
        assert_eq!(canonical_header("x-hawser-token"), "X-Hawser-Token");
        assert_eq!(canonical_header("content-type"), "Content-Type");
        assert_eq!(canonical_header("ETag"), "Etag"); // Go does the same
    }

    #[test]
    fn path_escape_matches_go() {
        assert_eq!(path_escape("abc123"), "abc123");
        assert_eq!(path_escape("abc\r\nGET /evil"), "abc%0D%0AGET%20%2Fevil");
        assert_eq!(path_escape("../../secret"), "..%2F..%2Fsecret");
        assert_eq!(path_escape("id?foo=bar#frag"), "id%3Ffoo=bar%23frag");
    }

    #[test]
    fn request_uri_and_path() {
        let head =
            parse_request_head(b"GET /v1.44/containers/json?all=1 HTTP/1.1\r\nHost: x").unwrap();
        assert_eq!(head.path(), "/v1.44/containers/json");
        assert_eq!(head.request_uri(), "/v1.44/containers/json?all=1");
        let head = parse_request_head(b"GET http://localhost/_ping HTTP/1.1\r\nHost: x").unwrap();
        assert_eq!(head.path(), "/_ping");
    }

    #[tokio::test]
    async fn chunked_body_roundtrip() {
        let (client, server) = tokio::io::duplex(65536);
        let server_task = tokio::spawn(async move {
            let mut conn = BufferedStream::new(Box::new(server));
            let head = conn.read_head(1 << 20).await.unwrap();
            let req = parse_request_head(&head).unwrap();
            assert_eq!(req.method, "POST");
            let mut body = BodyReader::new(conn, request_body_kind(&req.headers));
            body.read_to_end().await.unwrap()
        });
        let mut headers = Vec::new();
        header_add(&mut headers, "Host", "localhost");
        let body = RequestBody::Stream(Box::pin(io::Cursor::new(b"hello world".to_vec())), None);
        // send_request waits for a response; drive it concurrently.
        let client_task = tokio::spawn(async move {
            let _ = send_request(
                BufferedStream::new(Box::new(client)),
                "POST",
                "/x",
                &headers,
                body,
                None,
            )
            .await;
        });
        let got = server_task.await.unwrap();
        assert_eq!(got, b"hello world");
        client_task.abort();
    }

    #[tokio::test]
    async fn response_chunked_and_length() {
        let (client, mut server) = tokio::io::duplex(65536);
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let _ = server.read(&mut buf).await.unwrap();
            server
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: 1\r\n\r\n")
                .await
                .unwrap();
        });
        let mut headers = Vec::new();
        header_add(&mut headers, "Host", "localhost");
        let (resp, mut body) = send_request(
            BufferedStream::new(Box::new(client)),
            "GET",
            "/_ping",
            &headers,
            RequestBody::Empty,
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(body.read_to_end().await.unwrap(), b"hello world");
        server_task.await.unwrap();
    }
}
