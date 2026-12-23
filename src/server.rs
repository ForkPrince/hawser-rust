//! Standard-mode HTTP server, port of `internal/server/{http,middleware}.go`.

use crate::config::Config;
use crate::docker::compose::{ComposeClient, ComposeOperation, ComposeResult};
use crate::docker::{is_long_running_request, Client, Endpoint};
use crate::httpx::{
    copy_chunked, copy_raw, header_add, header_get, is_hop_by_hop, parse_request_head,
    request_body_kind, status_text, write_head, write_http_error, write_simple_response, BodyKind,
    BodyReader, BufferedStream, Headers, RequestBody, RequestHead,
};
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

// ---------------------------------------------------------------------------
// Auth rate limiter (middleware.go)
// ---------------------------------------------------------------------------

pub struct AuthRateLimiter {
    failures: Mutex<HashMap<String, Vec<Instant>>>,
    limit: usize,
    window: Duration,
    max_ips: usize,
}

impl AuthRateLimiter {
    pub fn new(limit: usize, window: Duration) -> Self {
        AuthRateLimiter {
            failures: Mutex::new(HashMap::new()),
            limit,
            window,
            max_ips: 10000,
        }
    }

    pub fn record_failure(&self, ip: &str) {
        let mut failures = self.failures.lock().unwrap();
        if failures.len() >= self.max_ips {
            failures.clear();
        }
        let now = Instant::now();
        let entry = failures.entry(ip.to_string()).or_default();
        prune(entry, now, self.window);
        entry.push(now);
    }

    pub fn is_blocked(&self, ip: &str) -> bool {
        let mut failures = self.failures.lock().unwrap();
        let now = Instant::now();
        let entry = failures.entry(ip.to_string()).or_default();
        prune(entry, now, self.window);
        entry.len() >= self.limit
    }

    pub fn cleanup(&self) {
        let mut failures = self.failures.lock().unwrap();
        let now = Instant::now();
        failures.retain(|_, attempts| {
            prune(attempts, now, self.window);
            !attempts.is_empty()
        });
    }
}

fn prune(attempts: &mut Vec<Instant>, now: Instant, window: Duration) {
    attempts.retain(|t| now.duration_since(*t) < window);
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

// ---------------------------------------------------------------------------
// Shared client setup (duplicated in Go server.Run / edge.Run)
// ---------------------------------------------------------------------------

pub async fn setup_clients(cfg: &Config) -> Result<(Arc<Client>, Arc<ComposeClient>), String> {
    let endpoint = Endpoint::from_config(&cfg.docker_host, &cfg.docker_socket)
        .map_err(|e| format!("failed to create Docker client: {e}"))?;
    let docker_client = Client::new(
        endpoint.clone(),
        cfg.docker_socket.clone(),
        cfg.request_timeout,
    )
    .await
    .map_err(|e| format!("failed to create Docker client: {e}"))?;
    let version = match docker_client.get_version().await {
        Ok(v) => {
            crate::log_info!("Connected to Docker {} (API {})", v.version, v.api_version);
            Some(v)
        }
        Err(e) => {
            crate::log_warn!("Could not get Docker version: {}", e);
            None
        }
    };
    let compose =
        ComposeClient::with_host(&cfg.docker_socket, &endpoint.describe(), &cfg.stacks_dir);
    if let Some(v) = &version {
        if !v.api_version.is_empty() {
            compose.set_api_version(&v.api_version);
            crate::log_debug!("Compose client using API version {}", v.api_version);
        }
    }
    compose.set_systemd_mode(&cfg.compose_systemd);
    crate::log_debug!("Compose stacks directory: {}", cfg.stacks_dir);
    Ok((Arc::new(docker_client), Arc::new(compose)))
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

pub struct ServerState {
    pub cfg: Arc<Config>,
    pub docker: Arc<Client>,
    pub compose: Arc<ComposeClient>,
    pub rate_limiter: Arc<AuthRateLimiter>,
}

pub async fn run<F: Future<Output = ()> + Send>(
    cfg: Arc<Config>,
    shutdown: F,
) -> Result<(), String> {
    let (docker, compose) = setup_clients(&cfg).await?;
    let state = Arc::new(ServerState {
        cfg: cfg.clone(),
        docker,
        compose,
        rate_limiter: Arc::new(AuthRateLimiter::new(10, Duration::from_secs(60))),
    });
    run_with_state(state, shutdown).await
}

pub async fn run_with_state<F: Future<Output = ()> + Send>(
    state: Arc<ServerState>,
    shutdown: F,
) -> Result<(), String> {
    let cfg = state.cfg.clone();
    let addr = format!("{}:{}", cfg.bind_address, cfg.port);
    let listener = bind_listener(&cfg.bind_address, cfg.port)
        .await
        .map_err(|e| format!("listen tcp {addr}: bind: {}", crate::docker::io_reason(&e)))?;

    let tls_acceptor = if cfg.tls_enabled() {
        crate::log_info!("Starting HTTPS server on {}", addr);
        let config = crate::tls::load_server_config(&cfg.tls_cert, &cfg.tls_key)
            .map_err(|e| format!("failed to load TLS certificates: {e}"))?;
        Some(tokio_rustls::TlsAcceptor::from(config))
    } else {
        crate::log_info!("Starting HTTP server on {}", addr);
        None
    };

    // Rate-limiter cleanup loop (5 minutes, like Go).
    let limiter = state.rate_limiter.clone();
    let cleanup = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(300));
        ticker.tick().await;
        loop {
            ticker.tick().await;
            limiter.cleanup();
        }
    });

    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            _ = &mut shutdown => {
                crate::log_info!("Shutting down server...");
                break Ok(());
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let state = state.clone();
                        let acceptor = tls_acceptor.clone();
                        tokio::spawn(async move {
                            handle_connection(stream, peer, state, acceptor).await;
                        });
                    }
                    Err(e) => {
                        break Err(e.to_string());
                    }
                }
            }
        }
    };
    cleanup.abort();
    result
}

pub async fn bind_listener(bind: &str, port: i64) -> std::io::Result<TcpListener> {
    if bind.is_empty() {
        return TcpListener::bind(("0.0.0.0", port as u16)).await;
    }
    if let Ok(ip) = bind.parse::<std::net::IpAddr>() {
        return TcpListener::bind(SocketAddr::new(ip, port as u16)).await;
    }
    TcpListener::bind((bind, port as u16)).await
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    state: Arc<ServerState>,
    tls_acceptor: Option<tokio_rustls::TlsAcceptor>,
) {
    let boxed: crate::httpx::BoxStream = match tls_acceptor {
        Some(acceptor) => match acceptor.accept(stream).await {
            Ok(tls) => Box::new(tls),
            Err(e) => {
                crate::log_debug!("TLS handshake error from {}: {}", peer, e);
                return;
            }
        },
        None => Box::new(stream),
    };
    let mut conn = BufferedStream::new(boxed);
    let mut first = true;
    loop {
        let head_timeout = if first {
            Duration::from_secs(30)
        } else {
            Duration::from_secs(60)
        };
        first = false;
        let head_bytes = match tokio::time::timeout(head_timeout, conn.read_head(1 << 20)).await {
            Ok(Ok(h)) => h,
            _ => return,
        };
        let req = match parse_request_head(&head_bytes) {
            Ok(r) => r,
            Err(_) => {
                let _ = write_http_error(&mut conn, 400, "Bad Request").await;
                return;
            }
        };
        let start = Instant::now();
        crate::log_debug!("--> {} {}", req.method, req.path());
        let keep_alive = req.keep_alive();
        let returned = handle_request(conn, &req, peer, &state).await;
        crate::log_debug!(
            "<-- {} {} ({})",
            req.method,
            req.path(),
            format_go_duration(start.elapsed())
        );
        match returned {
            Some(c) if keep_alive => conn = c,
            _ => return,
        }
    }
}

/// Returns the connection if it may be reused for another request.
async fn handle_request(
    mut conn: BufferedStream,
    req: &RequestHead,
    peer: SocketAddr,
    state: &ServerState,
) -> Option<BufferedStream> {
    let path = req.path();
    // Auth middleware (health exempt).
    if path != "/_hawser/health" && !state.cfg.token.is_empty() {
        let client_ip = peer.ip().to_string();
        if state.rate_limiter.is_blocked(&client_ip) {
            let _ = write_http_error(&mut conn, 429, "Too Many Requests").await;
            return None;
        }
        let token = header_get(&req.headers, "X-Hawser-Token").unwrap_or("");
        if !constant_time_eq(token.as_bytes(), state.cfg.token.as_bytes()) {
            state.rate_limiter.record_failure(&client_ip);
            let _ = write_http_error(&mut conn, 401, "Unauthorized").await;
            return None;
        }
    }

    match path.as_str() {
        "/_hawser/health" => {
            handle_health(&mut conn, state).await;
            drain_or_close(conn, req)
        }
        "/_hawser/info" => {
            handle_info(&mut conn, state).await;
            drain_or_close(conn, req)
        }
        "/_hawser/compose" => handle_compose(conn, req, state).await,
        _ => handle_proxy(conn, req, state).await,
    }
}

fn drain_or_close(conn: BufferedStream, req: &RequestHead) -> Option<BufferedStream> {
    match request_body_kind(&req.headers) {
        BodyKind::Empty | BodyKind::Length(0) => Some(conn),
        _ => None,
    }
}

async fn maybe_send_continue(conn: &mut BufferedStream, req: &RequestHead) {
    if let Some(expect) = header_get(&req.headers, "Expect") {
        if expect.eq_ignore_ascii_case("100-continue") {
            let _ = conn.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
            let _ = conn.flush().await;
        }
    }
}

async fn handle_health(conn: &mut BufferedStream, state: &ServerState) {
    match state.docker.ping().await {
        Err(e) => {
            let _ = write_http_error(conn, 503, &format!("Docker unhealthy: {e}")).await;
        }
        Ok(()) => {
            let _ = write_simple_response(
                conn,
                200,
                "application/json",
                br#"{"status":"healthy"}"#,
                &Vec::new(),
            )
            .await;
        }
    }
}

async fn handle_info(conn: &mut BufferedStream, state: &ServerState) {
    let docker_version = match state.docker.get_version().await {
        Ok(v) => v.version,
        Err(_) => "unknown".to_string(),
    };
    let hawser_version = if state.cfg.version.is_empty() {
        "dev".to_string()
    } else {
        state.cfg.version.clone()
    };
    // Go encodes a map: keys sorted alphabetically, trailing newline.
    let body = serde_json::json!({
        "agentId": state.cfg.agent_id,
        "agentName": state.cfg.agent_name,
        "capabilities": ["exec", "metrics", "events", "compose", "git-sync-delete"],
        "dockerVersion": docker_version,
        "hawserVersion": hawser_version,
        "mode": "standard",
        "uptime": crate::metrics::host_uptime(),
    });
    let mut bytes = serde_json::to_vec(&body).unwrap_or_default();
    bytes.push(b'\n');
    let _ = write_simple_response(conn, 200, "application/json", &bytes, &Vec::new()).await;
}

async fn handle_compose(
    mut conn: BufferedStream,
    req: &RequestHead,
    state: &ServerState,
) -> Option<BufferedStream> {
    if req.method != "POST" {
        let result = ComposeResult {
            success: false,
            error: "Method not allowed".to_string(),
            ..Default::default()
        };
        write_compose_result(&mut conn, 405, &result).await;
        return drain_or_close(conn, req);
    }
    maybe_send_continue(&mut conn, req).await;
    let (read_half, mut write_half) = tokio::io::split(conn);
    let body_bytes = {
        let kind = request_body_kind(&req.headers);
        let mut body = BodyReader::new_reader(read_half, kind);
        body.read_to_end().await.unwrap_or_default()
    };
    let op: ComposeOperation = match serde_json::from_slice(&body_bytes) {
        Ok(op) => op,
        Err(e) => {
            let result = ComposeResult {
                success: false,
                error: format!("Invalid request body: {e}"),
                ..Default::default()
            };
            write_compose_result(&mut write_half, 400, &result).await;
            return None;
        }
    };
    crate::log_debug!("Compose operation: {} on {}", op.operation, op.project_name);
    match state.compose.execute(&op, None, None).await {
        Err(e) => {
            let result = ComposeResult {
                success: false,
                error: format!("Compose error: {e}"),
                ..Default::default()
            };
            write_compose_result(&mut write_half, 500, &result).await;
        }
        Ok((result, _)) => {
            let status = if result.success { 200 } else { 500 };
            write_compose_result(&mut write_half, status, &result).await;
        }
    }
    None
}

async fn write_compose_result(
    conn: &mut (impl tokio::io::AsyncWrite + Unpin),
    status: u16,
    result: &ComposeResult,
) {
    let mut bytes = serde_json::to_vec(result).unwrap_or_default();
    bytes.push(b'\n');
    let _ = write_simple_response(conn, status, "application/json", &bytes, &Vec::new()).await;
}

async fn handle_proxy(
    mut conn: BufferedStream,
    req: &RequestHead,
    state: &ServerState,
) -> Option<BufferedStream> {
    let path = req.path();
    if is_exec_start_request(&path, &req.method) {
        return handle_exec_hijack(conn, req, state).await;
    }
    if is_events_request(&path, &req.method) {
        return handle_events_stream(conn, req, state).await;
    }

    maybe_send_continue(&mut conn, req).await;

    // Headers for Docker: first value only, hop-by-hop stripped. Host and
    // framing headers are not part of Go's Header map.
    let mut headers: Headers = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for (k, v) in &req.headers {
        if is_hop_by_hop(k)
            || k.eq_ignore_ascii_case("Host")
            || k.eq_ignore_ascii_case("Content-Length")
        {
            continue;
        }
        if seen.iter().any(|s| s.eq_ignore_ascii_case(k)) {
            continue;
        }
        seen.push(k.clone());
        header_add(&mut headers, k, v);
    }

    let kind = request_body_kind(&req.headers);
    let has_body = !matches!(kind, BodyKind::Empty | BodyKind::Length(0));
    // Split so the request body can stream to Docker while the response
    // streams back. Connections that carried a request body are closed
    // after the response (no keep-alive reuse); bodyless requests reuse.
    let (read_half, mut write_half) = tokio::io::split(conn);
    // Bodyless requests keep the read half so the connection can be
    // reused (keep-alive) after the response. Requests with a body hand
    // the read half to the Docker client and close afterwards
    // (Connection: close), a deliberate deviation from Go.
    let mut reusable_read = None;
    let request_body = match kind {
        BodyKind::Empty | BodyKind::Length(0) => {
            reusable_read = Some(read_half);
            RequestBody::Empty
        }
        BodyKind::Length(n) => {
            let body = BodyReader::new_reader(read_half, kind);
            RequestBody::Stream(Box::pin(body), Some(n))
        }
        _ => {
            let body = BodyReader::new_reader(read_half, kind);
            RequestBody::Stream(Box::pin(body), None)
        }
    };
    let streaming = is_streaming_request(&path, &req.method);
    let long_running = is_long_running_request(&path);
    let uri = req.request_uri();
    let started = Instant::now();
    let resp_result = if streaming || long_running {
        state
            .docker
            .stream_request(&req.method, &uri, &headers, request_body)
            .await
    } else {
        state
            .docker
            .request_raw(&req.method, &uri, &headers, request_body)
            .await
    };
    match resp_result {
        Err(e) => {
            crate::log_error!("Docker request failed: {}", e);
            let _ = write_http_error(&mut write_half, 502, &format!("Docker request failed: {e}"))
                .await;
            reusable_read.map(|r| r.unsplit(write_half))
        }
        Ok((resp, mut resp_body)) => {
            crate::log_debug!("Docker API: {} {} -> {}", req.method, uri, resp.status);
            let mut out_headers: Headers = Vec::new();
            for (k, v) in &resp.headers {
                if k.eq_ignore_ascii_case("Transfer-Encoding")
                    || k.eq_ignore_ascii_case("Content-Length")
                    || k.eq_ignore_ascii_case("Connection")
                    || k.eq_ignore_ascii_case("Keep-Alive")
                {
                    continue;
                }
                header_add(&mut out_headers, k, v);
            }
            let no_body = req.method.eq_ignore_ascii_case("HEAD")
                || resp.status == 204
                || resp.status == 304
                || (100..200).contains(&resp.status);
            let body_kind = resp_body.kind();
            if no_body {
                header_add(&mut out_headers, "Content-Length", "0");
            } else if let BodyKind::Length(n) = body_kind {
                header_add(&mut out_headers, "Content-Length", &n.to_string());
            } else {
                header_add(&mut out_headers, "Transfer-Encoding", "chunked");
            }
            if has_body {
                header_add(&mut out_headers, "Connection", "close");
            }
            let first = format!(
                "HTTP/1.1 {} {}",
                resp.status,
                if resp.reason.is_empty() {
                    status_text(resp.status)
                } else {
                    &resp.reason
                }
            );
            if write_head(&mut write_half, &first, &out_headers)
                .await
                .is_err()
            {
                return None;
            }
            let _ = write_half.flush().await;
            if no_body {
                return reusable_read.map(|r| r.unsplit(write_half));
            }
            // Non-streaming copies share the request-timeout budget, like
            // Go's http.Client.Timeout covering the body read.
            let copy_fut = async {
                if matches!(body_kind, BodyKind::Length(_)) {
                    copy_raw(&mut resp_body, &mut write_half, streaming).await
                } else {
                    copy_chunked(&mut resp_body, &mut write_half).await
                }
            };
            let copy_result = if streaming || long_running {
                copy_fut.await
            } else {
                let budget = state.docker.request_timeout();
                let remaining = budget.saturating_sub(started.elapsed());
                match tokio::time::timeout(remaining, copy_fut).await {
                    Ok(r) => r,
                    Err(_) => Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "context deadline exceeded (Client.Timeout exceeded while reading body)",
                    )),
                }
            };
            match copy_result {
                Ok(_) => reusable_read.map(|r| r.unsplit(write_half)),
                Err(e) => {
                    if streaming {
                        crate::log_error!("Stream error: {}", e);
                    }
                    None
                }
            }
        }
    }
}

async fn handle_exec_hijack(
    mut conn: BufferedStream,
    req: &RequestHead,
    state: &ServerState,
) -> Option<BufferedStream> {
    maybe_send_continue(&mut conn, req).await;
    const MAX_BODY: usize = 10 << 20;
    let kind = request_body_kind(&req.headers);
    let (client_read, mut conn) = tokio::io::split(conn);
    let mut body = BodyReader::new_reader(client_read, kind);
    let body_bytes = match body.read_to_end_limit(MAX_BODY).await {
        Ok(b) => b,
        Err(e) => {
            let _ = write_http_error(
                &mut conn,
                400,
                &format!(
                    "Failed to read request body: {}",
                    crate::docker::io_reason(&e)
                ),
            )
            .await;
            return None;
        }
    };
    let mut client_read = body.into_reader();

    let mut docker_conn = match state.docker.endpoint().dial().await {
        Ok(c) => c,
        Err(e) => {
            let _ = write_http_error(&mut conn, 502, &format!("Failed to connect to Docker: {e}"))
                .await;
            return None;
        }
    };
    let req_str = format!(
        "{} {} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Type: {}\r\nContent-Length: {}\r\n\r\n",
        req.method,
        req.request_uri(),
        header_get(&req.headers, "Content-Type").unwrap_or(""),
        body_bytes.len()
    );
    if docker_conn.write_all(req_str.as_bytes()).await.is_err()
        || docker_conn.write_all(&body_bytes).await.is_err()
    {
        let _ = write_http_error(&mut conn, 502, "Failed to send request to Docker").await;
        return None;
    }
    let _ = docker_conn.flush().await;

    let mut docker_buf = BufferedStream::new(docker_conn);
    let head = match docker_buf.read_head(1 << 20).await {
        Ok(h) => h,
        Err(e) => {
            let _ = write_http_error(
                &mut conn,
                502,
                &format!(
                    "Failed to read Docker response: {}",
                    crate::docker::io_reason(&e)
                ),
            )
            .await;
            return None;
        }
    };
    let status_line = String::from_utf8_lossy(&head)
        .lines()
        .next()
        .unwrap_or("")
        .to_string();
    let status_code: u16 = status_line
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);

    let interactive = header_get(&req.headers, "Upgrade") == Some("websocket")
        || header_get(&req.headers, "Connection") == Some("Upgrade");
    if !interactive {
        // Non-interactive exec: output as a normal HTTP response (always 200).
        let mut headers: Headers = Vec::new();
        header_add(
            &mut headers,
            "Content-Type",
            "application/vnd.docker.raw-stream",
        );
        header_add(&mut headers, "Transfer-Encoding", "chunked");
        if write_head(&mut conn, "HTTP/1.1 200 OK", &headers)
            .await
            .is_err()
        {
            return None;
        }
        let _ = conn.flush().await;
        let mut body = BodyReader::new(docker_buf, BodyKind::UntilClose);
        let _ = copy_chunked(&mut body, &mut conn).await;
        return None;
    }

    // Interactive: hijack and splice.
    let mut headers: Headers = Vec::new();
    header_add(
        &mut headers,
        "Content-Type",
        "application/vnd.docker.raw-stream",
    );
    header_add(&mut headers, "Connection", "Upgrade");
    header_add(&mut headers, "Upgrade", "tcp");
    let first = format!("HTTP/1.1 {} {}", status_code, status_text(status_code));
    if write_head(&mut conn, &first, &headers).await.is_err() {
        return None;
    }
    let _ = conn.flush().await;
    let (mut docker_read, mut docker_write) = tokio::io::split(docker_buf);
    tokio::select! {
        _ = tokio::io::copy(&mut docker_read, &mut conn) => {}
        _ = tokio::io::copy(&mut client_read, &mut docker_write) => {}
    }
    None
}

async fn handle_events_stream(
    mut conn: BufferedStream,
    req: &RequestHead,
    state: &ServerState,
) -> Option<BufferedStream> {
    let mut docker_conn = match state.docker.endpoint().dial().await {
        Ok(c) => c,
        Err(e) => {
            let _ = write_http_error(&mut conn, 502, &format!("Failed to connect to Docker: {e}"))
                .await;
            return None;
        }
    };
    let req_str = format!(
        "{} {} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\n\r\n",
        req.method,
        req.request_uri()
    );
    if docker_conn.write_all(req_str.as_bytes()).await.is_err() {
        let _ = write_http_error(&mut conn, 502, "Failed to send request to Docker").await;
        return None;
    }
    let _ = docker_conn.flush().await;
    let mut docker_buf = BufferedStream::new(docker_conn);
    let head = match docker_buf.read_head(1 << 20).await {
        Ok(h) => h,
        Err(e) => {
            let _ = write_http_error(
                &mut conn,
                502,
                &format!(
                    "Failed to read Docker response: {}",
                    crate::docker::io_reason(&e)
                ),
            )
            .await;
            return None;
        }
    };
    let resp = match crate::httpx::parse_response_head(&head) {
        Ok(r) => r,
        Err(e) => {
            let _ = write_http_error(
                &mut conn,
                502,
                &format!("Failed to read Docker response: {e}"),
            )
            .await;
            return None;
        }
    };
    let mut out_headers: Headers = Vec::new();
    for (k, v) in &resp.headers {
        if k.eq_ignore_ascii_case("Transfer-Encoding")
            || k.eq_ignore_ascii_case("Content-Length")
            || k.eq_ignore_ascii_case("Connection")
        {
            continue;
        }
        header_add(&mut out_headers, k, v);
    }
    header_add(&mut out_headers, "Transfer-Encoding", "chunked");
    let first = format!(
        "HTTP/1.1 {} {}",
        resp.status,
        if resp.reason.is_empty() {
            status_text(resp.status)
        } else {
            &resp.reason
        }
    );
    if write_head(&mut conn, &first, &out_headers).await.is_err() {
        return None;
    }
    let _ = conn.flush().await;

    let kind = crate::httpx::response_body_kind(&req.method, &resp);
    let mut body = BodyReader::new(docker_buf, kind);
    // Watch for client disconnect so the Docker socket closes promptly.
    let placeholder: crate::httpx::BoxStream = Box::new(tokio::io::empty());
    let real = std::mem::replace(&mut conn, BufferedStream::new(placeholder));
    let (mut client_read, mut client_write) = tokio::io::split(real);
    let copy_fut = copy_chunked(&mut body, &mut client_write);
    tokio::pin!(copy_fut);
    let mut watcher_buf = [0u8; 1024];
    loop {
        tokio::select! {
            result = &mut copy_fut => {
                if let Err(e) = result {
                    crate::log_debug!("Events stream closed: {}", e);
                }
                break;
            }
            read = client_read.read(&mut watcher_buf) => {
                match read {
                    Ok(0) | Err(_) => {
                        crate::log_debug!("Events stream closed by client");
                        break;
                    }
                    Ok(_) => continue,
                }
            }
        }
    }
    None
}

pub fn is_exec_start_request(path: &str, method: &str) -> bool {
    method == "POST" && path.contains("/exec/") && path.contains("/start")
}

pub fn is_events_request(path: &str, method: &str) -> bool {
    method == "GET" && path.ends_with("/events")
}

pub fn is_streaming_request(path: &str, method: &str) -> bool {
    if path.contains("/logs") && method == "GET" {
        return true;
    }
    if path.contains("/attach") {
        return true;
    }
    if path.contains("/exec/") && path.contains("/start") {
        return true;
    }
    if path.ends_with("/events") {
        return true;
    }
    if path.contains("/build") && method == "POST" {
        return true;
    }
    if (path.contains("/images/create") || path.contains("/images/push")) && method == "POST" {
        return true;
    }
    if path.contains("/wait") && method == "POST" {
        return true;
    }
    false
}

/// Format a duration like Go's `time.Duration.String()` (approximate for
/// the ranges a request log line sees).
pub fn format_go_duration(d: Duration) -> String {
    let nanos = d.as_nanos();
    if nanos < 1_000 {
        format!("{nanos}ns")
    } else if nanos < 1_000_000 {
        format!("{}µs", trim_float(nanos as f64 / 1_000.0))
    } else if nanos < 1_000_000_000 {
        format!("{}ms", trim_float(nanos as f64 / 1_000_000.0))
    } else {
        format!("{}s", trim_float(nanos as f64 / 1_000_000_000.0))
    }
}

fn trim_float(v: f64) -> String {
    let s = format!("{v:.3}");
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limiter_blocks_after_limit() {
        let rl = AuthRateLimiter::new(3, Duration::from_secs(60));
        assert!(!rl.is_blocked("1.2.3.4"));
        rl.record_failure("1.2.3.4");
        rl.record_failure("1.2.3.4");
        assert!(!rl.is_blocked("1.2.3.4"));
        rl.record_failure("1.2.3.4");
        assert!(rl.is_blocked("1.2.3.4"));
        assert!(!rl.is_blocked("5.6.7.8"));
    }

    #[test]
    fn streaming_classification() {
        assert!(is_streaming_request("/v1.44/containers/abc/logs", "GET"));
        assert!(!is_streaming_request("/v1.44/containers/abc/logs", "POST"));
        assert!(is_streaming_request("/v1.44/containers/abc/attach", "POST"));
        assert!(is_streaming_request("/v1.44/events", "GET"));
        assert!(is_streaming_request("/v1.44/build", "POST"));
        assert!(is_streaming_request("/v1.44/images/create", "POST"));
        assert!(is_streaming_request("/v1.44/containers/abc/wait", "POST"));
        assert!(!is_streaming_request("/v1.44/containers/json", "GET"));
        assert!(is_exec_start_request("/v1.44/exec/abc/start", "POST"));
        assert!(!is_exec_start_request("/v1.44/exec/abc/start", "GET"));
        assert!(is_events_request("/v1.44/events", "GET"));
        assert!(!is_events_request("/v1.44/events", "POST"));
    }

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secrex"));
        assert!(!constant_time_eq(b"secret", b"secret1"));
    }
}
