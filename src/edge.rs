//! Edge-mode WebSocket client, port of `internal/edge/client.go`:
//! hello/welcome handshake, heartbeat, metrics, Docker events, request
//! proxying, streaming, exec/attach sessions, reconnect with backoff,
//! and the health-check HTTP server.

use crate::config::Config;
use crate::docker::compose::{ComposeClient, ComposeOperation, ComposeResult, OnLine};
use crate::docker::{is_long_running_request, Client as DockerClient, ExecConfig};
use crate::httpx::{header_add, BodyReader, BufferedStream, Headers, RequestBody};
use crate::metrics::Collector;
use crate::protocol::*;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch, Notify};
use tokio_tungstenite::tungstenite::Message;

const MAX_EXEC_SESSIONS: usize = 100;
const MAX_STREAM_SESSIONS: usize = 100;

pub type StopReceiver = watch::Receiver<bool>;

pub fn stop_channel() -> (watch::Sender<bool>, StopReceiver) {
    watch::channel(false)
}

async fn wait_stop(stop: &mut StopReceiver) {
    loop {
        if *stop.borrow() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

fn stopped(stop: &StopReceiver) -> bool {
    *stop.borrow()
}

// ---------------------------------------------------------------------------
// Cancellation token (context.Context analogue)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl CancelToken {
    pub fn new() -> Self {
        CancelToken {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            self.notify.notified().await;
        }
    }
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Compose executor abstraction (fakeable in tests, like Go's interface)
// ---------------------------------------------------------------------------

pub type ComposeFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(ComposeResult, bool), String>> + Send + 'a>>;

pub trait ComposeExecutor: Send + Sync {
    fn execute<'a>(
        &'a self,
        op: &'a ComposeOperation,
        on_line: Option<OnLine>,
        deadline: Option<tokio::time::Instant>,
    ) -> ComposeFuture<'a>;
    fn is_available<'a>(&'a self) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;
}

impl ComposeExecutor for ComposeClient {
    fn execute<'a>(
        &'a self,
        op: &'a ComposeOperation,
        on_line: Option<OnLine>,
        deadline: Option<tokio::time::Instant>,
    ) -> ComposeFuture<'a> {
        Box::pin(async move { ComposeClient::execute(self, op, on_line, deadline).await })
    }
    fn is_available<'a>(&'a self) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move { ComposeClient::is_available(self).await })
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

enum Outgoing {
    Text(String),
    Pong(Vec<u8>),
    Close,
}

struct ExecSession {
    exec_id: String,
    docker_exec_id: String,
    container_id: String,
    attach: bool,
    writer: Mutex<Option<tokio::io::WriteHalf<crate::httpx::BoxStream>>>,
    read_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

pub struct Client {
    cfg: Arc<Config>,
    docker: Arc<DockerClient>,
    compose: Arc<dyn ComposeExecutor>,
    metrics: Collector,
    sender: Mutex<Option<mpsc::Sender<Outgoing>>>,
    streams: Mutex<HashMap<String, CancelToken>>,
    exec_sessions: Mutex<HashMap<String, Arc<ExecSession>>>,
    connected: AtomicBool,
}

pub async fn run(cfg: Arc<Config>, stop: StopReceiver) -> Result<(), String> {
    let (docker, compose) = crate::server::setup_clients(&cfg).await?;
    let client = Arc::new(Client {
        metrics: Collector::new(docker.clone()),
        cfg,
        docker,
        compose,
        sender: Mutex::new(None),
        streams: Mutex::new(HashMap::new()),
        exec_sessions: Mutex::new(HashMap::new()),
        connected: AtomicBool::new(false),
    });
    let health_client = client.clone();
    let health_stop = stop.clone();
    tokio::spawn(async move {
        health_client.start_health_server(health_stop).await;
    });
    client.run_with_reconnect(stop).await
}

impl Client {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    async fn run_with_reconnect(self: &Arc<Self>, mut stop: StopReceiver) -> Result<(), String> {
        let initial = self.cfg.reconnect_delay.max(0) as u64;
        let max_backoff = self.cfg.max_reconnect_delay.max(0) as u64;
        let mut backoff_secs = initial as f64;
        loop {
            if stopped(&stop) {
                return Ok(());
            }
            match self.connect().await {
                Ok(mut session) => {
                    backoff_secs = initial as f64;
                    self.run_session(&mut session, &mut stop).await;
                    session.writer_task.abort();
                    *self.sender.lock().unwrap() = None;
                }
                Err(e) => {
                    crate::log_error!("Connection failed: {}", e);
                }
            }
            if stopped(&stop) {
                return Ok(());
            }
            // ±25% jitter.
            let jitter = (rand_fraction() - 0.5) * backoff_secs / 2.0;
            let delay = Duration::from_secs_f64((backoff_secs + jitter).max(0.0));
            crate::log_info!("Reconnecting in {}...", format_go_duration_long(delay));
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = wait_stop(&mut stop) => return Ok(()),
            }
            backoff_secs *= 2.0;
            if backoff_secs > max_backoff as f64 {
                backoff_secs = max_backoff as f64;
            }
        }
    }

    async fn connect(self: &Arc<Self>) -> Result<Session, String> {
        crate::log_info!("Connecting to {}", self.cfg.dockhand_server_url);
        if self.cfg.dockhand_server_url.starts_with("ws://") {
            crate::log_warn!("WARNING: Using unencrypted WebSocket (ws://). Token and all traffic are sent in cleartext. Use wss:// in production.");
        }
        let url = parse_ws_url(&self.cfg.dockhand_server_url)?;
        let max_message = if self.cfg.max_message_size_mb > 0 {
            (self.cfg.max_message_size_mb as usize) << 20
        } else {
            256 << 20
        };
        let mut ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default();
        ws_config.max_message_size = Some(max_message);
        ws_config.max_frame_size = Some(max_message);

        let handshake = async {
            let tcp = tokio::net::TcpStream::connect((url.host.as_str(), url.port))
                .await
                .map_err(|e| {
                    format!(
                        "dial tcp {}:{}: connect: {}",
                        url.host,
                        url.port,
                        crate::docker::io_reason(&e)
                    )
                })?;
            let _ = tcp.set_nodelay(true);
            let stream: crate::httpx::BoxStream = if url.tls {
                if self.cfg.tls_skip_verify {
                    crate::log_warn!("TLS verification disabled - this is insecure!");
                }
                let tls_config =
                    crate::tls::load_client_config(&self.cfg.ca_cert, self.cfg.tls_skip_verify)?;
                let connector = tokio_rustls::TlsConnector::from(tls_config);
                let server_name = rustls::pki_types::ServerName::try_from(url.host.clone())
                    .map_err(|_| format!("invalid server name: {}", url.host))?;
                let tls = connector
                    .connect(server_name, tcp)
                    .await
                    .map_err(|e| e.to_string())?;
                Box::new(tls)
            } else {
                Box::new(tcp)
            };
            let mut request = tokio_tungstenite::tungstenite::handshake::client::Request::builder()
                .method("GET")
                .uri(&self.cfg.dockhand_server_url)
                .header("Host", &url.authority)
                .header("Connection", "Upgrade")
                .header("Upgrade", "websocket")
                .header("Sec-WebSocket-Version", "13")
                .header(
                    "Sec-WebSocket-Key",
                    tokio_tungstenite::tungstenite::handshake::client::generate_key(),
                );
            if let Some(auth) = &url.basic_auth {
                request = request.header("Authorization", format!("Basic {auth}"));
            }
            let request = request.body(()).map_err(|e| e.to_string())?;
            let (ws, _resp) =
                tokio_tungstenite::client_async_with_config(request, stream, Some(ws_config))
                    .await
                    .map_err(|e| e.to_string())?;
            Ok::<_, String>(ws)
        };
        let ws = match tokio::time::timeout(Duration::from_secs(10), handshake).await {
            Ok(Ok(ws)) => ws,
            Ok(Err(e)) => return Err(format!("WebSocket dial failed: {e}")),
            Err(_) => return Err("WebSocket dial failed: handshake timeout".to_string()),
        };

        let (mut sink, stream) = ws.split();
        let (tx, mut rx) = mpsc::channel::<Outgoing>(128);
        let writer_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let result = match msg {
                    Outgoing::Text(text) => sink.send(Message::Text(text.into())).await,
                    Outgoing::Pong(data) => sink.send(Message::Pong(data.into())).await,
                    Outgoing::Close => {
                        let frame = tokio_tungstenite::tungstenite::protocol::CloseFrame {
                            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
                            reason: "shutdown".into(),
                        };
                        let _ = sink.send(Message::Close(Some(frame))).await;
                        break;
                    }
                };
                if result.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
        });
        *self.sender.lock().unwrap() = Some(tx);

        let mut session = Session {
            stream,
            writer_task,
        };
        if let Err(e) = self.send_hello().await {
            session.writer_task.abort();
            *self.sender.lock().unwrap() = None;
            return Err(format!("failed to send hello: {e}"));
        }
        if let Err(e) = self.wait_for_welcome(&mut session).await {
            session.writer_task.abort();
            *self.sender.lock().unwrap() = None;
            return Err(format!("failed to receive welcome: {e}"));
        }
        crate::log_info!("Connected to Dockhand server");
        Ok(session)
    }

    async fn send_hello(self: &Arc<Self>) -> Result<(), String> {
        let docker_version = match self.docker.get_version().await {
            Ok(v) => v.version,
            Err(_) => "unknown".to_string(),
        };
        let hostname = crate::config::hostname();
        let mut capabilities = vec![
            CAPABILITY_EXEC.to_string(),
            CAPABILITY_METRICS.to_string(),
            CAPABILITY_EVENTS.to_string(),
            CAPABILITY_GIT_SYNC_DELETE.to_string(),
        ];
        if self.compose.is_available().await {
            capabilities.push(CAPABILITY_COMPOSE.to_string());
        }
        let hawser_version = if self.cfg.version.is_empty() {
            "dev".to_string()
        } else {
            self.cfg.version.clone()
        };
        let token_hash = crate::docker::sha256_hex(self.cfg.token.as_bytes());
        let hello = HelloMessage::new(
            &self.cfg.agent_id,
            &self.cfg.agent_name,
            &self.cfg.token,
            &token_hash,
            &docker_version,
            &hostname,
            &hawser_version,
            capabilities,
        );
        self.send_json(&hello).await
    }

    async fn wait_for_welcome(&self, session: &mut Session) -> Result<(), String> {
        let timeout = Duration::from_secs(self.cfg.welcome_timeout.max(0) as u64);
        let data = match tokio::time::timeout(timeout, session.next_data()).await {
            Ok(Ok(Some(data))) => data,
            Ok(Ok(None)) => return Err("websocket: close".to_string()),
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err("i/o timeout".to_string()),
        };
        let msg_type = parse_message_type(&data).map_err(|e| e.to_string())?;
        if msg_type == TYPE_ERROR {
            let err_msg: ErrorMessage = serde_json::from_slice(&data)
                .map_err(|e| format!("server error (failed to parse error message: {e})"))?;
            return Err(format!("server error: {}", err_msg.error));
        }
        if msg_type != TYPE_WELCOME {
            return Err(format!("expected welcome message, got {msg_type}"));
        }
        let welcome: WelcomeMessage = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        crate::log_info!(
            "Welcome received, environment ID: {}",
            welcome.environment_id
        );
        Ok(())
    }

    async fn run_session(self: &Arc<Self>, session: &mut Session, stop: &mut StopReceiver) {
        self.connected.store(true, Ordering::SeqCst);
        let done = CancelToken::new();
        let heartbeat = {
            let client = self.clone();
            let done = done.clone();
            tokio::spawn(async move { client.heartbeat_loop(done).await })
        };
        let metrics = {
            let client = self.clone();
            let done = done.clone();
            tokio::spawn(async move { client.metrics_loop(done).await })
        };
        let events = {
            let client = self.clone();
            let done = done.clone();
            tokio::spawn(async move { client.events_loop(done).await })
        };

        let read_deadline =
            Duration::from_secs((self.cfg.heartbeat_interval.saturating_mul(2)).max(60) as u64);
        loop {
            if stopped(stop) {
                self.close().await;
                break;
            }
            let next = tokio::time::timeout(read_deadline, session.next_message());
            tokio::select! {
                _ = wait_stop(stop) => {
                    self.close().await;
                    break;
                }
                result = next => {
                    match result {
                        Err(_) => {
                            crate::log_error!("Read error: i/o timeout");
                            break;
                        }
                        Ok(Err(e)) => {
                            crate::log_error!("Read error: {}", e);
                            break;
                        }
                        Ok(Ok(None)) => {
                            crate::log_error!("Read error: websocket: close");
                            break;
                        }
                        Ok(Ok(Some(SessionMessage::Data(data)))) => {
                            let client = self.clone();
                            tokio::spawn(async move {
                                client.handle_message(data).await;
                            });
                        }
                        Ok(Ok(Some(SessionMessage::Ping(data)))) => {
                            let tx = self.sender.lock().unwrap().clone();
                            if let Some(tx) = tx {
                                let _ = tx.send(Outgoing::Pong(data)).await;
                            }
                        }
                        Ok(Ok(Some(SessionMessage::Pong))) => {}
                    }
                }
            }
        }
        done.cancel();
        heartbeat.abort();
        metrics.abort();
        events.abort();
        self.connected.store(false, Ordering::SeqCst);
    }

    async fn close(&self) {
        // Close exec sessions without delivering exec_end (conn going away).
        let sessions: Vec<Arc<ExecSession>> = {
            let mut map = self.exec_sessions.lock().unwrap();
            map.drain().map(|(_, v)| v).collect()
        };
        let tx = self.sender.lock().unwrap().clone();
        if let Some(tx) = tx {
            let _ = tx.send(Outgoing::Close).await;
        }
        for session in sessions {
            close_exec_session(&session).await;
        }
    }

    pub async fn send_json<T: serde::Serialize>(&self, value: &T) -> Result<(), String> {
        let data = serde_json::to_string(value).map_err(|e| {
            crate::log_error!("Failed to marshal message: {}", e);
            e.to_string()
        })?;
        let preview: String = data.chars().take(200).collect();
        let preview = if preview.contains("\"token\"") {
            redact_token_field(&preview)
        } else {
            preview
        };
        crate::log_debug!(
            "Sending message: {} bytes, preview: {}",
            data.len(),
            preview
        );
        let tx = self
            .sender
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "not connected".to_string())?;
        tx.send(Outgoing::Text(data))
            .await
            .map_err(|_| "not connected".to_string())
    }

    async fn handle_message(self: &Arc<Self>, data: Vec<u8>) {
        let msg_type = match parse_message_type(&data) {
            Ok(t) => t,
            Err(e) => {
                crate::log_error!("Failed to parse message: {}", e);
                return;
            }
        };
        crate::log_debug!("Received message type: {}", msg_type);
        match msg_type.as_str() {
            TYPE_REQUEST => {
                let req: RequestMessage = match serde_json::from_slice(&data) {
                    Ok(r) => r,
                    Err(e) => {
                        crate::log_error!("Failed to parse request: {}", e);
                        return;
                    }
                };
                self.handle_request(req).await;
            }
            TYPE_PING => {
                if serde_json::from_slice::<PingMessage>(&data).is_ok() {
                    if let Err(e) = self.send_json(&PongMessage::new(unix_now())).await {
                        crate::log_warn!("Failed to send pong: {}", e);
                    }
                }
            }
            TYPE_PONG => {
                crate::log_debug!("Received pong from server");
            }
            TYPE_STREAM_END => {
                if let Ok(end) = serde_json::from_slice::<StreamEndMessage>(&data) {
                    self.cancel_stream(&end.request_id);
                }
            }
            TYPE_EXEC_START => {
                let msg: ExecStartMessage = match serde_json::from_slice(&data) {
                    Ok(m) => m,
                    Err(e) => {
                        crate::log_error!("Failed to parse exec_start: {}", e);
                        return;
                    }
                };
                let client = self.clone();
                tokio::spawn(async move {
                    client.handle_exec_start(msg).await;
                });
            }
            TYPE_EXEC_INPUT => {
                let msg: ExecInputMessage = match serde_json::from_slice(&data) {
                    Ok(m) => m,
                    Err(e) => {
                        crate::log_error!("Failed to parse exec_input: {}", e);
                        return;
                    }
                };
                self.handle_exec_input(&msg).await;
            }
            TYPE_EXEC_RESIZE => {
                let msg: ExecResizeMessage = match serde_json::from_slice(&data) {
                    Ok(m) => m,
                    Err(e) => {
                        crate::log_error!("Failed to parse exec_resize: {}", e);
                        return;
                    }
                };
                self.handle_exec_resize(&msg).await;
            }
            TYPE_EXEC_END => {
                let msg: ExecEndMessage = match serde_json::from_slice(&data) {
                    Ok(m) => m,
                    Err(e) => {
                        crate::log_error!("Failed to parse exec_end: {}", e);
                        return;
                    }
                };
                self.handle_exec_end(&msg).await;
            }
            other => {
                crate::log_warn!("Unknown message type: {}", other);
            }
        }
    }

    /// Timeout budget for a non-streaming request path (seconds; 0 = none).
    pub fn request_timeout(&self, path: &str) -> Duration {
        request_timeout_for(&self.cfg, path)
    }

    async fn handle_request(self: &Arc<Self>, req: RequestMessage) {
        crate::log_info!(
            "Docker API request: {} {} (streaming={})",
            req.method,
            req.path,
            req.streaming
        );
        let mut headers: Headers = Vec::new();
        if let Some(h) = &req.headers {
            for (k, v) in h {
                header_add(&mut headers, k, v);
            }
        }
        if req.streaming {
            self.handle_streaming_request(&req, &headers).await;
            return;
        }
        let timeout = self.request_timeout(&req.path);
        let deadline = if timeout.is_zero() {
            None
        } else {
            Some(tokio::time::Instant::now() + timeout)
        };
        if req.path == "/_hawser/compose" {
            self.handle_compose_request(&req, deadline).await;
            return;
        }
        let body: Option<Vec<u8>> = match &req.body {
            Some(raw) if !raw.get().is_empty() => {
                if req.is_binary {
                    let b64: String = match serde_json::from_str(raw.get()) {
                        Ok(s) => s,
                        Err(e) => {
                            let _ = self
                                .send_json(&ErrorMessage::new(
                                    &req.request_id,
                                    &format!("failed to parse base64 body: {e}"),
                                    "DECODE_ERROR",
                                ))
                                .await;
                            return;
                        }
                    };
                    match BASE64.decode(&b64) {
                        Ok(d) => Some(d),
                        Err(e) => {
                            let _ = self
                                .send_json(&ErrorMessage::new(
                                    &req.request_id,
                                    &format!("failed to decode base64 body: {e}"),
                                    "DECODE_ERROR",
                                ))
                                .await;
                            return;
                        }
                    }
                } else {
                    Some(raw.get().as_bytes().to_vec())
                }
            }
            _ => None,
        };
        let request_body = match body {
            Some(b) => RequestBody::Bytes(b),
            None => RequestBody::Empty,
        };
        // Long-running (prune) requests use the no-timeout stream client
        // in standard mode; in edge mode Go still uses RequestRaw but with
        // a no-timeout context. Our docker client bounds head reads by
        // REQUEST_TIMEOUT, so route prune via stream_request to match
        // the intended no-timeout behaviour.
        let resp_result = if is_long_running_request(&req.path) {
            self.docker
                .stream_request(&req.method, &req.path, &headers, request_body)
                .await
        } else {
            self.docker
                .request_raw(&req.method, &req.path, &headers, request_body)
                .await
        };
        let (resp, mut resp_body) = match resp_result {
            Ok(r) => r,
            Err(e) => {
                let _ = self
                    .send_json(&ErrorMessage::new(&req.request_id, &e, "DOCKER_ERROR"))
                    .await;
                return;
            }
        };
        const MAX_RESPONSE: usize = 100 << 20;
        let read_fut = resp_body.read_to_end_limit(MAX_RESPONSE);
        let resp_bytes = match deadline {
            Some(d) => match tokio::time::timeout_at(d, read_fut).await {
                Ok(Ok(b)) => b,
                Ok(Err(e)) => {
                    let _ = self
                        .send_json(&ErrorMessage::new(
                            &req.request_id,
                            &crate::docker::io_reason(&e),
                            "READ_ERROR",
                        ))
                        .await;
                    return;
                }
                Err(_) => {
                    let _ = self
                        .send_json(&ErrorMessage::new(
                            &req.request_id,
                            "context deadline exceeded",
                            "READ_ERROR",
                        ))
                        .await;
                    return;
                }
            },
            None => match read_fut.await {
                Ok(b) => b,
                Err(e) => {
                    let _ = self
                        .send_json(&ErrorMessage::new(
                            &req.request_id,
                            &crate::docker::io_reason(&e),
                            "READ_ERROR",
                        ))
                        .await;
                    return;
                }
            },
        };
        let mut resp_headers: BTreeMap<String, String> = BTreeMap::new();
        for (k, v) in &resp.headers {
            resp_headers.entry(k.clone()).or_insert_with(|| v.clone());
        }
        crate::log_info!(
            "Docker API response: {} {} -> {}",
            req.method,
            req.path,
            resp.status
        );
        let _ = self
            .send_json(&ResponseMessage::new(
                &req.request_id,
                resp.status as i64,
                Some(resp_headers),
                &resp_bytes,
            ))
            .await;
    }

    async fn handle_streaming_request(self: &Arc<Self>, req: &RequestMessage, headers: &Headers) {
        let cancel = CancelToken::new();
        let at_limit = {
            let mut streams = self.streams.lock().unwrap();
            if streams.len() >= MAX_STREAM_SESSIONS {
                true
            } else {
                streams.insert(req.request_id.clone(), cancel.clone());
                false
            }
        };
        if at_limit {
            crate::log_warn!(
                "Stream session limit reached ({}), rejecting request {}",
                MAX_STREAM_SESSIONS,
                req.request_id
            );
            let _ = self
                .send_json(&ErrorMessage::new(
                    &req.request_id,
                    "too many concurrent streams",
                    "SESSION_LIMIT",
                ))
                .await;
            return;
        }
        let resp_result = self
            .docker
            .stream_request(&req.method, &req.path, headers, RequestBody::Empty)
            .await;
        match resp_result {
            Err(e) => {
                let _ = self
                    .send_json(&ErrorMessage::new(&req.request_id, &e, "DOCKER_ERROR"))
                    .await;
            }
            Ok((_resp, mut body)) => {
                let mut buf = crate::pool::get_buffer();
                loop {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let read = tokio::select! {
                        _ = cancel.cancelled() => break,
                        r = body.read(&mut buf) => r,
                    };
                    match read {
                        Ok(0) => break,
                        Ok(n) => {
                            let data = buf[..n].to_vec();
                            let _ = self
                                .send_json(&StreamMessage::new(&req.request_id, data, ""))
                                .await;
                        }
                        Err(e) => {
                            if !cancel.is_cancelled() {
                                crate::log_error!("Stream read error: {}", e);
                            }
                            break;
                        }
                    }
                }
                crate::pool::put_buffer(buf);
            }
        }
        self.streams.lock().unwrap().remove(&req.request_id);
        let _ = self
            .send_json(&StreamEndMessage::new(&req.request_id, "completed"))
            .await;
    }

    async fn handle_compose_request(
        self: &Arc<Self>,
        req: &RequestMessage,
        deadline: Option<tokio::time::Instant>,
    ) {
        let body_raw = req.body.as_ref().map(|b| b.get()).unwrap_or("");
        let op: ComposeOperation = match serde_json::from_str(body_raw) {
            Ok(op) => op,
            Err(e) => {
                let _ = self
                    .send_json(&ErrorMessage::new(
                        &req.request_id,
                        &e.to_string(),
                        "PARSE_ERROR",
                    ))
                    .await;
                return;
            }
        };
        crate::log_info!("Compose operation: {} on {}", op.operation, op.project_name);
        let on_line: Option<OnLine> = if op.stream_output {
            let tx = self.sender.lock().unwrap().clone();
            let request_id = req.request_id.clone();
            Some(Arc::new(move |line: String| {
                if let Some(tx) = &tx {
                    let msg = StreamMessage::new(&request_id, line.into_bytes(), "");
                    if let Ok(text) = serde_json::to_string(&msg) {
                        let _ = tx.try_send(Outgoing::Text(text));
                    }
                }
            }))
        } else {
            None
        };
        match self.compose.execute(&op, on_line, deadline).await {
            Err(e) => {
                let _ = self
                    .send_json(&ErrorMessage::new(&req.request_id, &e, "COMPOSE_ERROR"))
                    .await;
            }
            Ok((mut result, deadline_exceeded)) => {
                self.annotate_compose_timeout(deadline_exceeded, &mut result);
                let resp_body = serde_json::to_vec(&result).unwrap_or_default();
                let status = if result.success { 200 } else { 500 };
                let _ = self
                    .send_json(&ResponseMessage::new(
                        &req.request_id,
                        status,
                        None,
                        &resp_body,
                    ))
                    .await;
            }
        }
    }

    pub fn annotate_compose_timeout(&self, deadline_exceeded: bool, result: &mut ComposeResult) {
        annotate_compose_timeout(self.cfg.compose_timeout, deadline_exceeded, result);
    }

    fn cancel_stream(&self, request_id: &str) {
        if let Some(cancel) = self.streams.lock().unwrap().get(request_id) {
            cancel.cancel();
        }
    }

    async fn heartbeat_loop(self: &Arc<Self>, done: CancelToken) {
        let interval = if self.cfg.heartbeat_interval > 0 {
            Duration::from_secs(self.cfg.heartbeat_interval as u64)
        } else {
            Duration::from_secs(30)
        };
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = done.cancelled() => return,
                _ = ticker.tick() => {
                    if let Err(e) = self.send_json(&PingMessage::new(unix_now())).await {
                        crate::log_warn!("Failed to send ping: {}", e);
                    }
                }
            }
        }
    }

    async fn metrics_loop(self: &Arc<Self>, done: CancelToken) {
        let mut ticker = tokio::time::interval(Duration::from_secs(30));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = done.cancelled() => return,
                _ = ticker.tick() => {
                    let metrics = self.metrics.collect().await;
                    if let Err(e) = self
                        .send_json(&MetricsMessage::new(unix_now(), metrics))
                        .await
                    {
                        crate::log_warn!("Failed to send metrics: {}", e);
                    }
                }
            }
        }
    }

    async fn events_loop(self: &Arc<Self>, done: CancelToken) {
        let initial = Duration::from_secs(5);
        let mut reconnect_delay = initial;
        loop {
            if done.is_cancelled() {
                return;
            }
            let start = std::time::Instant::now();
            let result = self.stream_events(&done).await;
            let duration = start.elapsed();
            if let Err(e) = result {
                if !done.is_cancelled() {
                    crate::log_warn!("Docker events stream error: {}", e);
                }
            }
            if duration >= Duration::from_secs(30) {
                reconnect_delay = initial;
            }
            tokio::select! {
                _ = done.cancelled() => return,
                _ = tokio::time::sleep(reconnect_delay) => {
                    reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(60));
                }
            }
        }
    }

    async fn stream_events(self: &Arc<Self>, done: &CancelToken) -> Result<(), String> {
        let mut conn = self
            .docker
            .endpoint()
            .dial()
            .await
            .map_err(|e| format!("failed to connect to Docker socket: {e}"))?;
        let events_path = format!("/{}/events?type=container", self.docker.api_version());
        let req = format!("GET {events_path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
        conn.write_all(req.as_bytes()).await.map_err(|e| {
            format!(
                "failed to send events request: {}",
                crate::docker::io_reason(&e)
            )
        })?;
        let _ = conn.flush().await;
        let mut buffered = BufferedStream::new(conn);
        let head = buffered.read_head(1 << 20).await.map_err(|e| {
            format!(
                "failed to read events response: {}",
                crate::docker::io_reason(&e)
            )
        })?;
        let resp = crate::httpx::parse_response_head(&head)
            .map_err(|e| format!("failed to read events response: {e}"))?;
        if resp.status != 200 {
            return Err(format!("events API returned status {}", resp.status));
        }
        crate::log_info!("Connected to Docker events stream");
        let kind = crate::httpx::response_body_kind("GET", &resp);
        let mut body = BodyReader::new(buffered, kind);
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = vec![0u8; 8192];
        loop {
            // Drain complete JSON objects from the buffer.
            loop {
                let mut de = serde_json::Deserializer::from_slice(&buf).into_iter::<DockerEvent>();
                match de.next() {
                    Some(Ok(event)) => {
                        let offset = de.byte_offset();
                        buf.drain(..offset);
                        self.handle_docker_event(event).await;
                    }
                    Some(Err(e)) if e.is_eof() => break,
                    Some(Err(e)) => {
                        if done.is_cancelled() {
                            return Ok(());
                        }
                        return Err(format!("decode error: {e}"));
                    }
                    None => break,
                }
            }
            let read = tokio::select! {
                _ = done.cancelled() => return Ok(()),
                r = body.read(&mut chunk) => r,
            };
            match read {
                Ok(0) => return Err("events stream closed".to_string()),
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(e) => {
                    if done.is_cancelled() {
                        return Ok(());
                    }
                    return Err(format!("decode error: {}", crate::docker::io_reason(&e)));
                }
            }
        }
    }

    async fn handle_docker_event(&self, event: DockerEvent) {
        if event.event_type != "container" {
            return;
        }
        let action = event
            .action
            .split(':')
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if !CONTAINER_ACTIONS.contains(&action.as_str()) {
            return;
        }
        let container_name = event
            .actor
            .attributes
            .get("name")
            .cloned()
            .unwrap_or_default();
        let image = event
            .actor
            .attributes
            .get("image")
            .cloned()
            .unwrap_or_default();
        if is_scanner_image(&image) || is_excluded_container(&container_name) {
            return;
        }
        let timestamp = format_rfc3339_nano(event.time_nano);
        let msg = ContainerEventMessage::new(ContainerEvent {
            container_id: event.actor.id.clone(),
            container_name: container_name.clone(),
            image: image.clone(),
            action: action.clone(),
            actor_attributes: if event.actor.attributes.is_empty() {
                None
            } else {
                Some(event.actor.attributes.clone())
            },
            timestamp,
        });
        crate::log_debug!("Container event: {} {} ({})", action, container_name, image);
        if let Err(e) = self.send_json(&msg).await {
            crate::log_warn!("Failed to send container event: {}", e);
        }
    }

    // -- Exec sessions ------------------------------------------------------

    async fn handle_exec_start(self: &Arc<Self>, msg: ExecStartMessage) {
        let at_limit = self.exec_sessions.lock().unwrap().len() >= MAX_EXEC_SESSIONS;
        if at_limit {
            crate::log_warn!(
                "Exec session limit reached ({}), rejecting session {}",
                MAX_EXEC_SESSIONS,
                msg.exec_id
            );
            let _ = self
                .send_json(&ErrorMessage::new(
                    &msg.exec_id,
                    "too many concurrent exec sessions",
                    "SESSION_LIMIT",
                ))
                .await;
            return;
        }
        let (hijacked, docker_exec_id) = if msg.attach {
            crate::log_info!(
                "Starting attach session: {} to container {}",
                msg.exec_id,
                msg.container_id
            );
            match self.docker.start_container_attach(&msg.container_id).await {
                Ok(h) => {
                    crate::log_debug!("Attach successful for session {}", msg.exec_id);
                    (h, String::new())
                }
                Err(e) => {
                    crate::log_error!("Failed to attach to container: {}", e);
                    let _ = self
                        .send_json(&ErrorMessage::new(&msg.exec_id, &e, "ATTACH_START_ERROR"))
                        .await;
                    return;
                }
            }
        } else {
            crate::log_info!(
                "Starting exec session: {} in container {} (cmd: {}, user: {})",
                msg.exec_id,
                msg.container_id,
                msg.cmd,
                msg.user
            );
            crate::log_debug!("Creating Docker exec for session {}", msg.exec_id);
            let exec_resp = match self
                .docker
                .create_exec(&ExecConfig {
                    container_id: msg.container_id.clone(),
                    cmd: vec![msg.cmd.clone()],
                    user: msg.user.clone(),
                    tty: true,
                })
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    crate::log_error!("Failed to create exec: {}", e);
                    let _ = self
                        .send_json(&ErrorMessage::new(&msg.exec_id, &e, "EXEC_CREATE_ERROR"))
                        .await;
                    return;
                }
            };
            crate::log_debug!(
                "Created Docker exec: {} for session {}",
                exec_resp.id,
                msg.exec_id
            );
            crate::log_debug!("Starting exec attach for session {}", msg.exec_id);
            match self.docker.start_exec_attach(&exec_resp.id).await {
                Ok(h) => {
                    crate::log_debug!("Exec attach successful for session {}", msg.exec_id);
                    (h, exec_resp.id)
                }
                Err(e) => {
                    crate::log_error!("Failed to start exec: {}", e);
                    let _ = self
                        .send_json(&ErrorMessage::new(&msg.exec_id, &e, "EXEC_START_ERROR"))
                        .await;
                    return;
                }
            }
        };

        let (read_half, write_half) = tokio::io::split(hijacked.conn);
        let session = Arc::new(ExecSession {
            exec_id: msg.exec_id.clone(),
            docker_exec_id,
            container_id: msg.container_id.clone(),
            attach: msg.attach,
            writer: Mutex::new(Some(write_half)),
            read_task: Mutex::new(None),
        });
        self.exec_sessions
            .lock()
            .unwrap()
            .insert(msg.exec_id.clone(), session.clone());
        crate::log_debug!("Stored exec session {}", msg.exec_id);
        let _ = self.send_json(&ExecReadyMessage::new(&msg.exec_id)).await;
        if msg.cols > 0 && msg.rows > 0 {
            self.resize_session(&session, msg.rows, msg.cols).await;
        }
        let client = self.clone();
        let read_session = session.clone();
        let leftover = hijacked.leftover;
        let task = tokio::spawn(async move {
            client
                .read_exec_output(read_session, read_half, leftover)
                .await;
        });
        *session.read_task.lock().unwrap() = Some(task);
    }

    async fn read_exec_output(
        self: &Arc<Self>,
        session: Arc<ExecSession>,
        mut read_half: tokio::io::ReadHalf<crate::httpx::BoxStream>,
        leftover: Vec<u8>,
    ) {
        if !leftover.is_empty() {
            let _ = self
                .send_json(&ExecOutputMessage::new(&session.exec_id, &leftover))
                .await;
        }
        let mut buf = crate::pool::get_buffer();
        loop {
            match read_half.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    let _ = self
                        .send_json(&ExecOutputMessage::new(&session.exec_id, &buf[..n]))
                        .await;
                }
                Err(e) => {
                    crate::log_debug!("Exec read error: {}", e);
                    break;
                }
            }
        }
        crate::pool::put_buffer(buf);
        self.exec_sessions.lock().unwrap().remove(&session.exec_id);
        let writer = session.writer.lock().unwrap().take();
        if let Some(mut writer) = writer {
            let _ = writer.shutdown().await;
        }
        let _ = self
            .send_json(&ExecEndMessage::new(&session.exec_id, "container_exit"))
            .await;
        crate::log_info!("Exec session ended: {}", session.exec_id);
    }

    async fn find_session_retry(&self, exec_id: &str) -> Option<Arc<ExecSession>> {
        for _ in 0..10 {
            if let Some(session) = self.exec_sessions.lock().unwrap().get(exec_id) {
                return Some(session.clone());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    async fn handle_exec_input(&self, msg: &ExecInputMessage) {
        let Some(session) = self.find_session_retry(&msg.exec_id).await else {
            crate::log_warn!("Exec session not found after retries: {}", msg.exec_id);
            return;
        };
        let data = match BASE64.decode(&msg.data) {
            Ok(d) => d,
            Err(e) => {
                crate::log_error!("Failed to decode exec input: {}", e);
                return;
            }
        };
        let writer = session.writer.lock().unwrap().take();
        if let Some(mut writer) = writer {
            if let Err(e) = writer.write_all(&data).await {
                crate::log_error!("Failed to write exec input: {}", e);
            } else {
                let _ = writer.flush().await;
            }
            *session.writer.lock().unwrap() = Some(writer);
        }
    }

    async fn handle_exec_resize(&self, msg: &ExecResizeMessage) {
        let Some(session) = self.find_session_retry(&msg.exec_id).await else {
            crate::log_warn!(
                "Exec session not found for resize after retries: {}",
                msg.exec_id
            );
            return;
        };
        self.resize_session(&session, msg.rows, msg.cols).await;
    }

    async fn resize_session(&self, session: &ExecSession, rows: i64, cols: i64) {
        let result = if session.attach {
            self.docker
                .resize_container(&session.container_id, rows, cols)
                .await
        } else {
            self.docker
                .resize_exec(&session.docker_exec_id, rows, cols)
                .await
        };
        if let Err(e) = result {
            crate::log_warn!("Failed to resize terminal: {}", e);
        }
    }

    async fn handle_exec_end(self: &Arc<Self>, msg: &ExecEndMessage) {
        let session = self.exec_sessions.lock().unwrap().remove(&msg.exec_id);
        if let Some(session) = session {
            crate::log_info!(
                "Closing exec session: {} (reason: {})",
                msg.exec_id,
                msg.reason
            );
            close_exec_session(&session).await;
            // Go's readExecOutput also fires exec_end(container_exit) when
            // the connection closes under it.
            let _ = self
                .send_json(&ExecEndMessage::new(&msg.exec_id, "container_exit"))
                .await;
        }
    }

    // -- Health server ------------------------------------------------------

    async fn start_health_server(self: &Arc<Self>, mut stop: StopReceiver) {
        let addr = format!("{}:{}", self.cfg.bind_address, self.cfg.port);
        let listener =
            match crate::server::bind_listener(&self.cfg.bind_address, self.cfg.port).await {
                Ok(l) => l,
                Err(e) => {
                    crate::log_warn!(
                        "Health server error: listen tcp {}: bind: {}",
                        addr,
                        crate::docker::io_reason(&e)
                    );
                    return;
                }
            };
        crate::log_info!("Starting health server on {}", addr);
        loop {
            tokio::select! {
                _ = wait_stop(&mut stop) => return,
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let client = self.clone();
                            tokio::spawn(async move {
                                client.handle_health_conn(stream).await;
                            });
                        }
                        Err(e) => {
                            crate::log_warn!("Health server error: {}", e);
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn handle_health_conn(self: &Arc<Self>, stream: tokio::net::TcpStream) {
        let mut conn = BufferedStream::new(Box::new(stream));
        let head = match tokio::time::timeout(Duration::from_secs(5), conn.read_head(1 << 20)).await
        {
            Ok(Ok(h)) => h,
            _ => return,
        };
        let req = match crate::httpx::parse_request_head(&head) {
            Ok(r) => r,
            Err(_) => return,
        };
        if req.path() != "/_hawser/health" {
            let _ = crate::httpx::write_http_error(&mut conn, 404, "404 page not found").await;
            return;
        }
        match self.docker.ping().await {
            Err(e) => {
                let _ = crate::httpx::write_http_error(
                    &mut conn,
                    503,
                    &format!("Docker unhealthy: {e}"),
                )
                .await;
            }
            Ok(()) => {
                let body: &[u8] = if self.is_connected() {
                    br#"{"status":"healthy","mode":"edge","connected":true}"#
                } else {
                    br#"{"status":"healthy","mode":"edge","connected":false}"#
                };
                let _ = crate::httpx::write_simple_response(
                    &mut conn,
                    200,
                    "application/json",
                    body,
                    &Vec::new(),
                )
                .await;
            }
        }
    }
}

async fn close_exec_session(session: &ExecSession) {
    if let Some(task) = session.read_task.lock().unwrap().take() {
        task.abort();
    }
    let writer = session.writer.lock().unwrap().take();
    if let Some(mut writer) = writer {
        let _ = writer.shutdown().await;
    }
}

struct Session {
    stream: futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<crate::httpx::BoxStream>,
    >,
    writer_task: tokio::task::JoinHandle<()>,
}

enum SessionMessage {
    Data(Vec<u8>),
    Ping(Vec<u8>),
    Pong,
}

impl Session {
    async fn next_message(&mut self) -> Result<Option<SessionMessage>, String> {
        loop {
            match self.stream.next().await {
                None => return Ok(None),
                Some(Err(e)) => return Err(e.to_string()),
                Some(Ok(Message::Text(text))) => {
                    return Ok(Some(SessionMessage::Data(text.as_bytes().to_vec())))
                }
                Some(Ok(Message::Binary(data))) => {
                    return Ok(Some(SessionMessage::Data(data.to_vec())))
                }
                Some(Ok(Message::Ping(data))) => {
                    return Ok(Some(SessionMessage::Ping(data.to_vec())))
                }
                Some(Ok(Message::Pong(_))) => return Ok(Some(SessionMessage::Pong)),
                Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Ok(Message::Frame(_))) => continue,
            }
        }
    }
    async fn next_data(&mut self) -> Result<Option<Vec<u8>>, String> {
        loop {
            match self.next_message().await? {
                Some(SessionMessage::Data(data)) => return Ok(Some(data)),
                Some(_) => continue,
                None => return Ok(None),
            }
        }
    }
}

pub fn request_timeout_for(cfg: &Config, path: &str) -> Duration {
    if path == "/_hawser/compose" {
        return Duration::from_secs(cfg.compose_timeout.max(0) as u64);
    }
    if is_long_running_request(path) {
        return Duration::ZERO;
    }
    Duration::from_secs(cfg.request_timeout.max(0) as u64)
}

pub fn annotate_compose_timeout(
    compose_timeout_secs: i64,
    deadline_exceeded: bool,
    result: &mut ComposeResult,
) {
    if result.success || !deadline_exceeded {
        return;
    }
    result.error = format!(
        "compose operation aborted: exceeded the {}s COMPOSE_TIMEOUT (raise COMPOSE_TIMEOUT if this operation legitimately needs more time); underlying error: {}",
        compose_timeout_secs, result.error
    );
}

#[derive(serde::Deserialize)]
struct DockerEvent {
    #[serde(rename = "Type", default)]
    event_type: String,
    #[serde(rename = "Action", default)]
    action: String,
    #[serde(rename = "Actor", default)]
    actor: DockerEventActor,
    #[serde(rename = "timeNano", default)]
    time_nano: i64,
}

#[derive(Default, serde::Deserialize)]
struct DockerEventActor {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "Attributes", default)]
    attributes: BTreeMap<String, String>,
}

const CONTAINER_ACTIONS: [&str; 13] = [
    "create",
    "start",
    "stop",
    "die",
    "kill",
    "restart",
    "pause",
    "unpause",
    "destroy",
    "rename",
    "update",
    "oom",
    "health_status",
];

const SCANNER_IMAGES: [&str; 4] = [
    "anchore/grype",
    "aquasec/trivy",
    "ghcr.io/anchore/grype",
    "ghcr.io/aquasecurity/trivy",
];

pub fn is_scanner_image(image: &str) -> bool {
    let lower = image.to_ascii_lowercase();
    SCANNER_IMAGES
        .iter()
        .any(|p| lower.contains(&p.to_ascii_lowercase()))
}

pub fn is_excluded_container(name: &str) -> bool {
    name.starts_with("dockhand-browse-")
}

pub fn redact_token_field(s: &str) -> String {
    // `"token"\s*:\s*"[^"]*"` -> `"token":"[REDACTED]"`
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(idx) = rest.find("\"token\"") {
        out.push_str(&rest[..idx]);
        let after = &rest[idx + 7..];
        let trimmed = after.trim_start();
        if let Some(after_colon) = trimmed.strip_prefix(':') {
            let after_colon = after_colon.trim_start();
            if let Some(quoted) = after_colon.strip_prefix('"') {
                if let Some(end) = quoted.find('"') {
                    out.push_str("\"token\":\"[REDACTED]\"");
                    rest = &quoted[end + 1..];
                    continue;
                }
            }
        }
        out.push_str("\"token\"");
        rest = after;
    }
    out.push_str(rest);
    out
}

pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn rand_fraction() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = nanos ^ (std::process::id() as u64).wrapping_mul(0x9E3779B97F4A7C15);
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    (x % 1_000_000) as f64 / 1_000_000.0
}

pub fn format_go_duration_long(d: Duration) -> String {
    let secs = d.as_secs_f64();
    if secs >= 60.0 {
        let mins = (secs / 60.0).floor() as u64;
        let rem = secs - mins as f64 * 60.0;
        if rem == 0.0 {
            format!("{mins}m0s")
        } else {
            let rem_str = format!("{rem:.3}");
            format!(
                "{mins}m{}s",
                rem_str.trim_end_matches('0').trim_end_matches('.')
            )
        }
    } else if secs >= 1.0 {
        let s = format!("{secs:.3}");
        format!("{}s", s.trim_end_matches('0').trim_end_matches('.'))
    } else {
        crate::server::format_go_duration(d)
    }
}

/// RFC3339Nano UTC formatting from Unix nanoseconds (Go
/// `time.Unix(0, nano).UTC().Format(time.RFC3339Nano)`).
pub fn format_rfc3339_nano(time_nano: i64) -> String {
    let secs = time_nano.div_euclid(1_000_000_000);
    let nanos = time_nano.rem_euclid(1_000_000_000) as u32;
    let days = secs.div_euclid(86400);
    let day_secs = secs.rem_euclid(86400);
    let (year, month, day) = civil_from_days(days);
    let hour = day_secs / 3600;
    let minute = (day_secs % 3600) / 60;
    let second = day_secs % 60;
    let mut out = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if nanos != 0 {
        let frac = format!("{nanos:09}");
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    // Howard Hinnant's civil_from_days algorithm.
    let z = days_since_epoch + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

struct WsUrl {
    tls: bool,
    host: String,
    port: u16,
    authority: String,
    basic_auth: Option<String>,
}

fn parse_ws_url(url: &str) -> Result<WsUrl, String> {
    let (tls, rest) = if let Some(r) = url.strip_prefix("wss://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("ws://") {
        (false, r)
    } else {
        return Err(format!("unsupported URL scheme: {url}"));
    };
    let authority_full = rest.split(['/', '?']).next().unwrap_or("");
    let (userinfo, authority) = match authority_full.rsplit_once('@') {
        Some((user, auth)) => (Some(user.to_string()), auth.to_string()),
        None => (None, authority_full.to_string()),
    };
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let end = stripped
            .find(']')
            .ok_or_else(|| format!("invalid URL: {url}"))?;
        let host = stripped[..end].to_string();
        let port = stripped[end + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse().ok())
            .unwrap_or(if tls { 443 } else { 80 });
        (host, port)
    } else {
        match authority.rsplit_once(':') {
            Some((h, p)) if !h.is_empty() => (
                h.to_string(),
                p.parse().map_err(|_| format!("invalid URL port: {url}"))?,
            ),
            _ => (authority.clone(), if tls { 443 } else { 80 }),
        }
    };
    if host.is_empty() {
        return Err(format!("invalid URL: {url}"));
    }
    Ok(WsUrl {
        tls,
        host,
        port,
        authority,
        basic_auth: userinfo.map(|u| BASE64.encode(u)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeCompose {
        lines: Vec<String>,
        result: Option<ComposeResult>,
    }

    impl ComposeExecutor for FakeCompose {
        fn execute<'a>(
            &'a self,
            _op: &'a ComposeOperation,
            on_line: Option<OnLine>,
            _deadline: Option<tokio::time::Instant>,
        ) -> ComposeFuture<'a> {
            Box::pin(async move {
                if let Some(cb) = on_line {
                    for line in &self.lines {
                        cb(line.clone());
                    }
                }
                Ok((
                    self.result.clone().unwrap_or(ComposeResult {
                        success: true,
                        ..Default::default()
                    }),
                    false,
                ))
            })
        }
        fn is_available<'a>(&'a self) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
            Box::pin(async { true })
        }
    }

    fn test_client(compose: Arc<dyn ComposeExecutor>) -> (Arc<Client>, mpsc::Receiver<Outgoing>) {
        let cfg = Arc::new(Config {
            request_timeout: 30,
            compose_timeout: 900,
            ..Default::default()
        });
        let docker = Arc::new(DockerClient::new_unchecked(
            crate::docker::Endpoint::Unix("/nonexistent.sock".into()),
            "/nonexistent.sock".into(),
            30,
        ));
        let client = Arc::new(Client {
            metrics: Collector::new(docker.clone()),
            cfg,
            docker,
            compose,
            sender: Mutex::new(None),
            streams: Mutex::new(HashMap::new()),
            exec_sessions: Mutex::new(HashMap::new()),
            connected: AtomicBool::new(false),
        });
        let (tx, rx) = mpsc::channel(128);
        *client.sender.lock().unwrap() = Some(tx);
        (client, rx)
    }

    async fn drain_types(rx: &mut mpsc::Receiver<Outgoing>) -> Vec<String> {
        let mut types = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            if let Outgoing::Text(text) = msg {
                let v: serde_json::Value = serde_json::from_str(&text).unwrap();
                types.push(v["type"].as_str().unwrap_or("").to_string());
            }
        }
        types
    }

    fn compose_request(stream_output: bool) -> RequestMessage {
        let op = ComposeOperation {
            operation: "up".to_string(),
            stream_output,
            ..Default::default()
        };
        RequestMessage {
            msg_type: TYPE_REQUEST.to_string(),
            request_id: "req-1".to_string(),
            method: "POST".to_string(),
            path: "/_hawser/compose".to_string(),
            headers: None,
            body: Some(
                serde_json::value::RawValue::from_string(serde_json::to_string(&op).unwrap())
                    .unwrap(),
            ),
            is_binary: false,
            streaming: false,
        }
    }

    // Port of TestComposeRequestSendsLinesWhenAsked.
    #[tokio::test]
    async fn compose_request_sends_lines_when_asked() {
        let fake = Arc::new(FakeCompose {
            lines: vec!["pulling image".into(), "container started".into()],
            result: None,
        });
        let (client, mut rx) = test_client(fake);
        client
            .handle_compose_request(&compose_request(true), None)
            .await;
        let types = drain_types(&mut rx).await;
        assert!(
            types.iter().filter(|t| *t == "stream").count() > 0,
            "{types:?}"
        );
        assert_eq!(types.iter().filter(|t| *t == "response").count(), 1);
    }

    // Port of TestComposeRequestStaysSilentByDefault.
    #[tokio::test]
    async fn compose_request_stays_silent_by_default() {
        let fake = Arc::new(FakeCompose {
            lines: vec!["pulling image".into(), "container started".into()],
            result: None,
        });
        let (client, mut rx) = test_client(fake);
        client
            .handle_compose_request(&compose_request(false), None)
            .await;
        let types = drain_types(&mut rx).await;
        assert_eq!(types.iter().filter(|t| *t == "stream").count(), 0);
        assert_eq!(types.iter().filter(|t| *t == "response").count(), 1);
    }

    // Port of TestRequestTimeout_ComposeGetsOwnBudget + LongerThanRequest.
    #[test]
    fn request_timeout_budgets() {
        let cfg = Config {
            request_timeout: 30,
            compose_timeout: 900,
            ..Default::default()
        };
        assert_eq!(
            request_timeout_for(&cfg, "/_hawser/compose"),
            Duration::from_secs(900)
        );
        assert_eq!(
            request_timeout_for(&cfg, "/containers/json"),
            Duration::from_secs(30)
        );
        assert_eq!(
            request_timeout_for(&cfg, "/v1.44/images/prune?filters=%7B%7D"),
            Duration::ZERO
        );
        assert_eq!(
            request_timeout_for(&cfg, "/v1.44/system/prune"),
            Duration::ZERO
        );
        assert_eq!(
            request_timeout_for(&cfg, "/_hawser/compose/logs"),
            Duration::from_secs(30)
        );
        assert_eq!(request_timeout_for(&cfg, "/"), Duration::from_secs(30));
        assert!(
            request_timeout_for(&cfg, "/_hawser/compose")
                > request_timeout_for(&cfg, "/containers/json")
        );
    }

    // Ports of TestAnnotateComposeTimeout_*.
    #[test]
    fn annotate_compose_timeout_cases() {
        let mut result = ComposeResult {
            success: false,
            output: "Pulling web ... \nCreating app_web_1 ... \n".into(),
            error: "signal: killed".into(),
            ..Default::default()
        };
        annotate_compose_timeout(900, true, &mut result);
        assert!(result.error.contains("COMPOSE_TIMEOUT"), "{}", result.error);
        assert!(result.error.contains("900"));
        assert!(result.error.contains("signal: killed"));
        assert!(result.output.contains("Creating app_web_1"));

        let mut genuine = ComposeResult {
            success: false,
            error: "pull access denied".into(),
            ..Default::default()
        };
        annotate_compose_timeout(900, false, &mut genuine);
        assert_eq!(genuine.error, "pull access denied");

        let mut success = ComposeResult {
            success: true,
            output: "done".into(),
            ..Default::default()
        };
        annotate_compose_timeout(900, true, &mut success);
        assert_eq!(success.error, "");
    }

    #[test]
    fn event_filters_and_redaction() {
        assert!(is_scanner_image("aquasec/trivy:latest"));
        assert!(is_scanner_image("ghcr.io/anchore/grype"));
        assert!(!is_scanner_image("nginx:latest"));
        assert!(is_excluded_container("dockhand-browse-abc"));
        assert!(!is_excluded_container("web"));
        assert_eq!(
            redact_token_field(r#"{"type":"hello","token":"secret123","x":1}"#),
            r#"{"type":"hello","token":"[REDACTED]","x":1}"#
        );
    }

    #[test]
    fn rfc3339_nano_format() {
        assert_eq!(format_rfc3339_nano(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            format_rfc3339_nano(1_700_000_000_123_456_789),
            "2023-11-14T22:13:20.123456789Z"
        );
        assert_eq!(
            format_rfc3339_nano(1_700_000_000_100_000_000),
            "2023-11-14T22:13:20.1Z"
        );
    }

    #[test]
    fn ws_url_parsing() {
        let u = parse_ws_url("wss://dockhand.example.com/api/hawser/connect").unwrap();
        assert!(u.tls);
        assert_eq!(u.host, "dockhand.example.com");
        assert_eq!(u.port, 443);
        let u = parse_ws_url("ws://127.0.0.1:8080/connect").unwrap();
        assert!(!u.tls);
        assert_eq!(u.port, 8080);
        let u = parse_ws_url("ws://[::1]:9000/x").unwrap();
        assert_eq!(u.host, "::1");
        assert_eq!(u.port, 9000);
    }
}
