//! Integration tests against a fake Docker daemon (unix socket), the
//! standard-mode HTTP server, and a fake Dockhand WebSocket server.
//! No real Docker daemon or Dockhand server required.

use hawser::config::Config;
use hawser::docker::compose::ComposeClient;
use hawser::docker::{Client, Endpoint};
use hawser::server::{run_with_state, AuthRateLimiter, ServerState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

// ---------------------------------------------------------------------------
// Fake Docker daemon
// ---------------------------------------------------------------------------

fn fake_docker() -> (String, tokio::task::JoinHandle<()>) {
    let (path, task, _count) = fake_docker_counted();
    (path, task)
}

fn fake_docker_counted() -> (String, tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
    let path = format!(
        "/tmp/hw-fake-docker-{}-{}.sock",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(handle_docker_conn(stream));
        }
    });
    (path, task, count)
}

async fn read_head(stream: &mut UnixStream) -> (String, Vec<u8>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(idx) = find(&buf, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..idx]).into_owned();
            return (head, buf[idx + 4..].to_vec());
        }
        let n = stream.read(&mut chunk).await.unwrap_or(0);
        if n == 0 {
            return (String::from_utf8_lossy(&buf).into_owned(), Vec::new());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn read_body(stream: &mut UnixStream, head: &str, mut rest: Vec<u8>) -> Vec<u8> {
    let mut content_length = 0usize;
    let mut chunked = false;
    for line in head.lines() {
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
        if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            chunked = true;
        }
    }
    if chunked {
        // Minimal chunked decoder for test payloads.
        let mut out = Vec::new();
        loop {
            while find(&rest, b"\r\n").is_none() {
                let mut chunk = [0u8; 4096];
                let n = stream.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    return out;
                }
                rest.extend_from_slice(&chunk[..n]);
            }
            let idx = find(&rest, b"\r\n").unwrap();
            let size = usize::from_str_radix(String::from_utf8_lossy(&rest[..idx]).trim(), 16)
                .unwrap_or(0);
            rest.drain(..idx + 2);
            if size == 0 {
                return out;
            }
            while rest.len() < size + 2 {
                let mut chunk = [0u8; 4096];
                let n = stream.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                rest.extend_from_slice(&chunk[..n]);
            }
            out.extend_from_slice(&rest[..size.min(rest.len())]);
            rest.drain(..(size + 2).min(rest.len()));
        }
    }
    while rest.len() < content_length {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        rest.extend_from_slice(&chunk[..n]);
    }
    rest.truncate(content_length);
    rest
}

async fn handle_docker_conn(mut stream: UnixStream) {
    // Keep-alive loop, like the real Docker daemon: pooled agent
    // connections carry many requests.
    loop {
        let (head, rest) = read_head(&mut stream).await;
        if head.is_empty() {
            return;
        }
        let first = head.lines().next().unwrap_or("").to_string();
        let mut parts = first.splitn(3, ' ');
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("").to_string();
        let body = read_body(&mut stream, &head, rest).await;

        let respond = |status: &str, content_type: &str, payload: &[u8]| {
            format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            )
            .into_bytes()
            .into_iter()
            .chain(payload.iter().copied())
            .collect::<Vec<u8>>()
        };

        if path == "/_ping" {
            let _ = stream
                .write_all(&respond("200 OK", "text/plain", b"OK"))
                .await;
        } else if path == "/version" {
            let _ = stream
                .write_all(&respond(
                    "200 OK",
                    "application/json",
                    br#"{"Version":"29.0.0","ApiVersion":"1.44","Os":"linux","Arch":"amd64"}"#,
                ))
                .await;
        } else if path.ends_with("/info") {
            let _ = stream
                .write_all(&respond(
                    "200 OK",
                    "application/json",
                    br#"{"DockerRootDir":"/tmp"}"#,
                ))
                .await;
        } else if path.contains("/containers/json") {
            let _ = stream
                .write_all(&respond(
                    "200 OK",
                    "application/json",
                    br#"[{"Id":"abc123","Names":["/web"],"Image":"nginx"}]"#,
                ))
                .await;
        } else if path.contains("/containers/create") {
            let payload = format!(
                r#"{{"Id":"new123","echo":{}}}"#,
                String::from_utf8_lossy(&body)
            );
            let _ = stream
                .write_all(&respond(
                    "201 Created",
                    "application/json",
                    payload.as_bytes(),
                ))
                .await;
        } else if path.contains("/logs") {
            let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/vnd.docker.raw-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await;
            for line in ["log line one\n", "log line two\n"] {
                let _ = stream
                    .write_all(format!("{:x}\r\n{}\r\n", line.len(), line).as_bytes())
                    .await;
                let _ = stream.flush().await;
            }
            let _ = stream.write_all(b"0\r\n\r\n").await;
        } else if path.contains("/events") {
            let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await;
            let event = r#"{"Type":"container","Action":"start","Actor":{"ID":"abc123","Attributes":{"name":"web","image":"nginx"}},"time":1700000000,"timeNano":1700000000123456789}"#;
            let _ = stream
                .write_all(format!("{:x}\r\n{}\r\n", event.len(), event).as_bytes())
                .await;
            let _ = stream.flush().await;
            // Keep the stream open until the client goes away.
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
        } else if path.contains("/exec") && path.ends_with("/exec") && method == "POST" {
            let _ = stream
                .write_all(&respond(
                    "201 Created",
                    "application/json",
                    br#"{"Id":"exec1"}"#,
                ))
                .await;
        } else if path.contains("/exec/") && path.contains("/start") {
            let _ = stream
            .write_all(b"HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.raw-stream\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\nhello-exec\n")
            .await;
            let _ = stream.flush().await;
            // Echo input back.
            let mut buf = [0u8; 4096];
            loop {
                match tokio::time::timeout(Duration::from_millis(700), stream.read(&mut buf)).await
                {
                    Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                    Ok(Ok(n)) => {
                        if stream.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        let _ = stream.flush().await;
                    }
                }
            }
        } else if path.contains("/resize") {
            let _ = stream
                .write_all(&respond("200 OK", "text/plain", b""))
                .await;
        } else if path.contains("/attach") {
            let _ = stream
            .write_all(b"HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.raw-stream\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\nattach-output\n")
            .await;
            let _ = stream.flush().await;
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
        } else {
            let _ = stream
                .write_all(&respond(
                    "404 Not Found",
                    "application/json",
                    br#"{"message":"no such thing"}"#,
                ))
                .await;
        }
        let _ = stream.flush().await;
        if path.contains("/events") || path.contains("/attach") || path.contains("/start") {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

async fn http_request(port: u16, request: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
            Ok(Ok(0)) | Err(_) => break,
            Ok(Ok(n)) => {
                out.extend_from_slice(&buf[..n]);
                // Stop once a Content-Length body is complete.
                let text = String::from_utf8_lossy(&out).into_owned();
                if let Some(idx) = text.find("\r\n\r\n") {
                    let head = &text[..idx];
                    for line in head.lines() {
                        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            if let Ok(len) = v.trim().parse::<usize>() {
                                if text.len() - (idx + 4) >= len {
                                    return text;
                                }
                            }
                        }
                    }
                    if head
                        .to_ascii_lowercase()
                        .contains("transfer-encoding: chunked")
                        && text.ends_with("0\r\n\r\n")
                    {
                        return text;
                    }
                }
            }
            Ok(Err(_)) => break,
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---------------------------------------------------------------------------
// Docker client tests (ports of client_timeout_test.go)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn docker_client_honors_request_timeout() {
    let (sock, _task) = fake_docker();
    let client = Client::new(Endpoint::Unix(sock.clone()), sock.clone(), 120)
        .await
        .unwrap();
    assert_eq!(client.request_timeout(), Duration::from_secs(120));
    assert_eq!(client.api_version(), "v1.44");
    for v in [0, -5] {
        let client = Client::new(Endpoint::Unix(sock.clone()), sock.clone(), v)
            .await
            .unwrap();
        assert_eq!(client.request_timeout(), Duration::from_secs(30));
    }
    let version = client.get_version().await.unwrap();
    assert_eq!(version.version, "29.0.0");
    assert_eq!(client.get_data_root().await.unwrap(), "/tmp");
}

#[tokio::test]
async fn docker_client_reuses_pooled_connection() {
    // Go's http.Transport pools idle Docker connections; sequential
    // requests must not each dial a fresh unix connection.
    let (sock, _task, count) = fake_docker_counted();
    let client = Client::new(Endpoint::Unix(sock.clone()), sock.clone(), 30)
        .await
        .unwrap();
    for _ in 0..5 {
        client.ping().await.unwrap();
    }
    client.get_version().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn docker_client_tcp_endpoint() {
    // Serve the fake daemon over TCP by bridging to the unix socket handler
    // through a tiny proxy is overkill; instead verify endpoint parsing +
    // a refused connection error shape.
    let endpoint = Endpoint::from_config("tcp://127.0.0.1:1", "/x").unwrap();
    let err = Client::new(endpoint, "/x".into(), 5).await.err().unwrap();
    assert!(err.contains("failed to connect to Docker"), "{err}");
}

// ---------------------------------------------------------------------------
// Standard-mode server
// ---------------------------------------------------------------------------

#[tokio::test]
async fn standard_mode_server_end_to_end() {
    let (sock, _docker_task) = fake_docker();
    let port = free_port().await;
    let cfg = Arc::new(Config {
        port: port as i64,
        bind_address: "127.0.0.1".to_string(),
        token: "secret".to_string(),
        docker_socket: sock.clone(),
        agent_id: "agent-1".to_string(),
        agent_name: "test-agent".to_string(),
        version: "v9.9.9".to_string(),
        stacks_dir: "/tmp".to_string(),
        ..Default::default()
    });
    let docker = Arc::new(
        Client::new(Endpoint::Unix(sock.clone()), sock.clone(), 30)
            .await
            .unwrap(),
    );
    let state = Arc::new(ServerState {
        cfg,
        docker,
        compose: Arc::new(ComposeClient::with_preset_command("true", "/tmp")),
        rate_limiter: Arc::new(AuthRateLimiter::new(10, Duration::from_secs(60))),
    });
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        run_with_state(state, async move {
            let _ = stop_rx.await;
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Health is auth-exempt.
    let resp = http_request(
        port,
        "GET /_hawser/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains("200"), "{resp}");
    assert!(resp.contains(r#"{"status":"healthy"}"#), "{resp}");

    // Proxy requires the token.
    let resp = http_request(
        port,
        "GET /v1.44/containers/json HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains("401"), "{resp}");
    assert!(resp.contains("Unauthorized"), "{resp}");

    // Authorized proxy request.
    let resp = http_request(
        port,
        "GET /v1.44/containers/json?all=1 HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains("200"), "{resp}");
    assert!(resp.contains("abc123"), "{resp}");

    // Info endpoint.
    let resp = http_request(
        port,
        "GET /_hawser/info HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains(r#""agentId":"agent-1""#), "{resp}");
    assert!(resp.contains(r#""dockerVersion":"29.0.0""#), "{resp}");
    assert!(resp.contains(r#""mode":"standard""#), "{resp}");
    assert!(resp.contains("git-sync-delete"), "{resp}");

    // POST body forwarding.
    let body = r#"{"Image":"nginx"}"#;
    let resp = http_request(
        port,
        &format!(
            "POST /v1.44/containers/create HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        ),
    )
    .await;
    assert!(resp.contains("201"), "{resp}");
    assert!(resp.contains("new123"), "{resp}");
    assert!(resp.contains("nginx"), "{resp}");

    // Streaming logs (chunked both ways).
    let resp = http_request(
        port,
        "GET /v1.44/containers/abc/logs?stdout=1 HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains("log line one"), "{resp}");
    assert!(resp.contains("log line two"), "{resp}");

    // Compose endpoint: GET is 405, POST runs the preset command.
    let resp = http_request(
        port,
        "GET /_hawser/compose HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains("405"), "{resp}");
    assert!(resp.contains("Method not allowed"), "{resp}");

    let body = r#"{"operation":"ps","projectName":"demo"}"#;
    let resp = http_request(
        port,
        &format!(
            "POST /_hawser/compose HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        ),
    )
    .await;
    assert!(resp.contains("200"), "{resp}");
    assert!(resp.contains(r#""success":true"#), "{resp}");

    // Non-interactive exec/start returns raw output with 200.
    let body = r#"{"Detach":false,"Tty":true}"#;
    let resp = http_request(
        port,
        &format!(
            "POST /v1.44/exec/exec1/start HTTP/1.1\r\nHost: x\r\nX-Hawser-Token: secret\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        ),
    )
    .await;
    assert!(resp.contains("200"), "{resp}");
    assert!(resp.contains("hello-exec"), "{resp}");
    assert!(resp.contains("application/vnd.docker.raw-stream"), "{resp}");

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
}

// ---------------------------------------------------------------------------
// Edge mode against a fake Dockhand WebSocket server
// ---------------------------------------------------------------------------

#[tokio::test]
async fn edge_mode_against_fake_dockhand() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let (sock, _docker_task) = fake_docker();
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let health_port = free_port().await;

    let cfg = Arc::new(Config {
        dockhand_server_url: format!("ws://127.0.0.1:{ws_port}/api/hawser/connect"),
        token: "edge-secret".to_string(),
        docker_socket: sock.clone(),
        bind_address: "127.0.0.1".to_string(),
        port: health_port as i64,
        agent_id: "agent-edge".to_string(),
        agent_name: "edge-agent".to_string(),
        version: "v9.9.9".to_string(),
        heartbeat_interval: 1,
        reconnect_delay: 1,
        max_reconnect_delay: 2,
        stacks_dir: "/tmp".to_string(),
        ..Default::default()
    });
    let (stop_tx, stop_rx) = hawser::edge::stop_channel();
    let agent = tokio::spawn(async move { hawser::edge::run(cfg, stop_rx).await });

    let (tcp, _) = tokio::time::timeout(Duration::from_secs(10), ws_listener.accept())
        .await
        .expect("agent should connect")
        .unwrap();
    let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();

    // Hello.
    let hello = next_json(&mut ws).await;
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["agentId"], "agent-edge");
    assert_eq!(hello["token"], "edge-secret");
    assert_eq!(
        hello["tokenHash"],
        hawser::docker::sha256_hex(b"edge-secret")
    );
    assert_eq!(hello["dockerVersion"], "29.0.0");
    assert_eq!(hello["protocol"], "1.0");
    let caps: Vec<&str> = hello["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c.as_str())
        .collect();
    for cap in ["exec", "metrics", "events", "git-sync-delete"] {
        assert!(caps.contains(&cap), "missing capability {cap}: {caps:?}");
    }

    // Welcome.
    ws.send(Message::Text(
        r#"{"type":"welcome","environmentId":42}"#.into(),
    ))
    .await
    .unwrap();

    // Docker API request/response.
    ws.send(Message::Text(
        r#"{"type":"request","requestId":"r1","method":"GET","path":"/v1.44/containers/json","streaming":false}"#
            .into(),
    ))
    .await
    .unwrap();
    let resp = wait_for_type(&mut ws, "response", Some("r1")).await;
    assert_eq!(resp["statusCode"], 200);
    assert!(resp["body"].as_str().unwrap().contains("abc123"));

    // Ping -> pong.
    ws.send(Message::Text(r#"{"type":"ping","timestamp":123}"#.into()))
        .await
        .unwrap();
    let _pong = wait_for_type(&mut ws, "pong", None).await;

    // Streaming logs.
    ws.send(Message::Text(
        r#"{"type":"request","requestId":"r2","method":"GET","path":"/v1.44/containers/abc/logs","streaming":true}"#
            .into(),
    ))
    .await
    .unwrap();
    let mut streamed = String::new();
    loop {
        let msg = next_json(&mut ws).await;
        if msg["type"] == "stream" && msg["requestId"] == "r2" {
            use base64::Engine;
            let data = base64::engine::general_purpose::STANDARD
                .decode(msg["data"].as_str().unwrap())
                .unwrap();
            streamed.push_str(&String::from_utf8_lossy(&data));
        }
        if msg["type"] == "stream_end" && msg["requestId"] == "r2" {
            break;
        }
    }
    assert!(streamed.contains("log line one"), "{streamed}");
    assert!(streamed.contains("log line two"), "{streamed}");

    // Exec session: start -> ready + output, input echoes, end.
    ws.send(Message::Text(
        r#"{"type":"exec_start","execId":"e1","containerId":"abc","cmd":"/bin/sh","user":"","cols":80,"rows":24}"#
            .into(),
    ))
    .await
    .unwrap();
    let _ready = wait_for_type(&mut ws, "exec_ready", None).await;
    let output = wait_for_type(&mut ws, "exec_output", None).await;
    use base64::Engine;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(output["data"].as_str().unwrap())
        .unwrap();
    assert!(
        String::from_utf8_lossy(&decoded).contains("hello-exec"),
        "{decoded:?}"
    );
    let input_b64 = base64::engine::general_purpose::STANDARD.encode(b"echo hi\n");
    ws.send(Message::Text(
        format!(r#"{{"type":"exec_input","execId":"e1","data":"{input_b64}"}}"#).into(),
    ))
    .await
    .unwrap();
    let echoed = wait_for_type(&mut ws, "exec_output", None).await;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(echoed["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded, b"echo hi\n");
    ws.send(Message::Text(
        r#"{"type":"exec_resize","execId":"e1","cols":100,"rows":40}"#.into(),
    ))
    .await
    .unwrap();
    ws.send(Message::Text(
        r#"{"type":"exec_end","execId":"e1","reason":"user_closed"}"#.into(),
    ))
    .await
    .unwrap();

    // Health server reports edge + connected.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let resp = http_request(
        health_port,
        "GET /_hawser/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp.contains(r#""mode":"edge""#), "{resp}");
    assert!(resp.contains(r#""connected":true"#), "{resp}");

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), agent).await;
}

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<TcpStream>) -> serde_json::Value {
    use futures_util::StreamExt;
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("timed out waiting for agent message")
            .expect("websocket closed")
            .expect("websocket error");
        if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

async fn wait_for_type(
    ws: &mut tokio_tungstenite::WebSocketStream<TcpStream>,
    want_type: &str,
    want_request: Option<&str>,
) -> serde_json::Value {
    loop {
        let msg = next_json(ws).await;
        if msg["type"] == want_type && want_request.map(|r| msg["requestId"] == r).unwrap_or(true) {
            return msg;
        }
    }
}
