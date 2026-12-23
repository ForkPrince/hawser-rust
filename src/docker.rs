//! Docker API client (unix socket, plus `DOCKER_HOST=tcp://` support),
//! git-sync file deletions, and systemd compose-unit resync discovery.
//! Port of `internal/docker/{client,deletions,systemd}.go`.

pub mod compose;

use crate::httpx::{
    header_add, header_set, path_escape, send_request, BodyReader, BoxStream, BufferedStream,
    ConnPool, Headers, RequestBody, ResponseHead,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const DEFAULT_API_VERSION: &str = "v1.44";

#[derive(Clone, Debug, PartialEq)]
pub enum Endpoint {
    Unix(String),
    Tcp(String, u16),
}

impl Endpoint {
    /// Parse a Docker endpoint from `DOCKER_HOST` / socket path.
    /// Go hawser only ever dialed the unix socket (DOCKER_HOST was
    /// config-only); tcp:// support is a deliberate addition.
    pub fn from_config(docker_host: &str, docker_socket: &str) -> Result<Endpoint, String> {
        if docker_host.is_empty() {
            return Ok(Endpoint::Unix(docker_socket.to_string()));
        }
        if let Some(path) = docker_host.strip_prefix("unix://") {
            return Ok(Endpoint::Unix(path.to_string()));
        }
        if let Some(rest) = docker_host
            .strip_prefix("tcp://")
            .or_else(|| docker_host.strip_prefix("http://"))
        {
            let authority = rest.split('/').next().unwrap_or("");
            return parse_tcp_authority(authority).map(|(h, p)| Endpoint::Tcp(h, p));
        }
        if docker_host.starts_with('/') {
            return Ok(Endpoint::Unix(docker_host.to_string()));
        }
        Err(format!(
            "unsupported DOCKER_HOST {:?}: only unix:// and tcp:// are supported",
            docker_host
        ))
    }

    pub fn describe(&self) -> String {
        match self {
            Endpoint::Unix(p) => format!("unix://{p}"),
            Endpoint::Tcp(h, p) => format!("tcp://{h}:{p}"),
        }
    }

    pub async fn dial(&self) -> Result<BoxStream, String> {
        match self {
            Endpoint::Unix(path) => {
                let stream = tokio::net::UnixStream::connect(path)
                    .await
                    .map_err(|e| format!("dial unix {}: connect: {}", path, io_reason(&e)))?;
                Ok(Box::new(stream))
            }
            Endpoint::Tcp(host, port) => {
                let stream = tokio::net::TcpStream::connect((host.as_str(), *port))
                    .await
                    .map_err(|e| {
                        format!("dial tcp {}:{}: connect: {}", host, port, io_reason(&e))
                    })?;
                let _ = stream.set_nodelay(true);
                Ok(Box::new(stream))
            }
        }
    }
}

fn parse_tcp_authority(authority: &str) -> Result<(String, u16), String> {
    if let Some(rest) = authority.strip_prefix('[') {
        // [::1]:2375
        let end = rest
            .find(']')
            .ok_or_else(|| format!("invalid DOCKER_HOST authority {authority:?}"))?;
        let host = rest[..end].to_string();
        let port = rest[end + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse().ok())
            .unwrap_or(2375);
        return Ok((host, port));
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => {
            let port: u16 = port
                .parse()
                .map_err(|_| format!("invalid DOCKER_HOST port in {authority:?}"))?;
            Ok((host.to_string(), port))
        }
        _ if !authority.is_empty() => Ok((authority.to_string(), 2375)),
        _ => Err("invalid DOCKER_HOST: empty host".to_string()),
    }
}

pub fn io_reason(e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::NotFound => "no such file or directory".to_string(),
        std::io::ErrorKind::PermissionDenied => "permission denied".to_string(),
        std::io::ErrorKind::ConnectionRefused => "connection refused".to_string(),
        std::io::ErrorKind::TimedOut => "i/o timeout".to_string(),
        _ => e.to_string(),
    }
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
pub struct VersionInfo {
    #[serde(rename = "Version", default)]
    pub version: String,
    #[serde(rename = "ApiVersion", default)]
    pub api_version: String,
    #[serde(rename = "MinAPIVersion", default)]
    pub min_api_version: String,
    #[serde(rename = "GitCommit", default)]
    pub git_commit: String,
    #[serde(rename = "GoVersion", default)]
    pub go_version: String,
    #[serde(rename = "Os", default)]
    pub os: String,
    #[serde(rename = "Arch", default)]
    pub arch: String,
    #[serde(rename = "KernelVersion", default)]
    pub kernel_version: String,
    #[serde(rename = "BuildTime", default)]
    pub build_time: String,
}

pub struct Client {
    endpoint: Endpoint,
    socket_path: String,
    request_timeout: Duration,
    api_version: RwLock<String>,
    /// Idle Docker connections for reuse, like Go's http.Transport
    /// (MaxIdleConnsPerHost=100). A fresh unix-socket dial per request
    /// measurably halved small-request throughput vs the Go agent.
    pool: ConnPool,
}

impl Client {
    /// Create a client, ping the daemon and negotiate the API version,
    /// exactly like Go's `NewClient`. `request_timeout_secs <= 0` falls
    /// back to 30s.
    pub async fn new(
        endpoint: Endpoint,
        socket_path: String,
        request_timeout_secs: i64,
    ) -> Result<Client, String> {
        let client = Client::new_unchecked(endpoint, socket_path, request_timeout_secs);
        client
            .ping()
            .await
            .map_err(|e| format!("failed to connect to Docker: {e}"))?;
        if let Err(e) = client.negotiate_api_version().await {
            crate::log_warn!(
                "Failed to negotiate API version, using default {}: {}",
                DEFAULT_API_VERSION,
                e
            );
        }
        Ok(client)
    }

    pub fn new_unchecked(
        endpoint: Endpoint,
        socket_path: String,
        request_timeout_secs: i64,
    ) -> Client {
        let secs = if request_timeout_secs <= 0 {
            30
        } else {
            request_timeout_secs
        };
        Client {
            endpoint,
            socket_path,
            request_timeout: Duration::from_secs(secs as u64),
            api_version: RwLock::new(DEFAULT_API_VERSION.to_string()),
            pool: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn api_version(&self) -> String {
        self.api_version.read().unwrap().clone()
    }
    pub fn socket_path(&self) -> &str {
        &self.socket_path
    }
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    async fn negotiate_api_version(&self) -> Result<(), String> {
        let version = self.get_version().await?;
        if !version.api_version.is_empty() {
            let negotiated = format!("v{}", version.api_version);
            crate::log_debug!(
                "Negotiated API version: {} (Docker {})",
                negotiated,
                version.version
            );
            *self.api_version.write().unwrap() = negotiated;
        }
        Ok(())
    }

    pub async fn ping(&self) -> Result<(), String> {
        let (resp, mut body) = self.request("GET", "/_ping", None, None).await?;
        // Drain so the connection can return to the pool (Go's transport
        // does the same on Body.Close for small bodies).
        let _ = read_body_timed(&mut body, self.request_timeout).await;
        if resp.status != 200 {
            return Err(format!("ping failed with status {}", resp.status));
        }
        Ok(())
    }

    pub async fn get_version(&self) -> Result<VersionInfo, String> {
        let (_resp, mut body) = self.request("GET", "/version", None, None).await?;
        let bytes = read_body_timed(&mut body, self.request_timeout).await?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }

    pub async fn get_data_root(&self) -> Result<String, String> {
        let (_resp, mut body) = self.request("GET", "/info", None, None).await?;
        let bytes = read_body_timed(&mut body, self.request_timeout).await?;
        #[derive(serde::Deserialize)]
        struct Info {
            #[serde(rename = "DockerRootDir", default)]
            docker_root_dir: String,
        }
        let info: Info = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        if info.docker_root_dir.is_empty() {
            Ok("/var/lib/docker".to_string())
        } else {
            Ok(info.docker_root_dir)
        }
    }

    /// Versioned request with default `Content-Type: application/json`
    /// (Go `Client.Request`). `/_ping` and `/version` prefixes stay
    /// unversioned.
    pub async fn request(
        &self,
        method: &str,
        path: &str,
        headers: Option<&BTreeMap<String, String>>,
        body: Option<Vec<u8>>,
    ) -> Result<(ResponseHead, BodyReader), String> {
        let uri = if path.starts_with("/_ping") || path.starts_with("/version") {
            path.to_string()
        } else {
            format!("/{}{}", self.api_version(), path)
        };
        let mut hdrs: Headers = Vec::new();
        header_add(&mut hdrs, "Host", "localhost");
        header_set(&mut hdrs, "Content-Type", "application/json");
        if let Some(h) = headers {
            for (k, v) in h {
                header_set(&mut hdrs, k, v);
            }
        }
        crate::log_debug!("Docker API: {} http://localhost{}", method, uri);
        let req_body = match body {
            Some(b) => RequestBody::Bytes(b),
            None => RequestBody::Empty,
        };
        let result = self
            .do_request(method, &uri, &hdrs, req_body, Some(self.request_timeout))
            .await;
        if let Ok((resp, _)) = &result {
            crate::log_debug!(
                "Docker API response: {} {} -> {}",
                method,
                path,
                resp.status
            );
        }
        result
    }

    /// Unversioned proxy request bounded by the request timeout
    /// (Go `Client.RequestRaw`). The timeout covers connect + response
    /// head; callers bound body copying with the same budget.
    pub async fn request_raw(
        &self,
        method: &str,
        path: &str,
        headers: &Headers,
        body: RequestBody,
    ) -> Result<(ResponseHead, BodyReader), String> {
        crate::log_debug!("Docker API (raw): {} {}", method, path);
        let result = self
            .do_request(method, path, headers, body, Some(self.request_timeout))
            .await;
        if let Ok((resp, _)) = &result {
            crate::log_debug!(
                "Docker API response: {} {} -> {}",
                method,
                path,
                resp.status
            );
        }
        result
    }

    /// Unversioned streaming request with no timeout
    /// (Go `Client.StreamRequest`).
    pub async fn stream_request(
        &self,
        method: &str,
        path: &str,
        headers: &Headers,
        body: RequestBody,
    ) -> Result<(ResponseHead, BodyReader), String> {
        crate::log_debug!("Docker API (stream): {} {}", method, path);
        let result = self.do_request(method, path, headers, body, None).await;
        if let Ok((resp, _)) = &result {
            crate::log_debug!(
                "Docker API stream started: {} {} -> {}",
                method,
                path,
                resp.status
            );
        }
        result
    }

    async fn do_request(
        &self,
        method: &str,
        uri: &str,
        headers: &Headers,
        body: RequestBody,
        timeout: Option<Duration>,
    ) -> Result<(ResponseHead, BodyReader), String> {
        let mut hdrs: Headers = Vec::new();
        if crate::httpx::header_get(headers, "Host").is_none() {
            header_add(&mut hdrs, "Host", "localhost");
        }
        for (k, v) in headers {
            header_add(&mut hdrs, k, v);
        }
        if crate::httpx::header_get(&hdrs, "User-Agent").is_none() {
            header_add(&mut hdrs, "User-Agent", "Go-http-client/1.1");
        }
        let url = format!("http://localhost{uri}");
        // Replayable bodies can retry once on a fresh connection when a
        // pooled one turns out stale (daemon restarted / idle-closed),
        // matching Go Transport behaviour. Streaming bodies cannot.
        let replay: Option<RequestBody> = match &body {
            RequestBody::Empty => Some(RequestBody::Empty),
            RequestBody::Bytes(b) => Some(RequestBody::Bytes(b.clone())),
            RequestBody::Stream(_, _) => None,
        };
        let pooled = self.pool.lock().ok().and_then(|mut idle| idle.pop());
        let was_pooled = pooled.is_some();
        let fut = async {
            let conn = match pooled {
                Some(c) => c,
                None => BufferedStream::new(self.endpoint.dial().await?),
            };
            send_request(conn, method, uri, &hdrs, body, Some(self.pool.clone()))
                .await
                .map_err(|e| io_reason(&e))
        };
        let result = match timeout {
            Some(t) => match tokio::time::timeout(t, fut).await {
                Ok(r) => r,
                Err(_) => {
                    return Err(format!(
                        "{} {:?}: context deadline exceeded (Client.Timeout exceeded while awaiting headers)",
                        title_case_method(method),
                        url
                    ))
                }
            },
            None => fut.await,
        };
        let result = match result {
            Err(e) if was_pooled && replay.is_some() => {
                let body = replay.expect("checked replayable");
                let fut = async {
                    let conn = BufferedStream::new(self.endpoint.dial().await?);
                    send_request(conn, method, uri, &hdrs, body, Some(self.pool.clone()))
                        .await
                        .map_err(|e| io_reason(&e))
                };
                let _ = e;
                match timeout {
                    Some(t) => match tokio::time::timeout(t, fut).await {
                        Ok(r) => r,
                        Err(_) => {
                            return Err(format!(
                                "{} {:?}: context deadline exceeded (Client.Timeout exceeded while awaiting headers)",
                                title_case_method(method),
                                url
                            ))
                        }
                    },
                    None => fut.await,
                }
            }
            other => other,
        };
        result.map_err(|e| format!("{} {:?}: {}", title_case_method(method), url, e))
    }

    pub async fn create_exec(&self, config: &ExecConfig) -> Result<ExecCreateResponse, String> {
        let mut body = serde_json::Map::new();
        body.insert("AttachStdin".into(), serde_json::Value::Bool(true));
        body.insert("AttachStdout".into(), serde_json::Value::Bool(true));
        body.insert("AttachStderr".into(), serde_json::Value::Bool(true));
        body.insert("Tty".into(), serde_json::Value::Bool(config.tty));
        body.insert(
            "Cmd".into(),
            serde_json::Value::Array(
                config
                    .cmd
                    .iter()
                    .map(|c| serde_json::Value::String(c.clone()))
                    .collect(),
            ),
        );
        if !config.user.is_empty() {
            body.insert(
                "User".into(),
                serde_json::Value::String(config.user.clone()),
            );
        }
        let json_body =
            serde_json::to_vec(&serde_json::Value::Object(body)).map_err(|e| e.to_string())?;
        let path = format!("/containers/{}/exec", config.container_id);
        let (resp, mut resp_body) = self.request("POST", &path, None, Some(json_body)).await?;
        let bytes = read_body_timed(&mut resp_body, self.request_timeout).await?;
        if resp.status != 201 {
            return Err(format!(
                "exec create failed: {} - {}",
                resp.status,
                String::from_utf8_lossy(&bytes)
            ));
        }
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }

    pub async fn start_exec_attach(&self, exec_id: &str) -> Result<HijackedConn, String> {
        let path = format!("/{}/exec/{}/start", self.api_version(), exec_id);
        self.hijack(&path, r#"{"Detach":false,"Tty":true}"#).await
    }

    pub async fn start_container_attach(&self, container_id: &str) -> Result<HijackedConn, String> {
        let path = container_attach_path(&self.api_version(), container_id);
        self.hijack(&path, "").await
    }

    async fn hijack(&self, path: &str, body: &str) -> Result<HijackedConn, String> {
        let mut conn = self.endpoint.dial().await.map_err(|e| {
            format!(
                "failed to connect to Docker socket: {}",
                strip_dial_prefix(&e)
            )
        })?;
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        conn.write_all(request.as_bytes())
            .await
            .map_err(|e| format!("failed to send hijack request: {}", io_reason(&e)))?;
        conn.flush()
            .await
            .map_err(|e| format!("failed to send hijack request: {}", io_reason(&e)))?;

        let read_fut = async {
            let mut header_buf: Vec<u8> = Vec::with_capacity(4096);
            let mut tmp = [0u8; 1024];
            loop {
                let n = conn
                    .read(&mut tmp)
                    .await
                    .map_err(|e| format!("failed to read hijack response: {}", io_reason(&e)))?;
                if n == 0 {
                    return Err("failed to read hijack response: unexpected EOF".to_string());
                }
                header_buf.extend_from_slice(&tmp[..n]);
                if let Some(idx) = crate::httpx::find_subslice(&header_buf, b"\r\n\r\n") {
                    return Ok((header_buf, idx + 4));
                }
                if header_buf.len() > 8192 {
                    return Err("HTTP headers too long".to_string());
                }
            }
        };
        let (header_buf, header_end) =
            match tokio::time::timeout(Duration::from_secs(30), read_fut).await {
                Ok(r) => r?,
                Err(_) => return Err("failed to read hijack response: i/o timeout".to_string()),
            };
        let response = String::from_utf8_lossy(&header_buf[..header_end]).into_owned();
        crate::log_debug!(
            "Hijack response: {}",
            response.split("\r\n").next().unwrap_or("")
        );
        if !response.contains("101 ") && !response.contains("200 OK") {
            return Err(format!("hijack failed: {response}"));
        }
        let leftover = header_buf[header_end..].to_vec();
        Ok(HijackedConn { conn, leftover })
    }

    pub async fn resize_exec(&self, exec_id: &str, height: i64, width: i64) -> Result<(), String> {
        self.resize(&format!("/exec/{exec_id}/resize?h={height}&w={width}"))
            .await
    }

    pub async fn resize_container(
        &self,
        container_id: &str,
        height: i64,
        width: i64,
    ) -> Result<(), String> {
        self.resize(&format!(
            "/containers/{}/resize?h={height}&w={width}",
            path_escape(container_id)
        ))
        .await
    }

    async fn resize(&self, path: &str) -> Result<(), String> {
        let (resp, mut body) = self.request("POST", path, None, None).await?;
        let _ = read_body_timed(&mut body, self.request_timeout).await;
        if resp.status != 200 && resp.status != 201 {
            return Err(format!("resize failed with status {}", resp.status));
        }
        Ok(())
    }
}

fn strip_dial_prefix(e: &str) -> String {
    // Go: "failed to connect to Docker socket: dial unix /path: connect: ..."
    e.to_string()
}

fn title_case_method(method: &str) -> String {
    let mut chars = method.chars();
    match chars.next() {
        Some(first) => {
            first.to_ascii_uppercase().to_string() + &chars.as_str().to_ascii_lowercase()
        }
        None => String::new(),
    }
}

pub async fn read_body_timed(body: &mut BodyReader, timeout: Duration) -> Result<Vec<u8>, String> {
    match tokio::time::timeout(timeout, body.read_to_end()).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(e)) => Err(io_reason(&e)),
        Err(_) => Err(
            "context deadline exceeded (Client.Timeout exceeded while reading body)".to_string(),
        ),
    }
}

/// Prune endpoints stream until the daemon finishes and can outlast the
/// request timeout (Go `IsLongRunningRequest`).
pub fn is_long_running_request(path: &str) -> bool {
    let path = match path.find('?') {
        Some(q) => &path[..q],
        None => path,
    };
    path.ends_with("/prune")
}

pub fn container_attach_path(api_version: &str, container_id: &str) -> String {
    format!(
        "/{api_version}/containers/{}/attach?stream=1&stdin=1&stdout=1&stderr=1",
        path_escape(container_id)
    )
}

#[derive(Clone, Debug)]
pub struct ExecConfig {
    pub container_id: String,
    pub cmd: Vec<String>,
    pub user: String,
    pub tty: bool,
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct ExecCreateResponse {
    #[serde(rename = "Id")]
    pub id: String,
}

pub struct HijackedConn {
    pub conn: BoxStream,
    pub leftover: Vec<u8>,
}

// ---------------------------------------------------------------------------
// Git-sync file deletions (deletions.go)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct FileToDelete {
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct SkippedFile {
    pub path: String,
    pub reason: String,
}

const LOAD_BEARING_FILES: [&str; 5] = [
    "docker-compose.yml",
    "docker-compose.yaml",
    "compose.yml",
    "compose.yaml",
    ".env",
];

pub fn is_safe_rel_path(p: &str) -> bool {
    if p.is_empty() || Path::new(p).is_absolute() || p.contains('\\') {
        return false;
    }
    p.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

fn abs_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_path(path)
    } else {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
        normalize_path(&cwd.join(path))
    }
}

/// Lexical path cleaning like Go `filepath.Clean` (no symlink resolution).
pub fn normalize_path(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => out.push("/"),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(c) => out.push(c),
            Component::Prefix(p) => out.push(p.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

/// Remove hash-verified files from a stack directory. Every requested file
/// produces exactly one entry in `deleted` or `skipped`.
pub fn apply_file_deletions(
    stack_dir: &Path,
    files: &[FileToDelete],
    allow_load_bearing: bool,
) -> (Vec<String>, Vec<SkippedFile>) {
    let root = abs_path(stack_dir);
    let mut deleted: Vec<String> = Vec::new();
    let mut skipped: Vec<SkippedFile> = Vec::new();
    let mut parent_dirs: HashSet<PathBuf> = HashSet::new();

    for f in files {
        let skip = |skipped: &mut Vec<SkippedFile>, reason: &str| {
            skipped.push(SkippedFile {
                path: f.path.clone(),
                reason: reason.to_string(),
            });
        };
        if !is_safe_rel_path(&f.path) {
            skip(&mut skipped, "invalid-path");
            continue;
        }
        let base = Path::new(&f.path)
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !allow_load_bearing && LOAD_BEARING_FILES.contains(&base.as_str()) {
            skip(&mut skipped, "load-bearing");
            continue;
        }
        let abs = abs_path(&root.join(&f.path));
        if abs == root || !abs.starts_with(&root) {
            skip(&mut skipped, "invalid-path");
            continue;
        }
        let stat = match std::fs::symlink_metadata(&abs) {
            Ok(s) => s,
            Err(_) => {
                skip(&mut skipped, "already-absent");
                continue;
            }
        };
        if !stat.file_type().is_file() {
            skip(&mut skipped, "locally-modified");
            continue;
        }
        let content = match std::fs::read(&abs) {
            Ok(c) => c,
            Err(_) => {
                skip(&mut skipped, "apply-failed");
                continue;
            }
        };
        let sum = Sha256::digest(&content);
        if hex_encode(&sum) != f.sha256 {
            skip(&mut skipped, "locally-modified");
            continue;
        }
        if std::fs::remove_file(&abs).is_err() {
            skip(&mut skipped, "apply-failed");
            continue;
        }
        deleted.push(f.path.clone());
        crate::log_info!(
            "Deletion sync: removed {:?} — deleted from the repository",
            f.path
        );
        let mut dir = abs.parent().map(|p| p.to_path_buf());
        while let Some(d) = dir {
            if d == root || !d.starts_with(&root) {
                break;
            }
            parent_dirs.insert(d.clone());
            dir = d.parent().map(|p| p.to_path_buf());
        }
    }

    let mut dirs: Vec<PathBuf> = parent_dirs.into_iter().collect();
    dirs.sort_by_key(|d| std::cmp::Reverse(d.as_os_str().len()));
    for d in dirs {
        let _ = std::fs::remove_dir(&d);
    }

    for s in &skipped {
        if s.reason == "already-absent" {
            continue;
        }
        crate::log_warn!("Deletion sync: kept {:?} ({})", s.path, s.reason);
    }

    (deleted, skipped)
}

pub fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&Sha256::digest(data))
}

// ---------------------------------------------------------------------------
// Systemd compose-unit resync (systemd.go)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct SystemdUnit {
    pub name: String,
    pub user: bool,
}

/// Injectable systemctl runner: (user_scope, args) -> (combined output, result).
pub type SystemctlRunner = Arc<
    dyn Fn(bool, Vec<String>) -> Pin<Box<dyn Future<Output = (Vec<u8>, Result<(), String>)> + Send>>
        + Send
        + Sync,
>;

pub fn default_systemctl_runner() -> SystemctlRunner {
    Arc::new(|user: bool, args: Vec<String>| {
        Box::pin(async move {
            let mut argv: Vec<String> = Vec::new();
            if user {
                argv.push("--user".to_string());
            }
            argv.extend(args);
            match tokio::process::Command::new("systemctl")
                .args(&argv)
                .stdin(std::process::Stdio::null())
                .output()
                .await
            {
                Ok(out) => {
                    let mut combined = out.stdout.clone();
                    combined.extend_from_slice(&out.stderr);
                    if out.status.success() {
                        (combined, Ok(()))
                    } else {
                        let code = out.status.code().unwrap_or(1);
                        (combined, Err(format!("exit status {code}")))
                    }
                }
                Err(e) => (Vec::new(), Err(e.to_string())),
            }
        })
    })
}

pub fn systemd_available() -> bool {
    which("systemctl").is_some() && Path::new("/run/systemd/system").exists()
}

pub fn which(cmd: &str) -> Option<PathBuf> {
    if cmd.contains('/') {
        let p = PathBuf::from(cmd);
        return if is_executable(&p) { Some(p) } else { None };
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(cmd);
        if is_executable(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_executable(p: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(p) {
        Ok(m) => m.is_file() && m.permissions().mode() & 0o111 != 0,
        Err(_) => false,
    }
}

pub fn valid_unit_project_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'))
}

/// Find the systemd unit owning a compose project: name must be
/// `podman-compose@<project>` / `docker-compose@<project>` AND its
/// WorkingDirectory must resolve to `project_dir`.
pub async fn find_compose_unit(
    runner: &SystemctlRunner,
    available: bool,
    xdg_runtime_present: bool,
    project_dir: &Path,
    project_name: &str,
) -> Option<SystemdUnit> {
    if !available || !valid_unit_project_name(project_name) {
        return None;
    }
    let abs_dir = abs_path(project_dir);
    let want_dir = normalize_path(&std::fs::canonicalize(&abs_dir).ok()?);
    let candidates = [
        format!("podman-compose@{project_name}.service"),
        format!("docker-compose@{project_name}.service"),
    ];
    for user in [false, true] {
        if user && !xdg_runtime_present {
            continue;
        }
        for name in &candidates {
            let (out, result) = runner(
                user,
                vec![
                    "show".to_string(),
                    name.clone(),
                    "-p".to_string(),
                    "LoadState,WorkingDirectory".to_string(),
                    "--value".to_string(),
                ],
            )
            .await;
            if result.is_err() {
                continue;
            }
            let text = String::from_utf8_lossy(&out);
            let lines: Vec<&str> = text.trim().split('\n').collect();
            if lines.len() < 2 || lines[0].trim() != "loaded" {
                continue;
            }
            let unit_dir_raw = lines[1].trim();
            if unit_dir_raw.is_empty() {
                continue;
            }
            let unit_dir = match std::fs::canonicalize(unit_dir_raw) {
                Ok(p) => normalize_path(&p),
                Err(_) => normalize_path(Path::new(unit_dir_raw)),
            };
            if unit_dir != want_dir {
                crate::log_debug!(
                    "Compose: unit {} manages {}, not {} — skipping",
                    name,
                    unit_dir.display(),
                    want_dir.display()
                );
                continue;
            }
            return Some(SystemdUnit {
                name: name.clone(),
                user,
            });
        }
    }
    None
}

impl SystemdUnit {
    pub async fn control(
        &self,
        runner: &SystemctlRunner,
        verb: &str,
    ) -> Result<String, (String, String)> {
        let (out, result) = runner(self.user, vec![verb.to_string(), self.name.clone()]).await;
        let text = String::from_utf8_lossy(&out).trim().to_string();
        match result {
            Ok(()) => Ok(text),
            Err(e) => Err((text, e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Port of TestIsLongRunningRequest.
    #[test]
    fn is_long_running_cases() {
        let cases = [
            ("/v1.44/images/prune", true),
            ("/images/prune?filters=%7B%22dangling%22%3Atrue%7D", true),
            ("/v1.44/containers/prune", true),
            ("/v1.44/volumes/prune", true),
            ("/v1.44/networks/prune", true),
            ("/v1.44/build/prune", true),
            ("/v1.44/system/prune", true),
            ("/v1.44/images/json", false),
            ("/v1.44/images/pruneExtra", false),
            ("/v1.44/exec/abc/start", false),
        ];
        for (path, want) in cases {
            assert_eq!(is_long_running_request(path), want, "{path}");
        }
    }

    // Port of TestContainerAttachPath_EscapesID.
    #[test]
    fn container_attach_path_escapes() {
        assert_eq!(
            container_attach_path("v1.43", "abc123def456"),
            "/v1.43/containers/abc123def456/attach?stream=1&stdin=1&stdout=1&stderr=1"
        );
        assert_eq!(
            container_attach_path("v1.43", "abc\r\nGET /evil"),
            "/v1.43/containers/abc%0D%0AGET%20%2Fevil/attach?stream=1&stdin=1&stdout=1&stderr=1"
        );
        assert_eq!(
            container_attach_path("v1.43", "../../secret"),
            "/v1.43/containers/..%2F..%2Fsecret/attach?stream=1&stdin=1&stdout=1&stderr=1"
        );
        assert_eq!(
            container_attach_path("v1.43", "id?foo=bar#frag"),
            "/v1.43/containers/id%3Ffoo=bar%23frag/attach?stream=1&stdin=1&stdout=1&stderr=1"
        );
    }

    #[test]
    fn endpoint_parsing() {
        assert_eq!(
            Endpoint::from_config("", "/var/run/docker.sock").unwrap(),
            Endpoint::Unix("/var/run/docker.sock".into())
        );
        assert_eq!(
            Endpoint::from_config("unix:///run/podman/podman.sock", "/x").unwrap(),
            Endpoint::Unix("/run/podman/podman.sock".into())
        );
        assert_eq!(
            Endpoint::from_config("tcp://localhost:2375", "/x").unwrap(),
            Endpoint::Tcp("localhost".into(), 2375)
        );
        assert_eq!(
            Endpoint::from_config("tcp://[::1]:2376", "/x").unwrap(),
            Endpoint::Tcp("::1".into(), 2376)
        );
        assert!(Endpoint::from_config("ssh://host", "/x").is_err());
    }

    #[test]
    fn deletions_hash_verified() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("sub")).unwrap();
        std::fs::write(root.join("sub/old.txt"), b"old").unwrap();
        std::fs::write(root.join("keep.txt"), b"changed").unwrap();
        std::fs::write(root.join("compose.yml"), b"services: {}").unwrap();
        let files = vec![
            FileToDelete {
                path: "sub/old.txt".into(),
                sha256: sha256_hex(b"old"),
            },
            FileToDelete {
                path: "keep.txt".into(),
                sha256: sha256_hex(b"original"),
            },
            FileToDelete {
                path: "compose.yml".into(),
                sha256: sha256_hex(b"services: {}"),
            },
            FileToDelete {
                path: "../escape.txt".into(),
                sha256: sha256_hex(b"x"),
            },
            FileToDelete {
                path: "missing.txt".into(),
                sha256: sha256_hex(b"x"),
            },
        ];
        let (deleted, skipped) = apply_file_deletions(root, &files, false);
        assert_eq!(deleted, vec!["sub/old.txt".to_string()]);
        assert!(!root.join("sub").exists(), "empty parent dir removed");
        assert!(root.join("keep.txt").exists());
        assert!(root.join("compose.yml").exists());
        let reasons: Vec<(&str, &str)> = skipped
            .iter()
            .map(|s| (s.path.as_str(), s.reason.as_str()))
            .collect();
        assert_eq!(
            reasons,
            vec![
                ("keep.txt", "locally-modified"),
                ("compose.yml", "load-bearing"),
                ("../escape.txt", "invalid-path"),
                ("missing.txt", "already-absent"),
            ]
        );
        // allow_load_bearing removes compose file on stack deletion.
        let (deleted, _) = apply_file_deletions(
            root,
            &[FileToDelete {
                path: "compose.yml".into(),
                sha256: sha256_hex(b"services: {}"),
            }],
            true,
        );
        assert_eq!(deleted.len(), 1);
    }

    #[test]
    fn safe_rel_path_cases() {
        assert!(is_safe_rel_path("a/b.txt"));
        assert!(is_safe_rel_path(".env"));
        assert!(!is_safe_rel_path(""));
        assert!(!is_safe_rel_path("/abs"));
        assert!(!is_safe_rel_path("a\\b"));
        assert!(!is_safe_rel_path("a//b"));
        assert!(!is_safe_rel_path("./a"));
        assert!(!is_safe_rel_path("a/../b"));
    }
}
