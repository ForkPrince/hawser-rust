//! Environment-variable configuration, a direct port of
//! `internal/config/config.go` including defaults, validation order and
//! error strings.

use std::net::IpAddr;
use std::path::Path;

#[derive(Clone, Debug)]
pub struct Config {
    // Edge mode
    pub dockhand_server_url: String,
    pub token: String,
    pub token_file: String,
    pub ca_cert: String,
    pub tls_skip_verify: bool,
    // Standard mode
    pub port: i64,
    pub bind_address: String,
    pub tls_cert: String,
    pub tls_key: String,
    pub allow_insecure_no_auth: bool,
    // Docker connection
    pub docker_socket: String,
    pub docker_host: String,
    // Agent identification
    pub agent_id: String,
    pub agent_name: String,
    // Timeouts and intervals (seconds)
    pub heartbeat_interval: i64,
    pub request_timeout: i64,
    pub compose_timeout: i64,
    pub reconnect_delay: i64,
    pub max_reconnect_delay: i64,
    pub welcome_timeout: i64,
    /// Max inbound WebSocket message size in MiB (default 256).
    pub max_message_size_mb: i64,
    pub log_level: String,
    pub stacks_dir: String,
    /// "auto" (default) resyncs a managing systemd unit after compose
    /// lifecycle ops; "off" disables.
    pub compose_systemd: String,
    // Version info (set by main from build-time env)
    pub version: String,
    pub commit: String,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            dockhand_server_url: String::new(),
            token: String::new(),
            token_file: String::new(),
            ca_cert: String::new(),
            tls_skip_verify: false,
            port: 2376,
            bind_address: "0.0.0.0".to_string(),
            tls_cert: String::new(),
            tls_key: String::new(),
            allow_insecure_no_auth: false,
            docker_socket: "/var/run/docker.sock".to_string(),
            docker_host: String::new(),
            agent_id: String::new(),
            agent_name: String::new(),
            heartbeat_interval: 30,
            request_timeout: 30,
            compose_timeout: 900,
            reconnect_delay: 1,
            max_reconnect_delay: 60,
            welcome_timeout: 30,
            max_message_size_mb: 256,
            log_level: "info".to_string(),
            stacks_dir: "/data/stacks".to_string(),
            compose_systemd: "auto".to_string(),
            version: String::new(),
            commit: String::new(),
        }
    }
}

impl Config {
    pub fn edge_mode(&self) -> bool {
        !self.dockhand_server_url.is_empty() && !self.token.is_empty()
    }

    pub fn tls_enabled(&self) -> bool {
        !self.tls_cert.is_empty() && !self.tls_key.is_empty()
    }

    pub fn docker_endpoint(&self) -> String {
        if !self.docker_host.is_empty() {
            return self.docker_host.clone();
        }
        format!("unix://{}", self.docker_socket)
    }

    pub fn validate(&self) -> Result<(), String> {
        if !self.dockhand_server_url.is_empty() {
            if self.token.is_empty() {
                return Err("TOKEN is required when DOCKHAND_SERVER_URL is set".to_string());
            }
            if !self.dockhand_server_url.starts_with("ws://")
                && !self.dockhand_server_url.starts_with("wss://")
            {
                return Err("DOCKHAND_SERVER_URL must start with ws:// or wss://".to_string());
            }
        } else if self.token.is_empty()
            && !is_loopback_bind(&self.bind_address)
            && !self.allow_insecure_no_auth
        {
            return Err(format!(
                "refusing to start: standard mode is bound to {:?} with no TOKEN set, which exposes an unauthenticated Docker API to the network. Set TOKEN, bind to a loopback address (BIND_ADDRESS=127.0.0.1), or explicitly set ALLOW_INSECURE_NO_AUTH=true to override",
                self.bind_address
            ));
        }

        if (!self.tls_cert.is_empty() && self.tls_key.is_empty())
            || (self.tls_cert.is_empty() && !self.tls_key.is_empty())
        {
            return Err("both TLS_CERT and TLS_KEY must be set together".to_string());
        }

        if self.port < 1 || self.port > 65535 {
            return Err("PORT must be between 1 and 65535".to_string());
        }

        if self.docker_host.is_empty() && !Path::new(&self.docker_socket).exists() {
            // Go: only an IsNotExist stat error fails validation.
            match std::fs::metadata(&self.docker_socket) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(format!(
                        "container socket not found at {} (set DOCKER_SOCKET, e.g. /var/run/docker.sock or /run/podman/podman.sock)",
                        self.docker_socket
                    ));
                }
                _ => {}
            }
        }

        Ok(())
    }
}

/// Whether a standard-mode bind address only accepts local connections.
/// Empty binds all interfaces (non-loopback); hostnames other than
/// "localhost" fail closed.
pub fn is_loopback_bind(addr: &str) -> bool {
    if addr.is_empty() {
        return false;
    }
    if addr == "localhost" {
        return true;
    }
    match addr.parse::<IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

fn xdg_runtime_podman_socket(get: &dyn Fn(&str) -> String) -> String {
    let xdg = get("XDG_RUNTIME_DIR");
    if !xdg.is_empty() {
        format!("{xdg}/podman/podman.sock")
    } else {
        String::new()
    }
}

pub fn detect_docker_socket(get: &dyn Fn(&str) -> String) -> String {
    let home = get("HOME");
    let paths = [
        "/var/run/docker.sock".to_string(),
        format!("{home}/.docker/run/docker.sock"),
        format!("{home}/.orbstack/run/docker.sock"),
        "/run/docker.sock".to_string(),
        "/run/podman/podman.sock".to_string(),
        xdg_runtime_podman_socket(get),
    ];
    for path in &paths {
        if !path.is_empty() && Path::new(path).exists() {
            return path.clone();
        }
    }
    "/var/run/docker.sock".to_string()
}

pub fn hostname() -> String {
    // Go os.Hostname(); fall back to "hawser-agent" on error.
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if rc != 0 {
        return "hawser-agent".to_string();
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    let name = String::from_utf8_lossy(&buf[..end]).into_owned();
    if name.is_empty() {
        "hawser-agent".to_string()
    } else {
        name
    }
}

fn env_string(get: &dyn Fn(&str) -> String, key: &str, default: &str) -> String {
    let v = get(key);
    if v.is_empty() {
        default.to_string()
    } else {
        v
    }
}

fn env_int(get: &dyn Fn(&str) -> String, key: &str, default: i64) -> i64 {
    let v = get(key);
    if !v.is_empty() {
        if let Ok(n) = v.parse::<i64>() {
            return n;
        }
    }
    default
}

fn env_bool(get: &dyn Fn(&str) -> String, key: &str, default: bool) -> bool {
    let v = get(key);
    if !v.is_empty() {
        match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => return true,
            "false" | "0" | "no" | "off" => return false,
            _ => {}
        }
    }
    default
}

/// TOKEN_FILE contents (trimmed) take precedence over TOKEN.
fn load_token(get: &dyn Fn(&str) -> String) -> Result<String, String> {
    let token_file = get("TOKEN_FILE");
    if !token_file.is_empty() {
        let data = std::fs::read(&token_file)
            .map_err(|e| format!("reading TOKEN_FILE {:?}: {}", token_file, go_io_error(&e)))?;
        return Ok(String::from_utf8_lossy(&data).trim().to_string());
    }
    Ok(get("TOKEN"))
}

/// Render an io error roughly like Go's `*PathError` string
/// (`open /path: no such file or directory`).
pub fn go_io_error(e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::NotFound => "no such file or directory".to_string(),
        std::io::ErrorKind::PermissionDenied => "permission denied".to_string(),
        _ => e.to_string(),
    }
}

/// Load configuration from the process environment.
pub fn load() -> Result<Config, String> {
    load_from(&|key| std::env::var(key).unwrap_or_default())
}

/// Load configuration using `get` as the environment lookup (testable).
pub fn load_from(get: &dyn Fn(&str) -> String) -> Result<Config, String> {
    let token = load_token(get)?;
    let docker_socket_default = detect_docker_socket(get);
    let cfg = Config {
        dockhand_server_url: get("DOCKHAND_SERVER_URL"),
        token,
        token_file: get("TOKEN_FILE"),
        ca_cert: get("CA_CERT"),
        tls_skip_verify: env_bool(get, "TLS_SKIP_VERIFY", false),
        port: env_int(get, "PORT", 2376),
        bind_address: env_string(get, "BIND_ADDRESS", "0.0.0.0"),
        tls_cert: get("TLS_CERT"),
        tls_key: get("TLS_KEY"),
        allow_insecure_no_auth: env_bool(get, "ALLOW_INSECURE_NO_AUTH", false),
        docker_socket: env_string(get, "DOCKER_SOCKET", &docker_socket_default),
        docker_host: get("DOCKER_HOST"),
        agent_id: env_string(get, "AGENT_ID", &uuid::Uuid::new_v4().to_string()),
        agent_name: env_string(get, "AGENT_NAME", &hostname()),
        heartbeat_interval: env_int(get, "HEARTBEAT_INTERVAL", 30),
        request_timeout: env_int(get, "REQUEST_TIMEOUT", 30),
        compose_timeout: env_int(get, "COMPOSE_TIMEOUT", 900),
        reconnect_delay: env_int(get, "RECONNECT_DELAY", 1),
        max_reconnect_delay: env_int(get, "MAX_RECONNECT_DELAY", 60),
        welcome_timeout: env_int(get, "WELCOME_TIMEOUT", 30),
        max_message_size_mb: env_int(get, "MAX_MESSAGE_SIZE_MB", 256),
        log_level: env_string(get, "LOG_LEVEL", "info"),
        stacks_dir: env_string(get, "STACKS_DIR", "/data/stacks"),
        compose_systemd: env_string(get, "COMPOSE_SYSTEMD_UNITS", "auto"),
        version: String::new(),
        commit: String::new(),
    };
    cfg.validate()?;
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn getter(map: HashMap<&str, &str>) -> impl Fn(&str) -> String {
        let owned: HashMap<String, String> = map
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key| owned.get(key).cloned().unwrap_or_default()
    }

    // Port of TestIsLoopbackBind.
    #[test]
    fn is_loopback_bind_cases() {
        let cases = [
            ("127.0.0.1", true),
            ("127.0.0.5", true),
            ("::1", true),
            ("localhost", true),
            ("", false),
            ("0.0.0.0", false),
            ("::", false),
            ("192.168.1.7", false),
            ("example.com", false),
        ];
        for (addr, want) in cases {
            assert_eq!(is_loopback_bind(addr), want, "is_loopback_bind({addr:?})");
        }
    }

    fn standard_cfg(bind: &str, token: &str, allow: bool) -> Config {
        Config {
            port: 2376,
            bind_address: bind.to_string(),
            token: token.to_string(),
            allow_insecure_no_auth: allow,
            docker_host: "tcp://localhost:2375".to_string(),
            ..Default::default()
        }
    }

    // Port of TestValidate_StandardMode_NoAuthBind.
    #[test]
    fn validate_standard_mode_no_auth_bind() {
        let tests = [
            ("0.0.0.0", "", false, true),
            ("192.168.1.7", "", false, true),
            ("", "", false, true),
            ("0.0.0.0", "secret", false, false),
            ("127.0.0.1", "", false, false),
            ("localhost", "", false, false),
            ("0.0.0.0", "", true, false),
        ];
        for (bind, token, allow, want_err) in tests {
            let cfg = standard_cfg(bind, token, allow);
            assert_eq!(
                cfg.validate().is_err(),
                want_err,
                "bind={bind} token={token}"
            );
        }
    }

    // Port of TestValidate_EdgeMode_Unaffected.
    #[test]
    fn validate_edge_mode_unaffected() {
        let cfg = Config {
            dockhand_server_url: "wss://dockhand.example.com/api/hawser/connect".to_string(),
            token: "secret".to_string(),
            port: 2376,
            bind_address: "0.0.0.0".to_string(),
            docker_host: "tcp://localhost:2375".to_string(),
            ..Default::default()
        };
        assert!(cfg.validate().is_ok());
        assert!(cfg.edge_mode());
    }

    #[test]
    fn validate_edge_requires_token_and_ws_url() {
        let mut cfg = standard_cfg("0.0.0.0", "", false);
        cfg.dockhand_server_url = "wss://example.com".to_string();
        assert_eq!(
            cfg.validate().unwrap_err(),
            "TOKEN is required when DOCKHAND_SERVER_URL is set"
        );
        cfg.token = "x".to_string();
        cfg.dockhand_server_url = "https://example.com".to_string();
        assert_eq!(
            cfg.validate().unwrap_err(),
            "DOCKHAND_SERVER_URL must start with ws:// or wss://"
        );
    }

    #[test]
    fn validate_tls_pair_and_port_and_socket() {
        let mut cfg = standard_cfg("127.0.0.1", "", false);
        cfg.tls_cert = "/tmp/cert.pem".to_string();
        assert_eq!(
            cfg.validate().unwrap_err(),
            "both TLS_CERT and TLS_KEY must be set together"
        );
        cfg.tls_cert.clear();
        cfg.port = 70000;
        assert_eq!(
            cfg.validate().unwrap_err(),
            "PORT must be between 1 and 65535"
        );
        cfg.port = 2376;
        cfg.docker_host.clear();
        cfg.docker_socket = "/nonexistent/docker.sock".to_string();
        assert!(cfg
            .validate()
            .unwrap_err()
            .starts_with("container socket not found at /nonexistent/docker.sock"));
    }

    // Port of TestLoad_ComposeTimeout.
    #[test]
    fn load_compose_timeout() {
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "test-token"),
        ]));
        assert_eq!(load_from(&get).unwrap().compose_timeout, 900);
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "test-token"),
            ("COMPOSE_TIMEOUT", "120"),
        ]));
        assert_eq!(load_from(&get).unwrap().compose_timeout, 120);
    }

    // Port of TestLoad_MaxMessageSize.
    #[test]
    fn load_max_message_size() {
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "test-token"),
        ]));
        assert_eq!(load_from(&get).unwrap().max_message_size_mb, 256);
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "test-token"),
            ("MAX_MESSAGE_SIZE_MB", "512"),
        ]));
        assert_eq!(load_from(&get).unwrap().max_message_size_mb, 512);
    }

    // Port of TestLoad_Token.
    #[test]
    fn load_token_cases() {
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "env-secret-token"),
            ("TOKEN_FILE", ""),
        ]));
        let cfg = load_from(&get).unwrap();
        assert_eq!(cfg.token, "env-secret-token");
        assert_eq!(cfg.token_file, "");

        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("token");
        std::fs::write(&token_path, "file-secret-token\n").unwrap();
        let tp = token_path.to_str().unwrap().to_string();
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", ""),
            ("TOKEN_FILE", tp.as_str()),
        ]));
        let cfg = load_from(&get).unwrap();
        assert_eq!(cfg.token, "file-secret-token");
        assert_eq!(cfg.token_file, tp);

        std::fs::write(&token_path, "file-precedence-token  \r\n").unwrap();
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "env-lower-precedence-token"),
            ("TOKEN_FILE", tp.as_str()),
        ]));
        assert_eq!(load_from(&get).unwrap().token, "file-precedence-token");

        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN_FILE", "/nonexistent/path/to/token"),
            ("TOKEN", "ignored-fallback-token"),
        ]));
        let err = load_from(&get).unwrap_err();
        assert!(err.contains("reading TOKEN_FILE"), "{err}");
    }

    #[test]
    fn load_defaults_and_parsing_quirks() {
        let get = getter(HashMap::from([
            ("DOCKER_HOST", "tcp://localhost:2375"),
            ("TOKEN", "t"),
            ("PORT", "not-a-number"),
            ("TLS_SKIP_VERIFY", "YES"),
            ("ALLOW_INSECURE_NO_AUTH", "bogus"),
            ("HEARTBEAT_INTERVAL", "+45"),
            ("LOG_LEVEL", ""),
        ]));
        let cfg = load_from(&get).unwrap();
        assert_eq!(cfg.port, 2376);
        assert!(cfg.tls_skip_verify);
        assert!(!cfg.allow_insecure_no_auth);
        assert_eq!(cfg.heartbeat_interval, 45);
        assert_eq!(cfg.log_level, "info");
        assert_eq!(cfg.bind_address, "0.0.0.0");
        assert_eq!(cfg.stacks_dir, "/data/stacks");
        assert_eq!(cfg.compose_systemd, "auto");
        assert!(!cfg.agent_id.is_empty());
        assert_eq!(cfg.docker_endpoint(), "tcp://localhost:2375");
    }
}
