//! Docker Compose operations, port of `internal/docker/compose.go`.
//! Shells out to `docker compose` / `docker-compose` / `podman compose` /
//! `podman-compose`, writes stack files, streams output lines, resyncs a
//! managing systemd unit, and applies hash-verified file deletions.

use super::{
    apply_file_deletions, default_systemctl_runner, find_compose_unit, normalize_path,
    systemd_available, FileToDelete, SkippedFile, SystemctlRunner,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub type OnLine = Arc<dyn Fn(String) + Send + Sync>;

const DENIED_ENV_KEYS: [&str; 17] = [
    "LD_PRELOAD",
    "LD_LIBRARY_PATH",
    "PATH",
    "DOCKER_HOST",
    "DOCKER_CONFIG",
    "DOCKER_CERT_PATH",
    "DOCKER_TLS_VERIFY",
    "DOCKER_CONTEXT",
    "CONTAINER_HOST",
    "CONTAINER_CONNECTION",
    "XDG_RUNTIME_DIR",
    "HOME",
    "SHELL",
    "BASH_ENV",
    "ENV",
    "CDPATH",
    "IFS",
];

fn valid_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct RegistryCredentials {
    pub url: String,
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ComposeOperation {
    pub operation: String,
    #[serde(rename = "projectName", default)]
    pub project_name: String,
    #[serde(rename = "workDir", default)]
    pub work_dir: String,
    #[serde(
        rename = "composeFile",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub compose_file: String,
    #[serde(
        rename = "composeFileName",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub compose_file_name: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub files: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub services: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub options: Option<BTreeMap<String, String>>,
    #[serde(rename = "envVars", skip_serializing_if = "Option::is_none", default)]
    pub env_vars: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub registries: Option<Vec<RegistryCredentials>>,
    #[serde(rename = "forceRecreate", skip_serializing_if = "is_false", default)]
    pub force_recreate: bool,
    #[serde(rename = "removeVolumes", skip_serializing_if = "is_false", default)]
    pub remove_volumes: bool,
    #[serde(
        rename = "serviceName",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub service_name: String,
    #[serde(skip_serializing_if = "is_false", default)]
    pub build: bool,
    #[serde(rename = "noBuildCache", skip_serializing_if = "is_false", default)]
    pub no_build_cache: bool,
    #[serde(
        rename = "pullPolicy",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub pull_policy: String,
    #[serde(
        rename = "filesToDelete",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub files_to_delete: Option<Vec<FileToDelete>>,
    #[serde(rename = "removeFiles", skip_serializing_if = "is_false", default)]
    pub remove_files: bool,
    #[serde(rename = "streamOutput", skip_serializing_if = "is_false", default)]
    pub stream_output: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ComposeResult {
    pub success: bool,
    pub output: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub error: String,
    #[serde(rename = "exitCode")]
    pub exit_code: i64,
    #[serde(
        rename = "deletedFiles",
        skip_serializing_if = "Vec::is_empty",
        default
    )]
    pub deleted_files: Vec<String>,
    #[serde(
        rename = "skippedFiles",
        skip_serializing_if = "Vec::is_empty",
        default
    )]
    pub skipped_files: Vec<SkippedFile>,
}

impl ComposeResult {
    fn failure(error: String) -> Self {
        ComposeResult {
            success: false,
            output: String::new(),
            error,
            exit_code: 1,
            deleted_files: Vec::new(),
            skipped_files: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ComposeService {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "Service")]
    pub service: String,
    #[serde(rename = "State")]
    pub state: String,
    #[serde(rename = "Status")]
    pub status: String,
    #[serde(rename = "Health", skip_serializing_if = "String::is_empty", default)]
    pub health: String,
    #[serde(rename = "Image")]
    pub image: String,
    #[serde(
        rename = "Publishers",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub publishers: Option<Vec<serde_json::Value>>,
}

pub fn parse_compose_ps(output: &str) -> Result<Vec<ComposeService>, String> {
    serde_json::from_str(output).map_err(|e| e.to_string())
}

#[derive(Clone, Default)]
struct Detected {
    cmd: String,
    args: Vec<String>,
    is_podman: bool,
    checked: bool,
}

pub struct ComposeClient {
    docker_socket: String,
    /// Endpoint string for DOCKER_HOST (unix://… or tcp://…).
    docker_host: String,
    stacks_dir: String,
    api_version: Mutex<String>,
    systemd_mode: Mutex<String>,
    detected: Mutex<Detected>,
    pub(crate) systemctl_runner: SystemctlRunner,
    pub(crate) systemd_available_override: Option<bool>,
}

impl ComposeClient {
    pub fn new(docker_socket: &str, stacks_dir: &str) -> Self {
        ComposeClient::with_host(
            docker_socket,
            &format!("unix://{docker_socket}"),
            stacks_dir,
        )
    }

    pub fn with_host(docker_socket: &str, docker_host: &str, stacks_dir: &str) -> Self {
        ComposeClient {
            docker_socket: docker_socket.to_string(),
            docker_host: docker_host.to_string(),
            stacks_dir: stacks_dir.to_string(),
            api_version: Mutex::new(String::new()),
            systemd_mode: Mutex::new(String::new()),
            detected: Mutex::new(Detected::default()),
            systemctl_runner: default_systemctl_runner(),
            systemd_available_override: None,
        }
    }

    /// Test constructor with a preset compose binary (Go tests use "true").
    pub fn with_preset_command(cmd: &str, stacks_dir: &str) -> Self {
        let client = ComposeClient::new("", stacks_dir);
        *client.detected.lock().unwrap() = Detected {
            cmd: cmd.to_string(),
            args: Vec::new(),
            is_podman: false,
            checked: true,
        };
        client
    }

    pub fn set_api_version(&self, version: &str) {
        *self.api_version.lock().unwrap() = version.to_string();
    }

    pub fn set_systemd_mode(&self, mode: &str) {
        *self.systemd_mode.lock().unwrap() = mode.to_string();
    }

    fn systemd_mode(&self) -> String {
        self.systemd_mode.lock().unwrap().clone()
    }

    pub async fn is_available(&self) -> bool {
        self.detect_compose_command().await.is_ok()
    }

    async fn detect_compose_command(&self) -> Result<Detected, String> {
        {
            let d = self.detected.lock().unwrap();
            if d.checked {
                return Ok(d.clone());
            }
        }
        struct Probe {
            name: &'static str,
            cmd: &'static str,
            args: &'static [&'static str],
            podman: bool,
        }
        let docker_first = [
            Probe {
                name: "docker compose (v2)",
                cmd: "docker",
                args: &["compose"],
                podman: false,
            },
            Probe {
                name: "docker-compose (v1)",
                cmd: "docker-compose",
                args: &[],
                podman: false,
            },
            Probe {
                name: "podman compose",
                cmd: "podman",
                args: &["compose"],
                podman: true,
            },
            Probe {
                name: "podman-compose",
                cmd: "podman-compose",
                args: &[],
                podman: true,
            },
        ];
        let podman_first = [
            Probe {
                name: "podman compose",
                cmd: "podman",
                args: &["compose"],
                podman: true,
            },
            Probe {
                name: "podman-compose",
                cmd: "podman-compose",
                args: &[],
                podman: true,
            },
            Probe {
                name: "docker compose (v2)",
                cmd: "docker",
                args: &["compose"],
                podman: false,
            },
            Probe {
                name: "docker-compose (v1)",
                cmd: "docker-compose",
                args: &[],
                podman: false,
            },
        ];
        let probes = if prefer_podman_providers(&self.docker_socket) {
            &podman_first
        } else {
            &docker_first
        };
        for p in probes {
            let mut version_args: Vec<&str> = p.args.to_vec();
            version_args.push("version");
            let ok = tokio::process::Command::new(p.cmd)
                .args(&version_args)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            if ok {
                let detected = Detected {
                    cmd: p.cmd.to_string(),
                    args: p.args.iter().map(|s| s.to_string()).collect(),
                    is_podman: p.podman,
                    checked: true,
                };
                *self.detected.lock().unwrap() = detected.clone();
                crate::log_debug!("Using {}", p.name);
                return Ok(detected);
            }
        }
        Err("no compose provider found. Install 'docker compose' (v2), 'docker-compose' (v1), 'podman compose', or 'podman-compose'".to_string())
    }

    pub async fn get_version(&self) -> Result<String, String> {
        let detected = self.detect_compose_command().await?;
        let mut version_args = detected.args.clone();
        version_args.push("version".to_string());
        version_args.push("--short".to_string());
        let output = tokio::process::Command::new(&detected.cmd)
            .args(&version_args)
            .output()
            .await;
        let output = match output {
            Ok(o) if o.status.success() => o.stdout,
            _ => {
                let mut plain = detected.args.clone();
                plain.push("version".to_string());
                let o = tokio::process::Command::new(&detected.cmd)
                    .args(&plain)
                    .output()
                    .await
                    .map_err(|e| e.to_string())?;
                if !o.status.success() {
                    return Err(format!("exit status {}", o.status.code().unwrap_or(1)));
                }
                o.stdout
            }
        };
        let text = String::from_utf8_lossy(&output);
        let lines: Vec<&str> = text
            .lines()
            .map(|l| l.trim())
            .filter(|l| !l.is_empty() && !l.contains("Executing external compose provider"))
            .collect();
        Ok(lines.join(" ").trim().to_string())
    }

    async fn login_to_registries(
        &self,
        detected: &Detected,
        registries: &[RegistryCredentials],
        deadline: Option<tokio::time::Instant>,
    ) {
        for reg in registries {
            if reg.username.is_empty() || reg.password.is_empty() {
                continue;
            }
            let registry_host = if reg.url.starts_with("http://") || reg.url.starts_with("https://")
            {
                reg.url
                    .split_once("://")
                    .map(|x| x.1)
                    .and_then(|rest| rest.split('/').next())
                    .unwrap_or("")
                    .to_string()
            } else {
                reg.url.clone()
            };
            if registry_host.is_empty() {
                crate::log_debug!("Compose: Skipping registry with empty host: {}", reg.url);
                continue;
            }
            crate::log_debug!("Compose: Logging into registry {}", registry_host);
            let login_cmd = if detected.is_podman {
                "podman"
            } else {
                "docker"
            };
            let mut cmd = tokio::process::Command::new(login_cmd);
            cmd.args([
                "login",
                "-u",
                &reg.username,
                "--password-stdin",
                &registry_host,
            ])
            .env("DOCKER_HOST", &self.docker_host)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped());
            if detected.is_podman {
                cmd.env("CONTAINER_HOST", &self.docker_host);
            }
            let run = async {
                let mut child = cmd.spawn().map_err(|e| e.to_string())?;
                if let Some(mut stdin) = child.stdin.take() {
                    let _ = stdin.write_all(reg.password.as_bytes()).await;
                }
                child.wait_with_output().await.map_err(|e| e.to_string())
            };
            let result = match deadline {
                Some(d) => match tokio::time::timeout_at(d, run).await {
                    Ok(r) => r,
                    Err(_) => Err("context deadline exceeded".to_string()),
                },
                None => run.await,
            };
            match result {
                Ok(out) if out.status.success() => {
                    crate::log_debug!("Compose: Successfully logged into {}", registry_host);
                }
                Ok(out) => {
                    crate::log_debug!(
                        "Compose: Failed to login to {}: {}",
                        registry_host,
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
                Err(e) => {
                    crate::log_debug!("Compose: Failed to login to {}: {}", registry_host, e);
                }
            }
        }
    }

    /// Execute a compose operation. `deadline` bounds the whole operation
    /// (edge mode passes COMPOSE_TIMEOUT; standard mode passes none, like
    /// Go). Returns `(result, deadline_exceeded)`.
    pub async fn execute(
        &self,
        op: &ComposeOperation,
        on_line: Option<OnLine>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(ComposeResult, bool), String> {
        let detected = match self.detect_compose_command().await {
            Ok(d) => d,
            Err(e) => return Ok((ComposeResult::failure(e), false)),
        };

        if op.operation == "up" || op.operation == "pull" {
            if let Some(regs) = &op.registries {
                self.login_to_registries(&detected, regs, deadline).await;
            }
        }

        let mut args: Vec<String> = Vec::new();
        if !op.project_name.is_empty() {
            args.push("-p".to_string());
            args.push(op.project_name.clone());
        }

        let mut stdin_content = String::new();
        let mut stack_dir: Option<PathBuf> = None;

        let files = op.files.clone().unwrap_or_default();
        if !files.is_empty() && !self.stacks_dir.is_empty() {
            let dir = abs_join(&self.stacks_dir, &op.project_name);
            if let Err(e) = std::fs::create_dir_all(&dir) {
                return Ok((
                    ComposeResult::failure(format!(
                        "Failed to create stack directory {}: {}. Ensure STACKS_DIR points to a writable path.",
                        dir.display(),
                        go_fs_error(&e)
                    )),
                    false,
                ));
            }
            for (rel_path, content) in &files {
                let abs_file = normalize_path(&dir.join(rel_path));
                if abs_file != dir && !abs_file.starts_with(&dir) {
                    return Ok((
                        ComposeResult::failure(format!(
                            "Path traversal rejected: {rel_path} escapes stack directory"
                        )),
                        false,
                    ));
                }
                if let Some(parent) = abs_file.parent() {
                    if parent != dir {
                        if let Err(e) = std::fs::create_dir_all(parent) {
                            return Ok((
                                ComposeResult::failure(format!(
                                    "Failed to create directory for {rel_path}: {}",
                                    go_fs_error(&e)
                                )),
                                false,
                            ));
                        }
                    }
                }
                let file_bytes = if let Some(b64) = content.strip_prefix("base64:") {
                    match BASE64.decode(b64) {
                        Ok(b) => b,
                        Err(e) => {
                            return Ok((
                                ComposeResult::failure(format!(
                                    "Failed to decode base64 content for {rel_path}: {e}"
                                )),
                                false,
                            ))
                        }
                    }
                } else {
                    content.as_bytes().to_vec()
                };
                if let Err(e) = write_file_0644(&abs_file, &file_bytes) {
                    return Ok((
                        ComposeResult::failure(format!(
                            "Failed to write file {rel_path}: {}",
                            go_fs_error(&e)
                        )),
                        false,
                    ));
                }
                crate::log_debug!("Compose: Wrote file {} to {}", rel_path, abs_file.display());
            }
            crate::log_debug!("Compose: Wrote {} files to {}", files.len(), dir.display());

            let mut compose_file_name = String::new();
            if !op.compose_file_name.is_empty() {
                compose_file_name = op.compose_file_name.clone();
                crate::log_debug!(
                    "Compose: Using explicit compose filename: {}",
                    compose_file_name
                );
            } else {
                for name in [
                    "docker-compose.yml",
                    "docker-compose.yaml",
                    "compose.yml",
                    "compose.yaml",
                ] {
                    if files.contains_key(name) {
                        compose_file_name = name.to_string();
                        break;
                    }
                }
            }
            if !compose_file_name.is_empty() {
                args.push("-f".to_string());
                args.push(dir.join(&compose_file_name).to_string_lossy().into_owned());
            } else if !op.compose_file.is_empty() {
                let compose_path = dir.join("docker-compose.yml");
                if let Err(e) = write_file_0644(&compose_path, op.compose_file.as_bytes()) {
                    return Ok((
                        ComposeResult::failure(format!(
                            "Failed to write compose file: {}",
                            go_fs_error(&e)
                        )),
                        false,
                    ));
                }
                args.push("-f".to_string());
                args.push(compose_path.to_string_lossy().into_owned());
            }
            stack_dir = Some(dir);
        } else if !op.compose_file.is_empty() {
            stdin_content = op.compose_file.clone();
            args.push("-f".to_string());
            args.push("-".to_string());
        }

        // Git deletion sync before `up`.
        let mut deleted_files: Vec<String> = Vec::new();
        let mut skipped_files: Vec<SkippedFile> = Vec::new();
        let files_to_delete = op.files_to_delete.clone().unwrap_or_default();
        if op.operation == "up" && !files_to_delete.is_empty() {
            let del_dir = stack_dir.clone().or_else(|| {
                if !self.stacks_dir.is_empty() && !op.project_name.is_empty() {
                    Some(abs_join(&self.stacks_dir, &op.project_name))
                } else {
                    None
                }
            });
            match del_dir {
                Some(dir) => {
                    let (d, s) = apply_file_deletions(&dir, &files_to_delete, false);
                    deleted_files = d;
                    skipped_files = s;
                }
                None => {
                    for f in &files_to_delete {
                        skipped_files.push(SkippedFile {
                            path: f.path.clone(),
                            reason: "apply-failed".to_string(),
                        });
                    }
                    crate::log_warn!(
                        "Deletion sync: no stack directory available, {} deletion(s) deferred",
                        files_to_delete.len()
                    );
                }
            }
        }

        if let Some(dir) = &stack_dir {
            let env_path = dir.join(".env");
            if env_path.exists() {
                args.push("--env-file".to_string());
                args.push(env_path.to_string_lossy().into_owned());
                crate::log_debug!("Compose: Adding --env-file {}", env_path.display());
            }
            let env_dockhand = dir.join(".env.dockhand");
            if env_dockhand.exists() {
                args.push("--env-file".to_string());
                args.push(env_dockhand.to_string_lossy().into_owned());
                crate::log_debug!("Compose: Adding --env-file {}", env_dockhand.display());
            }
        }

        // Detect a managing systemd unit before the compose run.
        let mut unit = None;
        if self.systemd_mode() != "off" && !op.project_name.is_empty() {
            let project_dir = stack_dir
                .clone()
                .map(|p| p.to_string_lossy().into_owned())
                .or_else(|| {
                    if op.work_dir.is_empty() {
                        None
                    } else {
                        Some(op.work_dir.clone())
                    }
                })
                .or_else(|| {
                    if self.stacks_dir.is_empty() {
                        None
                    } else {
                        Some(
                            abs_join(&self.stacks_dir, &op.project_name)
                                .to_string_lossy()
                                .into_owned(),
                        )
                    }
                });
            if let Some(project_dir) = project_dir {
                if matches!(
                    op.operation.as_str(),
                    "up" | "down" | "stop" | "start" | "restart"
                ) {
                    let available = self
                        .systemd_available_override
                        .unwrap_or_else(systemd_available);
                    let xdg = std::env::var_os("XDG_RUNTIME_DIR")
                        .map(|v| !v.is_empty())
                        .unwrap_or(false);
                    unit = find_compose_unit(
                        &self.systemctl_runner,
                        available,
                        xdg,
                        Path::new(&project_dir),
                        &op.project_name,
                    )
                    .await;
                }
            }
        }

        match op.operation.as_str() {
            "up" => {
                args.extend(["up".into(), "-d".into(), "--remove-orphans".into()]);
                if op.build {
                    args.push("--build".into());
                }
                if op.no_build_cache {
                    args.push("--no-cache".into());
                }
                if !op.pull_policy.is_empty() {
                    args.push("--pull".into());
                    args.push(op.pull_policy.clone());
                }
                if op.force_recreate {
                    args.push("--force-recreate".into());
                }
                if !op.service_name.is_empty() {
                    if op.service_name.starts_with('-') {
                        return Ok((
                            ComposeResult::failure(format!(
                                "Invalid service name: {:?}",
                                op.service_name
                            )),
                            false,
                        ));
                    }
                    args.push("--no-deps".into());
                    args.push(op.service_name.clone());
                }
            }
            "down" => {
                args.extend(["down".into(), "--remove-orphans".into()]);
                if op.remove_volumes {
                    args.push("--volumes".into());
                }
            }
            "pull" => args.push("pull".into()),
            "ps" => args.extend(["ps".into(), "--format".into(), "json".into()]),
            "logs" => {
                args.extend(["logs".into(), "--tail".into(), "100".into()]);
                if let Some(tail) = op.options.as_ref().and_then(|o| o.get("tail")) {
                    let last = args.len() - 1;
                    args[last] = tail.clone();
                }
            }
            "restart" => args.push("restart".into()),
            "stop" => args.push("stop".into()),
            "start" => args.push("start".into()),
            other => return Err(format!("unsupported compose operation: {other}")),
        }

        if let Some(services) = &op.services {
            for svc in services {
                if svc.starts_with('-') {
                    return Ok((
                        ComposeResult::failure(format!("Invalid service name: {svc:?}")),
                        false,
                    ));
                }
                args.push(svc.clone());
            }
        }

        let mut full_args = detected.args.clone();
        full_args.extend(args);

        // Clean environment.
        let mut env: Vec<(String, String)> =
            vec![("DOCKER_HOST".to_string(), self.docker_host.clone())];
        if detected.is_podman {
            env.push(("CONTAINER_HOST".to_string(), self.docker_host.clone()));
        }
        for key in ["PATH", "HOME", "USER"] {
            if let Ok(val) = std::env::var(key) {
                env.push((key.to_string(), val));
            }
        }
        if detected.is_podman {
            if let Ok(val) = std::env::var("XDG_RUNTIME_DIR") {
                env.push(("XDG_RUNTIME_DIR".to_string(), val));
            }
        }
        let api_version = self.api_version.lock().unwrap().clone();
        if !api_version.is_empty() {
            env.push(("DOCKER_API_VERSION".to_string(), api_version.clone()));
            crate::log_debug!("Compose: Using API version {}", api_version);
        }
        if let Some(env_vars) = &op.env_vars {
            for (key, value) in env_vars {
                if !valid_env_key(key) {
                    return Ok((
                        ComposeResult::failure(format!(
                            "Invalid environment variable name: {key:?}"
                        )),
                        false,
                    ));
                }
                if DENIED_ENV_KEYS.contains(&key.to_ascii_uppercase().as_str()) {
                    crate::log_warn!("Compose: Blocked dangerous environment variable: {}", key);
                    continue;
                }
                env.push((key.clone(), value.clone()));
            }
        }

        crate::log_debug!(
            "Compose: {} {} (project={})",
            detected.cmd,
            full_args.join(" "),
            op.project_name
        );

        let mut cmd = tokio::process::Command::new(&detected.cmd);
        cmd.args(&full_args)
            .env_clear()
            .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .stdin(if stdin_content.is_empty() {
                std::process::Stdio::null()
            } else {
                std::process::Stdio::piped()
            })
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        if let Some(dir) = &stack_dir {
            cmd.current_dir(dir);
        } else if !op.work_dir.is_empty() {
            cmd.current_dir(&op.work_dir);
        }

        let run_result = run_compose_command(cmd, stdin_content, on_line.clone(), deadline).await;
        let (stdout, stderr, exit_code, run_error, deadline_exceeded) = run_result;

        let mut result = ComposeResult {
            success: run_error.is_none(),
            output: stdout,
            error: String::new(),
            exit_code: 0,
            deleted_files,
            skipped_files,
        };
        if let Some(err) = run_error {
            result.exit_code = exit_code;
            result.error = if stderr.is_empty() {
                err
            } else {
                stderr.clone()
            };
            crate::log_debug!(
                "Compose failed: exit={} error={}",
                result.exit_code,
                result.error
            );
        } else {
            crate::log_debug!(
                "Compose completed: {} (project={})",
                op.operation,
                op.project_name
            );
        }

        // Resync the owning systemd unit.
        if let Some(unit) = unit {
            if result.success {
                let verb = if op.operation == "down" || op.operation == "stop" {
                    "stop"
                } else {
                    "restart"
                };
                if let Some(on_line) = &on_line {
                    on_line(format!(
                        "systemctl {verb} {} (resync systemd unit)",
                        unit.name
                    ));
                }
                crate::log_info!(
                    "Compose: resyncing systemd unit: systemctl {} {}",
                    verb,
                    unit.name
                );
                match unit.control(&self.systemctl_runner, verb).await {
                    Ok(_) => {
                        result.output += &format!("\nsystemctl {verb} {}: OK", unit.name);
                    }
                    Err((out, err)) => {
                        result.success = false;
                        result.exit_code = 1;
                        result.error = format!(
                            "compose {} succeeded but systemd resync failed: systemctl {} {}: {}: {}",
                            op.operation, verb, unit.name, err, out
                        );
                        crate::log_warn!("Compose: {}", result.error);
                    }
                }
            }
        }

        // Stack deletion after successful down + removeFiles.
        if op.operation == "down"
            && result.success
            && op.remove_files
            && !self.stacks_dir.is_empty()
            && !op.project_name.is_empty()
        {
            let base = normalize_path(&abs_path(Path::new(&self.stacks_dir)));
            let dir = abs_join(&self.stacks_dir, &op.project_name);
            if dir != base && dir.starts_with(&base) {
                if !files_to_delete.is_empty() {
                    let (removed, kept) = apply_file_deletions(&dir, &files_to_delete, true);
                    result.deleted_files = removed;
                    result.skipped_files = kept;
                }
                if std::fs::remove_dir(&dir).is_ok() {
                    crate::log_info!("Removed stack directory {} (stack deleted)", dir.display());
                } else if dir.exists() {
                    crate::log_info!(
                        "Stack directory kept (contains files not written by Dockhand): {}",
                        dir.display()
                    );
                }
            }
        }

        if op.operation == "ps" && !stderr.is_empty() && stderr.trim_start().starts_with('[') {
            result.output = stderr.clone();
        }
        if result.output.trim().is_empty() {
            result.output = stderr;
        }

        Ok((result, deadline_exceeded))
    }
}

fn abs_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_path(path)
    } else {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
        normalize_path(&cwd.join(path))
    }
}

fn abs_join(base: &str, name: &str) -> PathBuf {
    abs_path(&Path::new(base).join(name))
}

fn write_file_0644(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(path)?;
    f.write_all(bytes)
}

fn go_fs_error(e: &std::io::Error) -> String {
    super::io_reason(e)
}

/// A podman socket (after symlink resolution) prefers podman providers.
pub fn prefer_podman_providers(socket_path: &str) -> bool {
    let resolved = std::fs::canonicalize(socket_path)
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| socket_path.to_string());
    resolved.contains("podman")
}

/// Line splitter with no line-length cap (Go teeLines): emits complete
/// lines, and the final unterminated line on finish.
pub struct LineTee {
    pending: Vec<u8>,
    on_line: Option<OnLine>,
}

impl LineTee {
    pub fn new(on_line: Option<OnLine>) -> Self {
        LineTee {
            pending: Vec::new(),
            on_line,
        }
    }
    pub fn feed(&mut self, data: &[u8]) {
        if self.on_line.is_none() {
            return;
        }
        self.pending.extend_from_slice(data);
        while let Some(idx) = self.pending.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=idx).collect();
            let text = String::from_utf8_lossy(&line[..line.len() - 1]).into_owned();
            if let Some(cb) = &self.on_line {
                cb(text.trim_end_matches('\n').to_string());
            }
        }
    }
    pub fn finish(&mut self) {
        if !self.pending.is_empty() {
            if let Some(cb) = &self.on_line {
                cb(String::from_utf8_lossy(&self.pending)
                    .trim_end_matches('\n')
                    .to_string());
            }
            self.pending.clear();
        }
    }
}

async fn run_compose_command(
    mut cmd: tokio::process::Command,
    stdin_content: String,
    on_line: Option<OnLine>,
    deadline: Option<tokio::time::Instant>,
) -> (String, String, i64, Option<String>, bool) {
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return (
                String::new(),
                String::new(),
                0,
                Some(format!("exec: {}", super::io_reason(&e))),
                false,
            )
        }
    };
    if !stdin_content.is_empty() {
        if let Some(mut stdin) = child.stdin.take() {
            tokio::spawn(async move {
                let _ = stdin.write_all(stdin_content.as_bytes()).await;
            });
        }
    }
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    // Output accumulates in shared buffers so a deadline kill still
    // returns everything collected before the kill, like Go.
    let out_buf = Arc::new(Mutex::new(Vec::new()));
    let err_buf = Arc::new(Mutex::new(Vec::new()));
    let collect = {
        let out_buf = out_buf.clone();
        let err_buf = err_buf.clone();
        async move {
            tokio::join!(
                collect_stream(stdout_pipe, on_line.clone(), out_buf),
                collect_stream(stderr_pipe, on_line.clone(), err_buf)
            );
        }
    };

    // Wait for exit + output drain, bounded by deadline and a 10s
    // WaitDelay analogue after the process is gone.
    // Collect output concurrently with waiting: a compose run that fills
    // the pipe buffer would otherwise deadlock against wait().
    let wait_fut = async {
        let (status, ()) = tokio::join!(child.wait(), collect);
        status
    };
    let (status_result, deadline_exceeded) = match deadline {
        Some(d) => match tokio::time::timeout_at(d, wait_fut).await {
            Ok(s) => (s, false),
            Err(_) => {
                // Deadline: kill_on_drop fires when `child` drops inside
                // wait_fut. Report like Go's "signal: killed", keeping
                // the output collected before the kill.
                let stdout = String::from_utf8_lossy(&out_buf.lock().unwrap()).into_owned();
                let stderr = String::from_utf8_lossy(&err_buf.lock().unwrap()).into_owned();
                return (stdout, stderr, -1, Some("signal: killed".to_string()), true);
            }
        },
        None => (wait_fut.await, false),
    };
    let stdout = String::from_utf8_lossy(&out_buf.lock().unwrap()).into_owned();
    let stderr = String::from_utf8_lossy(&err_buf.lock().unwrap()).into_owned();

    match status_result {
        Ok(status) if status.success() => (stdout, stderr, 0, None, deadline_exceeded),
        Ok(status) => {
            let code = status.code().map(|c| c as i64).unwrap_or(-1);
            let err = if code < 0 {
                "signal: killed".to_string()
            } else {
                format!("exit status {code}")
            };
            (stdout, stderr, code, Some(err), deadline_exceeded)
        }
        Err(e) => (stdout, stderr, 0, Some(e.to_string()), deadline_exceeded),
    }
}

async fn collect_stream<R: tokio::io::AsyncRead + Unpin>(
    pipe: Option<R>,
    on_line: Option<OnLine>,
    sink: Arc<Mutex<Vec<u8>>>,
) {
    if let Some(mut pipe) = pipe {
        let mut tee = LineTee::new(on_line);
        let mut chunk = vec![0u8; 8192];
        loop {
            match pipe.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    sink.lock().unwrap().extend_from_slice(&chunk[..n]);
                    tee.feed(&chunk[..n]);
                }
                Err(_) => break,
            }
        }
        tee.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Port of TestPreferPodmanProviders_ResolvesSocketSymlink.
    #[test]
    fn prefer_podman_resolves_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("podman.sock");
        std::fs::write(&real, b"").unwrap();
        let link = dir.path().join("docker.sock");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(prefer_podman_providers(link.to_str().unwrap()));
        assert!(prefer_podman_providers(real.to_str().unwrap()));
        assert!(!prefer_podman_providers(
            dir.path().join("docker.sock.real").to_str().unwrap()
        ));
    }

    // Port of TestTeeLinesFlushesFinalLineWithoutNewline.
    #[test]
    fn tee_flushes_final_line() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let cb: OnLine = Arc::new(move |l| sink.lock().unwrap().push(l));
        let mut tee = LineTee::new(Some(cb));
        tee.feed(b"first line\nlast line without newline");
        tee.finish();
        assert_eq!(
            *lines.lock().unwrap(),
            vec![
                "first line".to_string(),
                "last line without newline".to_string()
            ]
        );
    }

    // Port of TestTeeLinesHandlesHugeLineWithoutDeadlock (content part).
    #[test]
    fn tee_handles_huge_line() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let cb: OnLine = Arc::new(move |l| sink.lock().unwrap().push(l));
        let mut tee = LineTee::new(Some(cb));
        let huge = "x".repeat(2 * 1024 * 1024);
        let payload = format!("{huge}\nEND\n");
        tee.feed(payload.as_bytes());
        tee.finish();
        let got = lines.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0], huge);
        assert_eq!(got[1], "END");
    }

    #[tokio::test]
    async fn execute_ps_without_compose_file_falls_back_to_stderr() {
        // Equivalent of Go TestExecuteEmitsLines/TestOutputFallsBackToStderr
        // but hermetic: a fake compose binary on a preset client.
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-compose");
        std::fs::write(
            &script,
            "#!/bin/sh\necho 'no configuration file provided: not found' >&2\nexit 1\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let client = ComposeClient::with_preset_command(
            script.to_str().unwrap(),
            dir.path().to_str().unwrap(),
        );
        let lines = Arc::new(Mutex::new(Vec::new()));
        let op = ComposeOperation {
            operation: "ps".to_string(),
            ..Default::default()
        };
        // A freshly written script can transiently fail with ETXTBSY when
        // other tests fork concurrently; retry that specific spawn error.
        let mut res = None;
        for _ in 0..50 {
            lines.lock().unwrap().clear();
            let sink = lines.clone();
            let cb: OnLine = Arc::new(move |l| sink.lock().unwrap().push(l));
            let (r, _) = client.execute(&op, Some(cb), None).await.unwrap();
            let busy = r.error.contains("Text file busy");
            res = Some(r);
            if !busy {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let res = res.unwrap();
        assert!(!res.success);
        assert!(
            res.output.contains("no configuration file provided"),
            "output={:?} error={:?} exit={}",
            res.output,
            res.error,
            res.exit_code
        );
        assert!(lines
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("no configuration file provided")));
    }

    #[tokio::test]
    async fn execute_writes_files_and_rejects_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let client = ComposeClient::with_preset_command("true", dir.path().to_str().unwrap());
        let mut files = BTreeMap::new();
        files.insert(
            "docker-compose.yml".to_string(),
            "services:\n  app:\n    image: alpine\n".to_string(),
        );
        files.insert("config/app.conf".to_string(), "base64:aGVsbG8=".to_string());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "demo".to_string(),
            files: Some(files),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success, "error={:?}", res.error);
        assert_eq!(
            std::fs::read(dir.path().join("demo/config/app.conf")).unwrap(),
            b"hello"
        );

        let mut bad = BTreeMap::new();
        bad.insert("../escape.txt".to_string(), "x".to_string());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "demo".to_string(),
            files: Some(bad),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(!res.success);
        assert!(
            res.error.contains("Path traversal rejected"),
            "{}",
            res.error
        );
    }

    #[tokio::test]
    async fn execute_rejects_flag_injection_and_bad_env() {
        let dir = tempfile::tempdir().unwrap();
        let client = ComposeClient::with_preset_command("true", dir.path().to_str().unwrap());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "demo".to_string(),
            service_name: "--privileged".to_string(),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(!res.success);
        assert!(res.error.contains("Invalid service name"));

        let mut env = BTreeMap::new();
        env.insert("BAD-KEY".to_string(), "x".to_string());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "demo".to_string(),
            env_vars: Some(env),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(!res.success);
        assert!(res.error.contains("Invalid environment variable name"));

        let op = ComposeOperation {
            operation: "bogus".to_string(),
            ..Default::default()
        };
        let err = client.execute(&op, None, None).await.unwrap_err();
        assert_eq!(err, "unsupported compose operation: bogus");
    }

    #[test]
    fn env_key_validation() {
        assert!(valid_env_key("FOO_BAR1"));
        assert!(valid_env_key("_x"));
        assert!(!valid_env_key("1FOO"));
        assert!(!valid_env_key("FOO-BAR"));
        assert!(!valid_env_key(""));
    }

    #[test]
    fn compose_operation_json_shape() {
        let op: ComposeOperation = serde_json::from_str(
            r#"{"operation":"up","projectName":"demo","workDir":"/x","streamOutput":true,"filesToDelete":[{"path":"a.txt","sha256":"abc"}]}"#,
        )
        .unwrap();
        assert_eq!(op.operation, "up");
        assert!(op.stream_output);
        assert_eq!(op.files_to_delete.unwrap()[0].path, "a.txt");
        let res = ComposeResult {
            success: true,
            output: "ok".into(),
            error: String::new(),
            exit_code: 0,
            deleted_files: vec![],
            skipped_files: vec![],
        };
        assert_eq!(
            serde_json::to_string(&res).unwrap(),
            r#"{"success":true,"output":"ok","exitCode":0}"#
        );
    }

    // -- Systemd resync tests (port of systemd_test.go) ---------------------

    type Calls = Arc<Mutex<Vec<String>>>;

    fn stub_systemd(loaded_dir: std::path::PathBuf) -> (crate::docker::SystemctlRunner, Calls) {
        let calls: Calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let runner: crate::docker::SystemctlRunner = Arc::new(move |user, args| {
            let recorded = recorded.clone();
            let loaded_dir = loaded_dir.clone();
            Box::pin(async move {
                let prefix = if user { "user" } else { "system" };
                recorded
                    .lock()
                    .unwrap()
                    .push(format!("{prefix} {}", args.join(" ")));
                if user {
                    return (
                        Vec::new(),
                        Err("Failed to connect to bus: No medium found".to_string()),
                    );
                }
                if args.first().map(|a| a.as_str()) == Some("show") {
                    if args.get(1).map(|a| a.as_str()) == Some("podman-compose@4get.service") {
                        return (
                            format!("loaded\n{}\n", loaded_dir.display()).into_bytes(),
                            Ok(()),
                        );
                    }
                    return (
                        Vec::new(),
                        Err(format!("Unit {} could not be found.", args[1])),
                    );
                }
                (Vec::new(), Ok(()))
            })
        });
        (runner, calls)
    }

    fn true_client_with_systemd(
        runner: crate::docker::SystemctlRunner,
        stacks_dir: &str,
    ) -> ComposeClient {
        let mut client = ComposeClient::with_preset_command("true", stacks_dir);
        client.systemctl_runner = runner;
        client.systemd_available_override = Some(true);
        client
    }

    #[tokio::test]
    async fn find_compose_unit_matches_working_directory() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = std::fs::canonicalize(dir.path()).unwrap();
        let (runner, _calls) = stub_systemd(resolved);
        let unit = crate::docker::find_compose_unit(&runner, true, false, dir.path(), "4get")
            .await
            .expect("unit found");
        assert_eq!(unit.name, "podman-compose@4get.service");
        assert!(!unit.user);
    }

    #[tokio::test]
    async fn find_compose_unit_rejects_mismatch_and_unsafe() {
        let dir = tempfile::tempdir().unwrap();
        let (runner, calls) = stub_systemd(std::path::PathBuf::from("/etc/compose/4get"));
        assert!(
            crate::docker::find_compose_unit(&runner, true, false, dir.path(), "4get")
                .await
                .is_none()
        );

        let (runner, calls2) = stub_systemd(dir.path().to_path_buf());
        assert!(
            crate::docker::find_compose_unit(&runner, true, false, dir.path(), "a; rm -rf /")
                .await
                .is_none()
        );
        assert!(calls2.lock().unwrap().is_empty());
        let _ = calls;
    }

    #[tokio::test]
    async fn find_compose_unit_nil_without_systemd_and_user_scope() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let (runner, calls) = stub_systemd(other.path().to_path_buf());
        assert!(
            crate::docker::find_compose_unit(&runner, false, false, dir.path(), "4get")
                .await
                .is_none()
        );
        assert!(calls.lock().unwrap().is_empty());

        // Without XDG_RUNTIME_DIR the user scope is skipped.
        let _ = crate::docker::find_compose_unit(&runner, true, false, dir.path(), "4get").await;
        assert!(
            !calls.lock().unwrap().iter().any(|c| c.starts_with("user ")),
            "{:?}",
            calls.lock().unwrap()
        );
        // With it, the user scope is probed.
        let _ = crate::docker::find_compose_unit(&runner, true, true, dir.path(), "4get").await;
        assert!(
            calls.lock().unwrap().iter().any(|c| c.starts_with("user ")),
            "{:?}",
            calls.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn execute_up_resyncs_and_down_stops_unit() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = std::fs::canonicalize(dir.path()).unwrap();
        let (runner, calls) = stub_systemd(resolved);
        let client = true_client_with_systemd(runner, dir.path().to_str().unwrap());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "4get".to_string(),
            work_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success, "error={:?}", res.error);
        assert!(
            res.output
                .contains("systemctl restart podman-compose@4get.service"),
            "output={:?} error={:?} exit={}",
            res.output,
            res.error,
            res.exit_code
        );
        assert!(calls
            .lock()
            .unwrap()
            .contains(&"system restart podman-compose@4get.service".to_string()));

        let op = ComposeOperation {
            operation: "down".to_string(),
            ..op
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success);
        assert!(calls
            .lock()
            .unwrap()
            .contains(&"system stop podman-compose@4get.service".to_string()));
    }

    #[tokio::test]
    async fn execute_down_finds_unit_via_stacks_dir() {
        let dir = tempfile::tempdir().unwrap();
        let stack = dir.path().join("4get");
        std::fs::create_dir_all(&stack).unwrap();
        let resolved = std::fs::canonicalize(&stack).unwrap();
        let (runner, calls) = stub_systemd(resolved);
        let client = true_client_with_systemd(runner, dir.path().to_str().unwrap());
        let op = ComposeOperation {
            operation: "down".to_string(),
            project_name: "4get".to_string(),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success, "error={:?}", res.error);
        assert!(calls
            .lock()
            .unwrap()
            .contains(&"system stop podman-compose@4get.service".to_string()));
    }

    #[tokio::test]
    async fn execute_resync_failure_fails_result() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = std::fs::canonicalize(dir.path()).unwrap();
        let runner: crate::docker::SystemctlRunner = Arc::new(move |_user, args| {
            let resolved = resolved.clone();
            Box::pin(async move {
                if args.first().map(|a| a.as_str()) == Some("show") {
                    return (
                        format!("loaded\n{}\n", resolved.display()).into_bytes(),
                        Ok(()),
                    );
                }
                (
                    b"Job for podman-compose@4get.service failed".to_vec(),
                    Err("exit status 1".to_string()),
                )
            })
        });
        let client = true_client_with_systemd(runner, dir.path().to_str().unwrap());
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "4get".to_string(),
            work_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(!res.success);
        assert!(res.error.contains("systemd resync failed"), "{}", res.error);
    }

    #[tokio::test]
    async fn execute_skips_systemd_when_off_and_unmanaged() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = std::fs::canonicalize(dir.path()).unwrap();
        let (runner, calls) = stub_systemd(resolved);
        let client = true_client_with_systemd(runner, dir.path().to_str().unwrap());
        client.set_systemd_mode("off");
        let op = ComposeOperation {
            operation: "up".to_string(),
            project_name: "4get".to_string(),
            work_dir: dir.path().to_str().unwrap().to_string(),
            ..Default::default()
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success);
        assert!(calls.lock().unwrap().is_empty());

        client.set_systemd_mode("auto");
        let op = ComposeOperation {
            project_name: "other".to_string(),
            ..op
        };
        let (res, _) = client.execute(&op, None, None).await.unwrap();
        assert!(res.success);
        assert!(!calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("system restart") || c.starts_with("system stop")));
    }
}
