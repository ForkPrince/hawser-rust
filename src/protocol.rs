//! Edge-mode wire protocol, a direct port of `internal/protocol/messages.go`.
//! JSON field names, `omitempty` behaviour and field order match Go's
//! `encoding/json` output for the same structs.

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const PROTOCOL_VERSION: &str = "1.0";

pub const TYPE_HELLO: &str = "hello";
pub const TYPE_WELCOME: &str = "welcome";
pub const TYPE_REQUEST: &str = "request";
pub const TYPE_RESPONSE: &str = "response";
pub const TYPE_STREAM: &str = "stream";
pub const TYPE_STREAM_END: &str = "stream_end";
pub const TYPE_METRICS: &str = "metrics";
pub const TYPE_CONTAINER_EVENT: &str = "container_event";
pub const TYPE_PING: &str = "ping";
pub const TYPE_PONG: &str = "pong";
pub const TYPE_ERROR: &str = "error";
pub const TYPE_EXEC_START: &str = "exec_start";
pub const TYPE_EXEC_READY: &str = "exec_ready";
pub const TYPE_EXEC_INPUT: &str = "exec_input";
pub const TYPE_EXEC_OUTPUT: &str = "exec_output";
pub const TYPE_EXEC_RESIZE: &str = "exec_resize";
pub const TYPE_EXEC_END: &str = "exec_end";

pub const CAPABILITY_COMPOSE: &str = "compose";
pub const CAPABILITY_EXEC: &str = "exec";
pub const CAPABILITY_METRICS: &str = "metrics";
pub const CAPABILITY_EVENTS: &str = "events";
pub const CAPABILITY_GIT_SYNC_DELETE: &str = "git-sync-delete";

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct BaseMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct HelloMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub version: String,
    pub protocol: String,
    #[serde(rename = "agentId")]
    pub agent_id: String,
    #[serde(rename = "agentName")]
    pub agent_name: String,
    pub token: String,
    #[serde(
        rename = "tokenHash",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub token_hash: String,
    #[serde(rename = "dockerVersion")]
    pub docker_version: String,
    pub hostname: String,
    pub capabilities: Vec<String>,
}

impl HelloMessage {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        agent_id: &str,
        agent_name: &str,
        token: &str,
        token_hash: &str,
        docker_version: &str,
        hostname: &str,
        hawser_version: &str,
        capabilities: Vec<String>,
    ) -> Self {
        HelloMessage {
            msg_type: TYPE_HELLO.to_string(),
            version: hawser_version.to_string(),
            protocol: PROTOCOL_VERSION.to_string(),
            agent_id: agent_id.to_string(),
            agent_name: agent_name.to_string(),
            token: token.to_string(),
            token_hash: token_hash.to_string(),
            docker_version: docker_version.to_string(),
            hostname: hostname.to_string(),
            capabilities,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WelcomeMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "environmentId", default)]
    pub environment_id: i64,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub message: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RequestMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "requestId")]
    pub request_id: String,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub headers: Option<BTreeMap<String, String>>,
    /// Raw JSON body, preserved byte-for-byte like Go's `json.RawMessage`.
    /// Custom deserialize so an explicit `null` body is kept (Go forwards
    /// the literal `null` to Docker) instead of collapsing to None.
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        deserialize_with = "deserialize_raw_body"
    )]
    pub body: Option<Box<serde_json::value::RawValue>>,
    #[serde(rename = "isBinary", skip_serializing_if = "is_false", default)]
    pub is_binary: bool,
    #[serde(default)]
    pub streaming: bool,
}

fn deserialize_raw_body<'de, D>(
    deserializer: D,
) -> Result<Option<Box<serde_json::value::RawValue>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
    Ok(Some(raw))
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ResponseMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "requestId")]
    pub request_id: String,
    #[serde(rename = "statusCode")]
    pub status_code: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub headers: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub body: String,
    #[serde(rename = "isBinary", skip_serializing_if = "is_false", default)]
    pub is_binary: bool,
}

impl ResponseMessage {
    /// Port of `NewResponseMessage`: binary bodies (by content type or
    /// non-printable bytes) are base64-encoded with `isBinary: true`.
    pub fn new(
        request_id: &str,
        status_code: i64,
        headers: Option<BTreeMap<String, String>>,
        body: &[u8],
    ) -> Self {
        let mut is_binary = false;
        let mut body_str = String::new();
        if !body.is_empty() {
            let mut content_type = "";
            if let Some(h) = &headers {
                for (k, v) in h {
                    if k == "Content-Type" || k == "content-type" {
                        content_type = v;
                        break;
                    }
                }
            }
            if content_type.contains("octet-stream")
                || content_type.contains("raw-stream")
                || content_type.contains("tar")
                || content_type.contains("gzip")
            {
                is_binary = true;
            }
            if !is_binary {
                for &b in body {
                    if b < 0x09 || (0x0D < b && b < 0x20) || b == 0x7F {
                        is_binary = true;
                        break;
                    }
                }
            }
            if is_binary {
                body_str = BASE64.encode(body);
            } else {
                body_str = String::from_utf8_lossy(body).into_owned();
            }
        }
        ResponseMessage {
            msg_type: TYPE_RESPONSE.to_string(),
            request_id: request_id.to_string(),
            status_code,
            headers,
            body: body_str,
            is_binary,
        }
    }
}

/// Go marshals `[]byte` as a base64 string; `data` does the same here.
mod base64_bytes {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(data: &[u8], ser: S) -> Result<S::Ok, S::Error> {
        ser.serialize_str(&BASE64.encode(data))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(de)?;
        BASE64.decode(s).map_err(serde::de::Error::custom)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct StreamMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "requestId")]
    pub request_id: String,
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub stream: String,
}

impl StreamMessage {
    pub fn new(request_id: &str, data: Vec<u8>, stream: &str) -> Self {
        StreamMessage {
            msg_type: TYPE_STREAM.to_string(),
            request_id: request_id.to_string(),
            data,
            stream: stream.to_string(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct StreamEndMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "requestId")]
    pub request_id: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub reason: String,
}

impl StreamEndMessage {
    pub fn new(request_id: &str, reason: &str) -> Self {
        StreamEndMessage {
            msg_type: TYPE_STREAM_END.to_string(),
            request_id: request_id.to_string(),
            reason: reason.to_string(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct HostMetrics {
    #[serde(rename = "cpuUsage", serialize_with = "serialize_go_float")]
    pub cpu_usage: f64,
    #[serde(rename = "cpuCores")]
    pub cpu_cores: i64,
    #[serde(rename = "memoryTotal")]
    pub memory_total: u64,
    #[serde(rename = "memoryUsed")]
    pub memory_used: u64,
    #[serde(rename = "memoryFree")]
    pub memory_free: u64,
    #[serde(rename = "diskTotal")]
    pub disk_total: u64,
    #[serde(rename = "diskUsed")]
    pub disk_used: u64,
    #[serde(rename = "diskFree")]
    pub disk_free: u64,
    #[serde(rename = "networkRxBytes")]
    pub network_rx_bytes: u64,
    #[serde(rename = "networkTxBytes")]
    pub network_tx_bytes: u64,
    pub uptime: u64,
}

/// Go's encoding/json prints integral float64 values without a fraction
/// (0, not 0.0); match that on the wire.
fn serialize_go_float<S: serde::Serializer>(v: &f64, ser: S) -> Result<S::Ok, S::Error> {
    if v.fract() == 0.0 && v.is_finite() && *v >= -9.0e15 && *v <= 9.0e15 {
        ser.serialize_i64(*v as i64)
    } else {
        ser.serialize_f64(*v)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetricsMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub timestamp: i64,
    pub metrics: HostMetrics,
}

impl MetricsMessage {
    pub fn new(timestamp: i64, metrics: HostMetrics) -> Self {
        MetricsMessage {
            msg_type: TYPE_METRICS.to_string(),
            timestamp,
            metrics,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ContainerEvent {
    #[serde(rename = "containerId")]
    pub container_id: String,
    #[serde(
        rename = "containerName",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub container_name: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub image: String,
    pub action: String,
    #[serde(
        rename = "actorAttributes",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub actor_attributes: Option<BTreeMap<String, String>>,
    pub timestamp: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ContainerEventMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub event: ContainerEvent,
}

impl ContainerEventMessage {
    pub fn new(event: ContainerEvent) -> Self {
        ContainerEventMessage {
            msg_type: TYPE_CONTAINER_EVENT.to_string(),
            event,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PingMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(default)]
    pub timestamp: i64,
}

impl PingMessage {
    pub fn new(timestamp: i64) -> Self {
        PingMessage {
            msg_type: TYPE_PING.to_string(),
            timestamp,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PongMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(default)]
    pub timestamp: i64,
}

impl PongMessage {
    pub fn new(timestamp: i64) -> Self {
        PongMessage {
            msg_type: TYPE_PONG.to_string(),
            timestamp,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ErrorMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(
        rename = "requestId",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub request_id: String,
    pub error: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub code: String,
}

impl ErrorMessage {
    pub fn new(request_id: &str, error: &str, code: &str) -> Self {
        ErrorMessage {
            msg_type: TYPE_ERROR.to_string(),
            request_id: request_id.to_string(),
            error: error.to_string(),
            code: code.to_string(),
        }
    }
}

pub fn parse_message_type(data: &[u8]) -> Result<String, serde_json::Error> {
    let base: BaseMessage = serde_json::from_slice(data)?;
    Ok(base.msg_type)
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecStartMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
    #[serde(rename = "containerId")]
    pub container_id: String,
    #[serde(default)]
    pub cmd: String,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub cols: i64,
    #[serde(default)]
    pub rows: i64,
    #[serde(skip_serializing_if = "is_false", default)]
    pub attach: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecReadyMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
}

impl ExecReadyMessage {
    pub fn new(exec_id: &str) -> Self {
        ExecReadyMessage {
            msg_type: TYPE_EXEC_READY.to_string(),
            exec_id: exec_id.to_string(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecInputMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
    /// Base64-encoded input data.
    #[serde(default)]
    pub data: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecOutputMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
    /// Base64-encoded output data.
    pub data: String,
}

impl ExecOutputMessage {
    pub fn new(exec_id: &str, data: &[u8]) -> Self {
        ExecOutputMessage {
            msg_type: TYPE_EXEC_OUTPUT.to_string(),
            exec_id: exec_id.to_string(),
            data: BASE64.encode(data),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecResizeMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
    #[serde(default)]
    pub cols: i64,
    #[serde(default)]
    pub rows: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ExecEndMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(rename = "execId")]
    pub exec_id: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub reason: String,
}

impl ExecEndMessage {
    pub fn new(exec_id: &str, reason: &str) -> Self {
        ExecEndMessage {
            msg_type: TYPE_EXEC_END.to_string(),
            exec_id: exec_id.to_string(),
            reason: reason.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json<T: Serialize>(v: &T) -> String {
        serde_json::to_string(v).unwrap()
    }

    #[test]
    fn hello_shape_and_omitempty() {
        let h = HelloMessage::new(
            "id-1",
            "agent",
            "tok",
            "hash",
            "29.0",
            "host",
            "v1",
            vec!["exec".into(), "compose".into()],
        );
        assert_eq!(
            json(&h),
            r#"{"type":"hello","version":"v1","protocol":"1.0","agentId":"id-1","agentName":"agent","token":"tok","tokenHash":"hash","dockerVersion":"29.0","hostname":"host","capabilities":["exec","compose"]}"#
        );
        let h2 = HelloMessage::new("id", "a", "t", "", "d", "h", "v", vec![]);
        assert!(!json(&h2).contains("tokenHash"));
        assert!(json(&h2).contains(r#""capabilities":[]"#));
    }

    #[test]
    fn response_binary_detection() {
        let mut headers = BTreeMap::new();
        headers.insert("Content-Type".to_string(), "application/json".to_string());
        let r = ResponseMessage::new("r1", 200, Some(headers.clone()), br#"{"ok":true}"#);
        assert!(!r.is_binary);
        assert_eq!(r.body, r#"{"ok":true}"#);
        assert_eq!(
            json(&r),
            r#"{"type":"response","requestId":"r1","statusCode":200,"headers":{"Content-Type":"application/json"},"body":"{\"ok\":true}"}"#
        );

        // Binary content type.
        headers.insert(
            "Content-Type".to_string(),
            "application/vnd.docker.raw-stream".to_string(),
        );
        let r = ResponseMessage::new("r1", 200, Some(headers), b"abc");
        assert!(r.is_binary);
        assert_eq!(r.body, BASE64.encode(b"abc"));

        // Non-printable bytes.
        let r = ResponseMessage::new("r1", 200, None, &[0x01, 0x02]);
        assert!(r.is_binary);
        // Tab/newline/CR and UTF-8 high bytes are not binary per Go's check.
        let r = ResponseMessage::new("r1", 200, None, "a\tb\nc\r\nd\x7f".as_bytes());
        assert!(r.is_binary, "DEL is binary");
        let r = ResponseMessage::new("r1", 200, None, "héllo\n".as_bytes());
        assert!(!r.is_binary);
        // Empty body omitted.
        let r = ResponseMessage::new("r1", 204, None, b"");
        assert_eq!(
            json(&r),
            r#"{"type":"response","requestId":"r1","statusCode":204}"#
        );
    }

    #[test]
    fn stream_data_is_base64_string() {
        let s = StreamMessage::new("r1", b"hello".to_vec(), "");
        assert_eq!(
            json(&s),
            r#"{"type":"stream","requestId":"r1","data":"aGVsbG8="}"#
        );
        let back: StreamMessage = serde_json::from_str(
            r#"{"type":"stream","requestId":"r1","data":"aGVsbG8=","stream":"stdout"}"#,
        )
        .unwrap();
        assert_eq!(back.data, b"hello");
        assert_eq!(back.stream, "stdout");
    }

    #[test]
    fn welcome_without_environment_id() {
        // Dockhand omits environmentId; Go zero-fills it.
        let w: WelcomeMessage =
            serde_json::from_str(r#"{"type":"welcome","message":"ok"}"#).unwrap();
        assert_eq!(w.environment_id, 0);
    }

    #[test]
    fn request_raw_body_preserved() {
        let req: RequestMessage = serde_json::from_str(
            r#"{"type":"request","requestId":"r","method":"POST","path":"/x","body":{"a": 1},"streaming":false}"#,
        )
        .unwrap();
        assert_eq!(req.body.unwrap().get(), r#"{"a": 1}"#);
        assert!(!req.is_binary);
        assert!(req.headers.is_none());
        let req: RequestMessage = serde_json::from_str(
            r#"{"type":"request","requestId":"r","method":"POST","path":"/x","body":null,"streaming":false}"#,
        )
        .unwrap();
        assert_eq!(req.body.unwrap().get(), "null");
    }

    #[test]
    fn misc_shapes() {
        assert_eq!(
            json(&ErrorMessage::new("r", "boom", "DOCKER_ERROR")),
            r#"{"type":"error","requestId":"r","error":"boom","code":"DOCKER_ERROR"}"#
        );
        assert_eq!(
            json(&PingMessage::new(42)),
            r#"{"type":"ping","timestamp":42}"#
        );
        assert_eq!(
            json(&ExecOutputMessage::new("e1", b"hi")),
            r#"{"type":"exec_output","execId":"e1","data":"aGk="}"#
        );
        assert_eq!(
            json(&StreamEndMessage::new("r", "completed")),
            r#"{"type":"stream_end","requestId":"r","reason":"completed"}"#
        );
        let m = MetricsMessage::new(1, HostMetrics::default());
        assert!(json(&m).contains(r#""cpuUsage":0.0"#) || json(&m).contains(r#""cpuUsage":0"#));
        assert_eq!(
            parse_message_type(br#"{"type":"welcome"}"#).unwrap(),
            "welcome"
        );
        assert!(parse_message_type(b"not json").is_err());
    }

    #[test]
    fn exec_start_attach_omitempty() {
        let m: ExecStartMessage = serde_json::from_str(
            r#"{"type":"exec_start","execId":"e","containerId":"c","cmd":"/bin/sh","user":"","cols":80,"rows":24}"#,
        )
        .unwrap();
        assert!(!m.attach);
        assert!(!json(&m).contains("attach"));
    }
}
