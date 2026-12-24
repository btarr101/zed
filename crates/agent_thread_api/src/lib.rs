//! Generic local Agent Thread API protocol for Zed.
//!
//! This crate is intentionally free of Zed UI and Roost concepts. A local client
//! connects to Zed's private socket, authenticates with the token from the
//! discovery file, and sends newline-delimited request JSON. Zed owns model
//! execution, context windows, tools, permissions, and conversation persistence;
//! the protocol only exposes thread lifecycle control and status.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

pub const PROTOCOL_VERSION: u8 = 1;
pub const DISCOVERY_FILE_NAME: &str = "agent-thread-api.json";
pub const MAX_REQUEST_BYTES: u64 = 2 * 1024 * 1024;
pub const MAX_REQUEST_ID_BYTES: usize = 128;
pub const MAX_TOKEN_BYTES: usize = 256;
pub const MAX_METHOD_BYTES: usize = 128;
pub const MAX_EVENT_RECORDS: usize = 512;

/// Method names accepted by the local Agent Thread API.
pub mod methods {
    pub const INSTANCE_INFO: &str = "instance.info";
    pub const THREADS_LIST: &str = "threads.list";
    pub const THREADS_GET: &str = "threads.get";
    pub const THREADS_CREATE: &str = "threads.create";
    pub const THREADS_PROMPT: &str = "threads.prompt";
    pub const THREADS_INTERRUPT: &str = "threads.interrupt";
    pub const THREADS_ARCHIVE: &str = "threads.archive";
    pub const EVENTS_SUBSCRIBE: &str = "events.subscribe";
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRequest {
    pub version: u8,
    pub token: String,
    pub request_id: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse {
    pub version: u8,
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
}

impl ApiResponse {
    pub fn success(request_id: impl Into<String>, result: Value) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            request_id: request_id.into(),
            result: Some(result),
            error: None,
        }
    }

    pub fn error(
        request_id: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            request_id: request_id.into(),
            result: None,
            error: Some(ApiError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }

    pub fn error_code(request_id: impl Into<String>, code: impl Into<String>) -> Self {
        let code = code.into();
        Self::error(request_id, code.clone(), code)
    }
}

impl ApiRequest {
    /// Parses a request line and checks protocol framing and size limits.
    pub fn parse_line(line: &[u8]) -> Result<Self, &'static str> {
        if line.len() as u64 > MAX_REQUEST_BYTES {
            return Err("PAYLOAD_TOO_LARGE");
        }
        let request: Self = serde_json::from_slice(line).map_err(|_| "INVALID_REQUEST")?;
        if request.version != PROTOCOL_VERSION
            || request.request_id.is_empty()
            || request.request_id.len() > MAX_REQUEST_ID_BYTES
            || request.method.is_empty()
            || request.method.len() > MAX_METHOD_BYTES
            || request.token.len() > MAX_TOKEN_BYTES
            || !request.params.is_object()
        {
            return Err("INVALID_REQUEST");
        }
        Ok(request)
    }
}

/// Transport used by the local Agent Thread API listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    UnixSocket,
    Tcp,
}

/// Discovery record written by Zed for local clients. The file is private to
/// the current user; the token is required on every request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveryFile {
    pub version: u8,
    pub protocol_version: u8,
    pub transport: Transport,
    /// Unix socket path, or a `host:port` TCP endpoint for cross-host clients.
    pub endpoint: String,
    /// Present for [`Transport::UnixSocket`] listeners (kept for Unix clients).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_path: Option<PathBuf>,
    pub token: String,
    pub pid: u32,
    pub instance_id: String,
    pub workspace: PathBuf,
}

/// Coarse thread state reported by the API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadState {
    Idle,
    Running,
    AwaitingConfirmation,
    Failed,
    Closed,
    Unconfirmed,
}

impl ThreadState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::AwaitingConfirmation => "awaiting_confirmation",
            Self::Failed => "failed",
            Self::Closed => "closed",
            Self::Unconfirmed => "unconfirmed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadInfo {
    pub thread_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub state: ThreadState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<u64>,
    pub archived: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry_count: Option<usize>,
    pub last_sequence: u64,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateThreadParams {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    /// Optional charter/instruction text seeded ahead of the initial prompt.
    #[serde(default)]
    pub instructions: Option<String>,
    /// Optional first user message. When present it is submitted automatically.
    #[serde(default)]
    pub initial_prompt: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThreadIdParams {
    pub thread_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptParams {
    pub thread_id: String,
    pub text: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscribeParams {
    #[serde(default)]
    pub after_sequence: Option<u64>,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

/// Current event cursor per thread.
pub fn empty_instance_info(workspace: &std::path::Path) -> Value {
    serde_json::json!({
        "protocol_version": PROTOCOL_VERSION,
        "workspace": workspace,
        "capabilities": [
            methods::INSTANCE_INFO,
            methods::THREADS_LIST,
            methods::THREADS_GET,
            methods::THREADS_CREATE,
            methods::THREADS_PROMPT,
            methods::THREADS_INTERRUPT,
            methods::THREADS_ARCHIVE,
            methods::EVENTS_SUBSCRIBE,
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_bounded_request() {
        let line = br#"{"version":1,"token":"secret","request_id":"req-1","method":"threads.list","params":{}}"#;
        let request = ApiRequest::parse_line(line).unwrap();
        assert_eq!(request.method, methods::THREADS_LIST);
        assert_eq!(request.request_id, "req-1");
    }

    #[test]
    fn rejects_malformed_requests() {
        assert_eq!(
            ApiRequest::parse_line(
                br#"{"version":2,"token":"t","request_id":"r","method":"m","params":{}}"#
            )
            .unwrap_err(),
            "INVALID_REQUEST"
        );
        assert_eq!(
            ApiRequest::parse_line(
                br#"{"version":1,"token":"t","request_id":"","method":"m","params":{}}"#
            )
            .unwrap_err(),
            "INVALID_REQUEST"
        );
        assert_eq!(
            ApiRequest::parse_line(
                br#"{"version":1,"token":"t","request_id":"r","method":"m","params":[]}"#
            )
            .unwrap_err(),
            "INVALID_REQUEST"
        );
    }
}
