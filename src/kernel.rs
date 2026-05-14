//! Kernel socket client — connects to the ostk daemon.
//!
//! Sends JSON-RPC requests over the Unix domain socket at .ostk/ostk.sock
//! and returns the response. Same protocol as `ostk serve` / `ostk listen`.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::UnixStream;

/// A JSON-RPC request to the kernel.
#[derive(Serialize)]
struct Request {
    jsonrpc: &'static str,
    id: u64,
    method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<serde_json::Value>,
}

/// A JSON-RPC response from the kernel.
#[derive(Deserialize)]
struct Response {
    #[allow(dead_code)]
    jsonrpc: String,
    #[allow(dead_code)]
    id: Option<u64>,
    result: Option<serde_json::Value>,
    error: Option<serde_json::Value>,
}

/// Client for the ostk kernel socket.
///
/// Each integration driver constructs one with its own `clientInfo` so the
/// kernel-side audit log can identify which driver is calling. Typically:
///
/// ```ignore
/// let kc = KernelClient::new(
///     socket_path,
///     env!("CARGO_PKG_NAME"),
///     env!("CARGO_PKG_VERSION"),
/// );
/// ```
pub struct KernelClient {
    socket_path: PathBuf,
    client_name: String,
    client_version: String,
    next_id: Arc<AtomicU64>,
}

/// A handshook, kept-open kernel connection. Use this when you need
/// multiple RPCs to land on the *same* dispatcher — e.g. one turn's
/// `session/bind`, `session/dispatch`, and `session/events` polls — so
/// the daemon's per-dispatcher cursor state survives across calls.
///
/// Drop the connection when the turn ends; the daemon will clean up.
pub struct KernelConnection {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    next_id: Arc<AtomicU64>,
    client_name: String,
    client_version: String,
}

impl KernelClient {
    /// Construct a client. `client_name`/`client_version` are sent in the
    /// MCP `initialize` handshake's `clientInfo` and recorded by the kernel
    /// for audit lineage. Pass your driver crate's name and version.
    pub fn new(
        socket_path: impl Into<PathBuf>,
        client_name: impl Into<String>,
        client_version: impl Into<String>,
    ) -> Self {
        Self {
            socket_path: socket_path.into(),
            client_name: client_name.into(),
            client_version: client_version.into(),
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Check if the kernel socket exists and is connectable.
    pub async fn alive(&self) -> bool {
        UnixStream::connect(&self.socket_path).await.is_ok()
    }

    /// Open a fresh socket and complete the MCP handshake. Returns a
    /// `KernelConnection` you can call multiple times — all RPCs will hit
    /// the same daemon-side dispatcher, so per-dispatcher state (like
    /// `session/events` cursors) is preserved across calls.
    pub async fn connect(&self) -> Result<KernelConnection, String> {
        let stream = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            UnixStream::connect(&self.socket_path),
        )
        .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => return Err(format!("socket connect: {e}")),
            Err(_) => return Err("kernel connect timeout (5s)".to_string()),
        };

        let (reader, writer) = stream.into_split();
        let mut conn = KernelConnection {
            reader: BufReader::new(reader),
            writer,
            next_id: Arc::clone(&self.next_id),
            client_name: self.client_name.clone(),
            client_version: self.client_version.clone(),
        };
        conn.handshake().await?;
        Ok(conn)
    }

    /// Send a verb to the kernel and return the result as a string.
    ///
    /// Each call opens a fresh connection, performs the MCP handshake
    /// (initialize + notifications/initialized), then sends the actual request.
    /// The daemon requires this handshake before accepting tools/call.
    /// Send a verb to the kernel and return the result as a string.
    ///
    /// Opens a fresh connection, performs the MCP handshake, sends the
    /// request, and drops the connection. For multi-call workflows that
    /// must share dispatcher state (e.g. session/events cursors), use
    /// `connect()` to keep one connection open across calls.
    pub async fn call(
        &self,
        method: &str,
        params: Option<serde_json::Value>,
    ) -> Result<String, String> {
        let mut conn = self.connect().await?;
        let value = conn.call_json(method, params).await?;
        Ok(extract_text(&value))
    }

    /// Send a JSON-RPC request and return the raw result Value.
    ///
    /// Mirrors `call()` but skips the MCP `extract_text` step — daemon
    /// methods like `session/dispatch` return structured JSON that we'd
    /// otherwise have to re-parse from a pretty-printed string.
    ///
    /// Opens a fresh connection per call. For multi-call workflows that
    /// must share dispatcher state, use `connect()` and call methods on
    /// the returned `KernelConnection`.
    pub async fn call_json(
        &self,
        method: &str,
        params: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        let mut conn = self.connect().await?;
        conn.call_json(method, params).await
    }

    /// Execute an ostk verb via the kernel's tool surface.
    ///
    /// Routes `verb("status", None, caller)` → `tools/call(name="status")`
    /// through the daemon's MCP interface. Includes caller identity for
    /// kernel-side ACLs.
    pub async fn verb(
        &self,
        verb: &str,
        args: Option<serde_json::Value>,
        caller: Option<serde_json::Value>,
    ) -> Result<String, String> {
        let mut arguments = args.unwrap_or_else(|| serde_json::json!({}));
        if let Some(c) = caller {
            if let Some(obj) = arguments.as_object_mut() {
                obj.insert("caller".to_string(), c);
            }
        }

        let params = serde_json::json!({
            "name": verb,
            "arguments": arguments,
        });
        self.call("tools/call", Some(params)).await
    }

    /// Get the socket path for display.
    #[allow(dead_code)]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }
}

impl KernelConnection {
    async fn handshake(&mut self) -> Result<(), String> {
        let init_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let init_req = Request {
            jsonrpc: "2.0",
            id: init_id,
            method: "initialize".to_string(),
            params: Some(serde_json::json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": self.client_name, "version": self.client_version }
            })),
        };
        let mut init_line =
            serde_json::to_string(&init_req).map_err(|e| format!("serialize init: {e}"))?;
        init_line.push('\n');
        self.writer
            .write_all(init_line.as_bytes())
            .await
            .map_err(|e| format!("write init: {e}"))?;

        let mut init_resp_line = String::new();
        match tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.reader.read_line(&mut init_resp_line),
        )
        .await
        {
            Ok(Ok(0)) => return Err("kernel closed connection during init".to_string()),
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(format!("read init: {e}")),
            Err(_) => return Err("kernel init timeout (10s)".to_string()),
        }
        let init_resp: Response =
            serde_json::from_str(&init_resp_line).map_err(|e| format!("parse init: {e}"))?;
        if let Some(err) = init_resp.error {
            return Err(format!("init failed: {err}"));
        }

        let notif = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        let mut notif_line =
            serde_json::to_string(&notif).map_err(|e| format!("serialize notif: {e}"))?;
        notif_line.push('\n');
        self.writer
            .write_all(notif_line.as_bytes())
            .await
            .map_err(|e| format!("write notif: {e}"))?;
        Ok(())
    }

    /// Send a JSON-RPC request on this connection and return the raw
    /// result. Each call reuses the existing socket — the daemon sees
    /// them all as one dispatcher session, so per-dispatcher state
    /// (e.g. session/events cursors) persists across calls.
    pub async fn call_json(
        &mut self,
        method: &str,
        params: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let req = Request {
            jsonrpc: "2.0",
            id,
            method: method.to_string(),
            params,
        };
        let mut line = serde_json::to_string(&req).map_err(|e| format!("serialize: {e}"))?;
        line.push('\n');
        self.writer
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("write: {e}"))?;

        let mut response_line = String::new();
        match tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.reader.read_line(&mut response_line),
        )
        .await
        {
            Ok(Ok(0)) => return Err("kernel closed connection".to_string()),
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(format!("read: {e}")),
            Err(_) => return Err("kernel timeout (30s)".to_string()),
        }

        let resp: Response =
            serde_json::from_str(&response_line).map_err(|e| format!("parse: {e}"))?;

        if let Some(err) = resp.error {
            Err(format!("{err}"))
        } else {
            Ok(resp.result.unwrap_or(serde_json::Value::Null))
        }
    }
}

/// Extract human-readable text from an MCP tools/call result.
///
/// MCP responses come as `{"content": [{"type": "text", "text": "..."}]}`.
/// This function pulls out the text parts and joins them, falling back to
/// raw JSON if the structure doesn't match.
fn extract_text(value: &serde_json::Value) -> String {
    // Direct string — return as-is
    if let Some(s) = value.as_str() {
        return unwrap_bash_envelope(s);
    }

    // MCP content array: {"content": [{"type": "text", "text": "..."}]}
    if let Some(content) = value.get("content").and_then(|c| c.as_array()) {
        let texts: Vec<String> = content
            .iter()
            .filter_map(|item| {
                if item.get("type").and_then(|t| t.as_str()) == Some("text") {
                    item.get("text")
                        .and_then(|t| t.as_str())
                        .map(unwrap_bash_envelope)
                } else {
                    None
                }
            })
            .collect();

        if !texts.is_empty() {
            return texts.join("\n");
        }
    }

    // Fallback: pretty-print JSON
    serde_json::to_string_pretty(value).unwrap_or_default()
}

/// Unwrap the Bash tool JSON envelope if present.
///
/// The Bash/shell tool returns: `{"duration_ms":N,"exit_code":N,"output":"...","lines":{...}}`
/// followed optionally by kernel voice envelope lines (`[loadavg] ...`, `[ctx] ...`, etc.)
/// that the daemon appends after the tool output.
///
/// We want the `output` field of the JSON *plus* any trailing content,
/// concatenated so the caller sees them as one continuous stream — exactly
/// what a terminal session would show.
///
/// A strict `serde_json::from_str` fails when the JSON is followed by
/// trailing bytes, which is why the kernel voice envelopes used to leak
/// through verbatim alongside the JSON wrapper. `StreamDeserializer`
/// parses the first JSON value and reports the byte offset where it
/// stopped, so we can pick up the remainder cleanly.
///
/// We only unwrap when the first JSON value has the shape of a bash envelope
/// (`duration_ms` + `exit_code` + `output` all present) to avoid accidentally
/// mangling JSON-returning verbs that happen to include an `output` field.
fn unwrap_bash_envelope(text: &str) -> String {
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<serde_json::Value>();
    let Some(Ok(first)) = stream.next() else {
        return text.to_string();
    };

    let is_bash = first.get("duration_ms").is_some()
        && first.get("exit_code").is_some()
        && first.get("output").is_some();
    if !is_bash {
        return text.to_string();
    }

    let output = first
        .get("output")
        .and_then(|o| o.as_str())
        .unwrap_or("")
        .to_string();

    let consumed = stream.byte_offset();
    let remainder = text
        .get(consumed..)
        .unwrap_or("")
        .trim_start_matches(['\n', '\r', ' ', '\t']);

    if remainder.is_empty() {
        output
    } else if output.is_empty() {
        remainder.to_string()
    } else {
        format!("{output}\n{remainder}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unwrap_pure_bash_envelope() {
        let text = r#"{"duration_ms":11,"exit_code":0,"lines":{"shown":2,"total":2},"output":"reap: 9 reaped. table compacted.\n  OS integrity: OK"}"#;
        let out = unwrap_bash_envelope(text);
        assert_eq!(out, "reap: 9 reaped. table compacted.\n  OS integrity: OK");
    }

    #[test]
    fn unwrap_bash_envelope_with_trailing_envelope_lines() {
        // The real failure mode: bash JSON followed by kernel voice lines.
        let text = r#"{"duration_ms":11,"exit_code":0,"output":"reap: 9 reaped. table compacted.\n  OS integrity: OK"}
[loadavg] needles: 0 open (0 P0) | fleet: 3/3 alive | nudges: 0
[meminfo] ctx: 0% 0k/800k Buffers:0k tok_calls:2
[ctx] Δ1t:boot | audit:+26 | needles:0 | fleet:3/3 | nudge:0 | conflict:none"#;
        let out = unwrap_bash_envelope(text);
        let expected = "reap: 9 reaped. table compacted.\n  OS integrity: OK\n\
                        [loadavg] needles: 0 open (0 P0) | fleet: 3/3 alive | nudges: 0\n\
                        [meminfo] ctx: 0% 0k/800k Buffers:0k tok_calls:2\n\
                        [ctx] Δ1t:boot | audit:+26 | needles:0 | fleet:3/3 | nudge:0 | conflict:none";
        assert_eq!(out, expected);
    }

    #[test]
    fn non_bash_json_left_alone() {
        // JSON that doesn't have the bash-envelope shape must pass through.
        let text = r#"{"foo":"bar","output":"not bash"}"#;
        let out = unwrap_bash_envelope(text);
        assert_eq!(out, text);
    }

    #[test]
    fn plain_text_pass_through() {
        let text = "no json at all — just text";
        let out = unwrap_bash_envelope(text);
        assert_eq!(out, text);
    }

    #[test]
    fn empty_output_with_trailing_envelopes() {
        // bash with empty output but kernel still appends envelope lines.
        let text = r#"{"duration_ms":1,"exit_code":0,"output":""}
[ctx] foo:bar"#;
        let out = unwrap_bash_envelope(text);
        assert_eq!(out, "[ctx] foo:bar");
    }

    #[test]
    fn multiline_output_preserved() {
        let text = r#"{"duration_ms":5,"exit_code":0,"output":"line one\nline two\nline three"}"#;
        let out = unwrap_bash_envelope(text);
        assert_eq!(out, "line one\nline two\nline three");
    }
}
