use std::path::Path;

use async_trait::async_trait;
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::endpoint::{LocalEndpoint, parse_local_endpoint};

pub const MAX_UDS_WAKE_FRAME_BYTES: usize = 64 * 1024;

/// Shared newline-delimited JSON reply for local `0600` UDS wake control sockets
/// (`ClaudeChannelWake` in `mbx-mcp` and `PtyWake` in `services/mbx`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UdsWakeReply {
    pub ok: bool,
    pub status: String, // "woken" | "steered" | "failed"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

async fn send_uds_json_frame(
    path: &Path,
    signal: &WakeSignal,
    is_steer: bool,
) -> WakeAttemptResult {
    let mut encoded = match serde_json::to_vec(signal) {
        Ok(b) => b,
        Err(e) => {
            return WakeAttemptResult::Failed {
                detail: format!("failed to encode UDS wake frame: {e}"),
            };
        }
    };
    encoded.push(b'\n');
    if encoded.len() > MAX_UDS_WAKE_FRAME_BYTES {
        return WakeAttemptResult::Failed {
            detail: "UDS wake signal exceeds 64 KiB frame cap".into(),
        };
    }

    let stream = match UnixStream::connect(path).await {
        Ok(s) => s,
        Err(e) => {
            return WakeAttemptResult::Failed {
                detail: format!("UDS wake connect failed ({}): {e}", path.display()),
            };
        }
    };
    let (reader, mut writer) = stream.into_split();
    if let Err(e) = writer.write_all(&encoded).await {
        return WakeAttemptResult::Failed {
            detail: format!("UDS wake write failed: {e}"),
        };
    }
    let _ = writer.flush().await;

    let mut line = Vec::new();
    let br = BufReader::new(reader);
    match br
        .take(MAX_UDS_WAKE_FRAME_BYTES as u64)
        .read_until(b'\n', &mut line)
        .await
    {
        Ok(0) => WakeAttemptResult::Failed {
            detail: "UDS wake socket closed without reply".into(),
        },
        Ok(_) => match serde_json::from_slice::<UdsWakeReply>(&line) {
            Ok(reply) if reply.ok => {
                if is_steer || reply.status == "steered" {
                    WakeAttemptResult::Steered {
                        detail: reply.detail,
                    }
                } else {
                    WakeAttemptResult::Woken {
                        detail: reply.detail,
                    }
                }
            }
            Ok(reply) => WakeAttemptResult::Failed {
                detail: reply
                    .detail
                    .unwrap_or_else(|| format!("UDS wake rejected (status: {})", reply.status)),
            },
            Err(e) => WakeAttemptResult::Failed {
                detail: format!("invalid UDS wake reply JSON: {e}"),
            },
        },
        Err(e) => WakeAttemptResult::Failed {
            detail: format!("UDS wake read failed: {e}"),
        },
    }
}

/// Wakes or steers a Claude Code MCP stdio shim (`mbx mcp serve --claude-channel`)
/// over its local `0600` UDS control socket.
#[derive(Debug, Default, Clone, Copy)]
pub struct ClaudeChannelWake;

impl ClaudeChannelWake {
    async fn dispatch_uds(
        &self,
        target: &WakeTarget,
        signal: &WakeSignal,
        is_steer: bool,
    ) -> WakeAttemptResult {
        let Some(ref raw) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "claude_channel wake missing endpoint".into(),
            };
        };
        match parse_local_endpoint(raw) {
            Ok(LocalEndpoint::Unix(path)) => send_uds_json_frame(&path, signal, is_steer).await,
            Ok(_) => WakeAttemptResult::Failed {
                detail: "claude_channel expects unix:// endpoint".into(),
            },
            Err(e) => WakeAttemptResult::Failed {
                detail: e.to_string(),
            },
        }
    }
}

#[async_trait]
impl WakeTransport for ClaudeChannelWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::ClaudeChannel
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        self.dispatch_uds(target, signal, false).await
    }

    async fn steer(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        self.dispatch_uds(target, signal, true).await
    }
}

/// Wakes an idle `mbx run <tool>` supervised PTY session over its `0600` UDS control socket.
/// Intentionally does not implement mid-turn `steer` (never injects raw keystrokes mid-turn).
#[derive(Debug, Default, Clone, Copy)]
pub struct PtyWake;

#[async_trait]
impl WakeTransport for PtyWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::PtyControl
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        let Some(ref raw) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "pty_control wake missing endpoint".into(),
            };
        };
        match parse_local_endpoint(raw) {
            Ok(LocalEndpoint::Unix(path)) => send_uds_json_frame(&path, signal, false).await,
            Ok(_) => WakeAttemptResult::Failed {
                detail: "pty_control expects unix:// endpoint".into(),
            },
            Err(e) => WakeAttemptResult::Failed {
                detail: e.to_string(),
            },
        }
    }
}
