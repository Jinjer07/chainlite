//! New-block notifications over WebSocket (`eth_subscribe("newHeads")`), feature `ws`.
//!
//! The subscription only wakes the synchroniser: block data still comes from the regular
//! RPC, with all its checks. While the socket is down the synchroniser polls as usual.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::builder::Shared;

/// A connection that sends nothing for this long is considered dead and reopened (nodes
/// send a header every block; a ping is answered too).
const SILENCE: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Keeps a `newHeads` subscription open on one of `urls`, publishing each head number on
/// `heads` and the connection state in [`SyncStatus::subscribed`](crate::SyncStatus).
pub(crate) async fn follow(urls: Vec<String>, heads: watch::Sender<u64>, shared: Arc<Shared>) {
    let mut backoff = Duration::from_millis(200);
    for url in urls.iter().cycle() {
        if heads.is_closed() {
            return;
        }
        let started = Instant::now();
        let result = session(url, &heads, &shared).await;
        shared.status.send_modify(|s| s.subscribed = false);
        match result {
            Ok(()) => debug!("head subscription closed by the node; reconnecting"),
            Err(e) => warn!(error = %e, "head subscription failed; polling meanwhile"),
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = Duration::from_millis(200);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn session(url: &str, heads: &watch::Sender<u64>, shared: &Shared) -> Result<(), String> {
    let (mut ws, _) = tokio::time::timeout(SILENCE, tokio_tungstenite::connect_async(url))
        .await
        .map_err(|_| "connection timed out".to_string())?
        .map_err(|e| format!("cannot connect: {e}"))?;
    let request = r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#;
    ws.send(Message::text(request))
        .await
        .map_err(|e| e.to_string())?;
    loop {
        let msg = match tokio::time::timeout(SILENCE, ws.next()).await {
            Err(_) => return Err(format!("no message for {SILENCE:?}")),
            Ok(None) => return Ok(()),
            Ok(Some(msg)) => msg.map_err(|e| e.to_string())?,
        };
        let text = match msg {
            Message::Text(t) => t,
            Message::Close(_) => return Ok(()),
            _ => continue, // pings are answered by tungstenite
        };
        let v: Value = serde_json::from_str(&text).map_err(|e| format!("invalid message: {e}"))?;
        if v.get("id").and_then(Value::as_u64) == Some(1) {
            if let Some(err) = v.get("error") {
                return Err(format!("eth_subscribe refused: {err}"));
            }
            info!("subscribed to new heads over WebSocket");
            shared.status.send_modify(|s| s.subscribed = true);
            continue;
        }
        let number = v
            .pointer("/params/result/number")
            .and_then(Value::as_str)
            .and_then(|n| u64::from_str_radix(n.trim_start_matches("0x"), 16).ok());
        if let Some(n) = number {
            debug!(block = n, "new head");
            heads.send_replace(n);
        }
    }
}
