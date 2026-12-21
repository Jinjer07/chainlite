//! `HttpRpc` against a fake JSON-RPC server: retries on 429/5xx, fail-over between URLs,
//! error classification, and a full sync over HTTP backed by a `MockChain`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockSelector, BlockTag, HttpRpc, LogFilter, Rpc};
use chainlite::{Address, B256, ChainLite, RpcError, U256, address};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");

/// Starts a one-request-per-connection HTTP server. `handler(n, request_json)` returns
/// `(status, body)` for the `n`-th request (0-based). A `429` whose body is a number sends
/// it as `Retry-After` (seconds).
async fn serve<F>(handler: F) -> String
where
    F: Fn(u64, Value) -> (u16, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handler = Arc::new(handler);
    let counter = Arc::new(AtomicU64::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let handler = handler.clone();
            let counter = counter.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let (head_end, len) = loop {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..p]).to_lowercase();
                        let len = head
                            .lines()
                            .find_map(|l| {
                                l.strip_prefix("content-length:")
                                    .map(|v| v.trim().parse().unwrap())
                            })
                            .unwrap_or(0usize);
                        break (p + 4, len);
                    }
                };
                while buf.len() < head_end + len {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let req: Value = serde_json::from_slice(&buf[head_end..head_end + len]).unwrap();
                let (status, body) = handler(counter.fetch_add(1, Ordering::SeqCst), req);
                let retry_after = match body.parse::<u64>() {
                    Ok(s) if status == 429 => format!("retry-after: {s}\r\n"),
                    _ => String::new(),
                };
                let resp = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n{retry_after}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    url
}

fn ok(req: &Value, result: Value) -> (u16, String) {
    (
        200,
        json!({ "jsonrpc": "2.0", "id": req["id"], "result": result }).to_string(),
    )
}

fn fast(urls: Vec<String>) -> HttpRpc {
    HttpRpc::new(urls)
        .unwrap()
        .with_base_delay(Duration::from_millis(5))
}

#[tokio::test]
async fn retries_429_and_5xx() {
    let url = serve(|n, req| match n {
        0 => (429, "slow down".into()),
        1 => (503, "unavailable".into()),
        _ => ok(&req, json!("0x1")),
    })
    .await;
    assert_eq!(fast(vec![url]).chain_id().await.unwrap(), 1);
}

#[tokio::test]
async fn fails_over_to_the_next_url() {
    let dead = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", l.local_addr().unwrap())
    }; // listener dropped: connection refused
    let live = serve(|_, req| ok(&req, json!("0x2a"))).await;
    assert_eq!(fast(vec![dead, live]).block_number().await.unwrap(), 42);
}

#[tokio::test]
async fn classifies_json_rpc_errors() {
    let url = serve(|_, req| {
        (200, json!({"jsonrpc":"2.0","id":req["id"],"error":{"code":-32005,"message":"query returned more than 10000 results"}}).to_string())
    })
    .await;
    let filter = LogFilter {
        addresses: vec![TOKEN],
        topic0: vec![],
        blocks: BlockSelector::Range { from: 0, to: 10 },
    };
    assert!(matches!(
        fast(vec![url]).logs(&filter).await,
        Err(RpcError::TooManyResults(_))
    ));
}

#[tokio::test]
async fn gives_up_after_max_retries() {
    let url = serve(|_, _| (503, String::new())).await;
    let rpc = fast(vec![url]).with_max_retries(2);
    assert!(matches!(rpc.chain_id().await, Err(RpcError::Transport(_))));
}

#[tokio::test]
async fn rate_limits_are_waited_out_beyond_max_retries() {
    let url = serve(|n, req| match n {
        0..10 => (429, String::new()),
        _ => ok(&req, json!("0x1")),
    })
    .await;
    let rpc = fast(vec![url]).with_max_retries(2);
    assert_eq!(rpc.chain_id().await.unwrap(), 1);
}

#[tokio::test]
async fn gives_up_when_rate_limited_for_too_long() {
    let url = serve(|_, _| (429, String::new())).await;
    let rpc = fast(vec![url]).with_rate_limit_patience(Duration::from_millis(100));
    assert_eq!(rpc.chain_id().await, Err(RpcError::RateLimited));
}

#[tokio::test]
async fn retry_after_is_obeyed() {
    let url = serve(|n, req| match n {
        0 => (429, "1".into()),
        _ => ok(&req, json!("0x1")),
    })
    .await;
    let t = std::time::Instant::now();
    assert_eq!(fast(vec![url]).chain_id().await.unwrap(), 1);
    assert!(t.elapsed() >= Duration::from_secs(1), "{:?}", t.elapsed());
}

/// A provider allowing 5 requests at once, refilled at 50 per second; more get `429`.
#[tokio::test]
async fn concurrent_calls_get_through_a_rate_limit() {
    let bucket = std::sync::Mutex::new((5.0f64, std::time::Instant::now()));
    let limited = Arc::new(AtomicU64::new(0));
    let l = limited.clone();
    let url = serve(move |_, req| {
        let mut b = bucket.lock().unwrap();
        let now = std::time::Instant::now();
        b.0 = (b.0 + now.duration_since(b.1).as_secs_f64() * 50.0).min(5.0);
        b.1 = now;
        if b.0 < 1.0 {
            l.fetch_add(1, Ordering::SeqCst);
            return (429, String::new());
        }
        b.0 -= 1.0;
        ok(&req, json!("0x1"))
    })
    .await;
    let rpc = Arc::new(
        HttpRpc::new(vec![url])
            .unwrap()
            .with_base_delay(Duration::from_millis(10)),
    );
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..100 {
        let rpc = rpc.clone();
        set.spawn(async move { rpc.chain_id().await });
    }
    while let Some(r) = set.join_next().await {
        assert_eq!(r.unwrap().unwrap(), 1);
    }
    // Every call got through, though the provider refused many requests on the way.
    assert!(limited.load(Ordering::SeqCst) > 0);
}

fn hex(n: u64) -> String {
    format!("{n:#x}")
}

fn parse_u64(v: &Value) -> u64 {
    u64::from_str_radix(v.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

/// A JSON-RPC node backed by a `MockChain`, rate-limiting every 4th request.
async fn fake_node(chain: MockChain) -> String {
    serve(move |n, req| {
        if n % 4 == 3 {
            return (429, String::new());
        }
        let chain = chain.clone();
        let params = req["params"].clone();
        let method = req["method"].as_str().unwrap().to_string();
        let result = poll_now(async move {
            match method.as_str() {
                "eth_chainId" => json!(hex(chain.chain_id().await.unwrap())),
                "eth_blockNumber" => json!(hex(chain.block_number().await.unwrap())),
                "eth_getBlockByNumber" => {
                    let tag = match params[0].as_str().unwrap() {
                        "finalized" => BlockTag::Finalized,
                        "latest" => BlockTag::Latest,
                        _ => BlockTag::Number(parse_u64(&params[0])),
                    };
                    match chain.header(tag).await.unwrap() {
                        Some(h) => json!({
                            "number": hex(h.number), "hash": h.hash, "parentHash": h.parent_hash,
                            "timestamp": hex(h.timestamp), "transactions": []
                        }),
                        None => Value::Null,
                    }
                }
                "eth_getLogs" => {
                    let f = &params[0];
                    let blocks = match f.get("blockHash") {
                        Some(h) => {
                            BlockSelector::Hash(serde_json::from_value::<B256>(h.clone()).unwrap())
                        }
                        None => BlockSelector::Range {
                            from: parse_u64(&f["fromBlock"]),
                            to: parse_u64(&f["toBlock"]),
                        },
                    };
                    let filter = LogFilter {
                        addresses: serde_json::from_value(f["address"].clone()).unwrap(),
                        topic0: serde_json::from_value(f["topics"][0].clone()).unwrap(),
                        blocks,
                    };
                    let logs: Vec<Value> = chain
                        .logs(&filter)
                        .await
                        .unwrap()
                        .into_iter()
                        .map(|l| {
                            json!({
                                "address": l.address, "topics": l.topics, "data": l.data,
                                "blockNumber": hex(l.block_number), "blockHash": l.block_hash,
                                "transactionHash": l.tx_hash, "logIndex": hex(l.log_index),
                                "transactionIndex": "0x0", "removed": false
                            })
                        })
                        .collect();
                    json!(logs)
                }
                m => panic!("unexpected method {m}"),
            }
        });
        ok(&req, result)
    })
    .await
}

/// `MockChain` futures never wait (no latency is set), so they can be polled to completion
/// synchronously inside the request handler.
fn poll_now<F: std::future::Future>(f: F) -> F::Output {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut f = std::pin::pin!(f);
    loop {
        if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn full_sync_over_http() {
    let chain = MockChain::new(1);
    let alice = address!("0x00000000000000000000000000000000000000a1");
    for n in 1..=150u64 {
        let to = if n % 3 == 0 {
            alice
        } else {
            Address::with_last_byte(n as u8)
        };
        chain.mine(vec![MockLog::erc20_transfer(
            TOKEN,
            Address::ZERO,
            to,
            U256::from(n),
        )]);
    }
    let url = fake_node(chain.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let db = ChainLite::open(dir.path().join("h.db"))
        .rpc(url)
        .watch(
            TOKEN,
            ["event Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .from_block(0)
        .block_range(16, 64)
        .reorg_window(10)
        .poll_interval(Duration::from_millis(10))
        .start()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), db.wait_for_block(150))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(db.events("Transfer").count().unwrap(), 150);
    let to_alice = db.events("Transfer").where_eq("to", alice).all().unwrap();
    assert_eq!(to_alice.len(), 50);
    assert_eq!(to_alice[0].uint("value"), Some(U256::from(3)));
    db.shutdown().await;
}
