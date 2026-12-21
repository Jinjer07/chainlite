//! New-block notifications over WebSocket (`ws` feature), against a local server.
#![cfg(feature = "ws")]

use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::{Address, ChainLite, U256, address};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

chainlite::sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
// Only catches a hang: slow CI runners (Windows) need several times the local time.
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
enum Cmd {
    Head(u64),
    Drop,
}

/// A WebSocket server answering `eth_subscribe("newHeads")`; `refuse` answers with an error.
async fn server(refuse: bool) -> (String, broadcast::Sender<Cmd>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (tx, _) = broadcast::channel(16);
    let cmds = tx.clone();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut rx = cmds.subscribe();
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let Some(Ok(Message::Text(req))) = ws.next().await else {
                    return;
                };
                assert!(req.contains("eth_subscribe") && req.contains("newHeads"));
                let reply = if refuse {
                    r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"no"}}"#
                } else {
                    r#"{"jsonrpc":"2.0","id":1,"result":"0xabc"}"#
                };
                ws.send(Message::text(reply)).await.unwrap();
                while let Ok(cmd) = rx.recv().await {
                    match cmd {
                        Cmd::Head(n) => {
                            let msg = format!(
                                r#"{{"jsonrpc":"2.0","method":"eth_subscription","params":{{"subscription":"0xabc","result":{{"number":"{n:#x}","hash":"0x00"}}}}}}"#
                            );
                            if ws.send(Message::text(msg)).await.is_err() {
                                return;
                            }
                        }
                        Cmd::Drop => return,
                    }
                }
            });
        }
    });
    (url, tx)
}

fn transfer(n: u64) -> MockLog {
    MockLog::erc20_transfer(TOKEN, Address::ZERO, Address::repeat_byte(1), U256::from(n))
}

fn chain(blocks: u64) -> MockChain {
    let chain = MockChain::new(1);
    for n in 1..=blocks {
        chain.mine(vec![transfer(n)]);
    }
    chain
}

async fn until(db: &ChainLite, what: &str, f: impl Fn(&chainlite::SyncStatus) -> bool) {
    tokio::time::timeout(TIMEOUT, async {
        while !f(&db.status()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", db.status()));
}

async fn start(dir: &tempfile::TempDir, chain: &MockChain, url: &str, poll: Duration) -> ChainLite {
    ChainLite::open(dir.path().join("ws.db"))
        .rpc_client(chain.clone())
        .ws(url)
        .watch_event::<Transfer>(TOKEN)
        .from_block(0)
        .poll_interval(poll)
        .start()
        .await
        .unwrap()
}

#[tokio::test]
async fn announced_heads_are_indexed_without_polling() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(5);
    let (url, heads) = server(false).await;
    // Polling once an hour: only the subscription can bring new blocks in time.
    let db = start(&dir, &chain, &url, Duration::from_secs(3600)).await;
    until(&db, "the initial sync and subscription", |s| {
        s.next_block == 6 && s.subscribed
    })
    .await;

    for n in 6..=8 {
        chain.mine(vec![transfer(n)]);
        heads.send(Cmd::Head(n)).unwrap();
        until(&db, "the announced block", |s| s.next_block == n + 1).await;
    }
    assert_eq!(db.events_of::<Transfer>().count().unwrap(), 8);
    db.shutdown().await;
}

#[tokio::test]
async fn a_dropped_subscription_is_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(3);
    let (url, heads) = server(false).await;
    let db = start(&dir, &chain, &url, Duration::from_secs(3600)).await;
    until(&db, "the subscription", |s| {
        s.next_block == 4 && s.subscribed
    })
    .await;

    heads.send(Cmd::Drop).unwrap();
    until(&db, "the drop", |s| !s.subscribed).await;
    until(&db, "the reconnection", |s| s.subscribed).await;

    chain.mine(vec![transfer(4)]);
    heads.send(Cmd::Head(4)).unwrap();
    until(&db, "the block announced after reconnecting", |s| {
        s.next_block == 5
    })
    .await;
    db.shutdown().await;
}

#[tokio::test]
async fn without_a_subscription_the_rpc_is_polled() {
    for refuse in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let chain = chain(3);
        // A server refusing `eth_subscribe`, or nothing listening at all.
        let url = if refuse {
            server(true).await.0
        } else {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", l.local_addr().unwrap());
            drop(l);
            url
        };
        let db = start(&dir, &chain, &url, Duration::from_millis(10)).await;
        until(&db, "the initial sync", |s| s.next_block == 4).await;
        chain.mine(vec![transfer(4)]);
        until(&db, "a polled block", |s| s.next_block == 5).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!db.status().subscribed);
        db.shutdown().await;
    }
}
