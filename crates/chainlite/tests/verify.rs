//! Release-blocking tests of the `verify` feature: a tampered log is rejected.
#![cfg(feature = "verify")]

use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockSelector, BlockTag, BoxFuture, LogFilter, Rpc};
use chainlite::{
    Address, B256, BlockHeader, BlockReceipt, Bytes, ChainLite, RawLog, RpcError, U256, address,
};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
const OTHER: Address = address!("0x00000000000000000000000000000000000000bb");
// Only catches a hang: slow CI runners (Windows) need several times the local time.
const TIMEOUT: Duration = Duration::from_secs(60);

fn user(i: u64) -> Address {
    let mut b = [0u8; 20];
    b[12..].copy_from_slice(&(i + 1).to_be_bytes());
    Address::from(b)
}

/// Blocks 1..=`blocks`: every 3rd block empty, others hold an unwatched transfer first and
/// then two watched ones, so watched logs do not start at index 0.
fn build_chain(blocks: u64) -> MockChain {
    let chain = MockChain::new(1);
    for n in 1..=blocks {
        if n % 3 == 0 {
            chain.mine(vec![]);
            continue;
        }
        chain.mine(vec![
            MockLog::erc20_transfer(OTHER, user(1), user(2), U256::from(n)),
            MockLog::erc20_transfer(TOKEN, user(n % 7), user(n % 5), U256::from(n)),
            MockLog::erc20_transfer(TOKEN, user(n % 5), user(n % 7), U256::from(n * 2)),
        ]);
    }
    chain
}

async fn start(path: &std::path::Path, chain: &MockChain) -> ChainLite {
    ChainLite::open(path)
        .rpc_client(chain.clone())
        .verify_with(chain.clone()) // headers are never tampered with: an honest source
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .block_range(8, 8)
        .reorg_window(4)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap()
}

async fn wait(db: &ChainLite, block: u64) {
    tokio::time::timeout(TIMEOUT, db.wait_for_block(block))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for block {block}: {:?}", db.status()))
        .unwrap();
}

/// Waits until the sync reports a verification error, and returns it.
async fn wait_rejected(db: &ChainLite) -> String {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Some(e) = db.status().last_error
                && e.contains("verification failed")
            {
                return e;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no verification error: {:?}", db.status()))
}

fn direct(chain: &MockChain) -> Vec<(u64, u64)> {
    let filter = LogFilter {
        addresses: vec![TOKEN],
        topic0: vec![],
        blocks: BlockSelector::Range {
            from: 0,
            to: chain.head(),
        },
    };
    chain
        .logs_direct(&filter)
        .iter()
        .map(|l| (l.block_number, l.log_index))
        .collect()
}

fn keys(db: &ChainLite) -> Vec<(u64, u64)> {
    db.events("Transfer")
        .all()
        .unwrap()
        .iter()
        .map(|e| e.key())
        .collect()
}

#[tokio::test]
async fn verified_sync_matches_the_chain() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(60);
    let db = start(&dir.path().join("v.db"), &chain).await;
    wait(&db, 60).await;
    assert_eq!(keys(&db), direct(&chain));
    assert_eq!(db.stats().unwrap().verified_from, Some(0));
    assert!(db.status().last_error.is_none());

    // Following the head, block by block, is verified too.
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(1),
        user(9),
        U256::from(1),
    )]);
    wait(&db, 61).await;
    assert_eq!(keys(&db), direct(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn tampered_log_is_rejected_in_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(60);
    // Block 20, log 1: the first watched transfer; the RPC changes its amount.
    chain.tamper(
        20,
        1,
        Some(Bytes::from(U256::from(1_000_000u64).to_be_bytes::<32>())),
    );
    let db = start(&dir.path().join("v.db"), &chain).await;

    let err = wait_rejected(&db).await;
    assert!(err.contains("block 20"), "{err}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(db.status().next_block <= 20, "{:?}", db.status());
    assert!(
        db.events("Transfer").blocks(20..).count().unwrap() == 0,
        "nothing of the tampered block may be stored"
    );

    // The RPC stops lying: the sync goes on and the result is exact.
    chain.untamper();
    wait(&db, 60).await;
    assert_eq!(keys(&db), direct(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn hidden_log_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(30);
    chain.tamper(11, 2, None); // the RPC omits a watched log, in logs and in receipts
    let db = start(&dir.path().join("v.db"), &chain).await;
    let err = wait_rejected(&db).await;
    assert!(
        err.contains("block 11") && err.contains("receipts root"),
        "{err}"
    );
    chain.untamper();
    wait(&db, 30).await;
    assert_eq!(keys(&db), direct(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn hidden_log_in_an_otherwise_empty_block_is_caught_by_the_bloom() {
    let dir = tempfile::tempdir().unwrap();
    let chain = MockChain::new(1);
    chain.mine_empty(5);
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(1),
        user(2),
        U256::from(7),
    )]);
    chain.mine_empty(5);
    // The only watched log of block 6 disappears: getLogs returns nothing for it, but the
    // trusted bloom says it may contain one, so receipts are checked.
    chain.tamper(6, 0, None);
    let db = start(&dir.path().join("v.db"), &chain).await;
    let err = wait_rejected(&db).await;
    assert!(err.contains("block 6"), "{err}");
    chain.untamper();
    wait(&db, 11).await;
    assert_eq!(keys(&db), vec![(6, 0)]);
    db.shutdown().await;
}

#[tokio::test]
async fn tampered_log_is_rejected_at_the_head() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(20);
    let db = start(&dir.path().join("v.db"), &chain).await;
    wait(&db, 20).await;
    chain.tamper(
        21,
        0,
        Some(Bytes::from(U256::from(5u64).to_be_bytes::<32>())),
    );
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(1),
        user(2),
        U256::from(1),
    )]);
    let err = wait_rejected(&db).await;
    assert!(err.contains("block 21"), "{err}");
    assert_eq!(db.events("Transfer").blocks(21..).count().unwrap(), 0);
    chain.untamper();
    wait(&db, 21).await;
    assert_eq!(keys(&db), direct(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn reorg_with_verification() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(30);
    let db = start(&dir.path().join("v.db"), &chain).await;
    wait(&db, 30).await;
    chain.reorg(3);
    for n in 0..4 {
        chain.mine(vec![MockLog::erc20_transfer(
            TOKEN,
            user(n),
            user(3),
            U256::from(n),
        )]);
    }
    wait(&db, chain.head()).await;
    assert_eq!(keys(&db), direct(&chain));
    assert!(db.status().last_error.is_none());
    db.shutdown().await;
}

#[tokio::test]
async fn reopening_without_verification_clears_the_mark() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v.db");
    let chain = build_chain(10);
    let db = start(&path, &chain).await;
    wait(&db, 10).await;
    db.shutdown().await;
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    assert_eq!(db.stats().unwrap().verified_from, None);
    db.shutdown().await;
    // Verifying again starts from where the sync is, not from the beginning.
    let db = start(&path, &chain).await;
    assert_eq!(db.stats().unwrap().verified_from, Some(11));
    db.shutdown().await;
}

#[tokio::test]
async fn backfill_of_an_added_contract_is_verified() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v.db");
    let chain = build_chain(40);
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .verify_with(chain.clone())
        .watch(OTHER, [TRANSFER])
        .from_block(0)
        .block_range(8, 8)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    wait(&db, 40).await;
    db.shutdown().await;

    // TOKEN is added; its history comes from a lying RPC at block 10.
    chain.tamper(
        10,
        2,
        Some(Bytes::from(U256::from(9u64).to_be_bytes::<32>())),
    );
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .verify_with(chain.clone())
        .watch(OTHER, [TRANSFER])
        .watch(TOKEN, [TRANSFER])
        .block_range(8, 8)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    let err = wait_rejected(&db).await;
    assert!(err.contains("block 10"), "{err}");
    let job = db.stats().unwrap().backfill;
    assert!(job[0].next_block <= 10, "{job:?}");
    assert_eq!(
        db.events("Transfer")
            .contract(TOKEN)
            .blocks(10..)
            .count()
            .unwrap(),
        0
    );

    chain.untamper();
    tokio::time::timeout(TIMEOUT, db.wait_backfilled())
        .await
        .unwrap()
        .unwrap();
    let token: Vec<(u64, u64)> = db
        .events("Transfer")
        .contract(TOKEN)
        .all()
        .unwrap()
        .iter()
        .map(|e| e.key())
        .collect();
    assert_eq!(token, direct(&chain));
    db.shutdown().await;
}

/// Sends block times with its logs, `off` seconds wrong.
struct Clock {
    chain: MockChain,
    off: u64,
}

impl Rpc for Clock {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.chain_id()
    }
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.block_number()
    }
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        self.chain.header(tag)
    }
    fn logs<'a>(&'a self, f: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let mut logs = self.chain.logs(f).await?;
            for l in &mut logs {
                let h = self.chain.header(BlockTag::Number(l.block_number)).await?;
                l.block_timestamp = h.map(|h| h.timestamp + self.off);
            }
            Ok(logs)
        })
    }
    fn receipts(&self, hash: B256) -> BoxFuture<'_, Result<Option<Vec<BlockReceipt>>, RpcError>> {
        self.chain.receipts(hash)
    }
}

#[tokio::test]
async fn wrong_block_time_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(30);
    for (off, name) in [(0, "right.db"), (3600, "wrong.db")] {
        let db = ChainLite::open(dir.path().join(name))
            .rpc_client(Clock {
                chain: chain.clone(),
                off,
            })
            .verify_with(chain.clone())
            .watch(TOKEN, [TRANSFER])
            .from_block(0)
            .reorg_window(4)
            .poll_interval(Duration::from_millis(5))
            .start()
            .await
            .unwrap();
        if off == 0 {
            wait(&db, 30).await;
        } else {
            let e = wait_rejected(&db).await;
            assert!(e.contains("block time"), "{e}");
            assert_eq!(db.events("Transfer").count().unwrap(), 0);
        }
        db.shutdown().await;
    }
}
