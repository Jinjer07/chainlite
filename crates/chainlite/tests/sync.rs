//! Release-blocking tests from the design doc, run against the in-memory `MockChain`.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockSelector, BlockTag, BoxFuture, LogFilter, Rpc};
use chainlite::{
    Address, BlockHeader, ChainLite, CompactMode, Error, Event, Finality, Notification, RawLog,
    RpcError, Status, U256, address,
};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
const OTHER_TOKEN: Address = address!("0x00000000000000000000000000000000000000bb");
// Only catches a hang: slow CI runners (Windows) need several times the local time.
const TIMEOUT: Duration = Duration::from_secs(60);

fn user(i: u64) -> Address {
    let mut b = [0u8; 20];
    b[12..].copy_from_slice(&(i + 1).to_be_bytes());
    Address::from(b)
}

/// `blocks` blocks; block `n` holds `per_block` transfers from user(n%7) to user(n%5),
/// plus one transfer of an unwatched token.
fn build_chain(blocks: u64, per_block: u64) -> MockChain {
    let chain = MockChain::new(31337);
    for n in 1..=blocks {
        let mut logs: Vec<MockLog> = (0..per_block)
            .map(|k| {
                MockLog::erc20_transfer(TOKEN, user(n % 7), user(n % 5), U256::from(n * 100 + k))
            })
            .collect();
        logs.push(MockLog::erc20_transfer(
            OTHER_TOKEN,
            user(1),
            user(2),
            U256::from(1),
        ));
        chain.mine(logs);
    }
    chain
}

fn builder(path: &Path, chain: &MockChain) -> chainlite::Builder {
    ChainLite::open(path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .reorg_window(8)
}

async fn wait(db: &ChainLite, block: u64) {
    tokio::time::timeout(TIMEOUT, db.wait_for_block(block))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for block {block}: {:?}", db.status()))
        .unwrap();
}

/// What a direct `eth_getLogs` over the whole chain returns, as (block, log_index) keys.
fn direct_keys(chain: &MockChain) -> Vec<(u64, u64)> {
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

fn keys(events: &[Event]) -> Vec<(u64, u64)> {
    events.iter().map(Event::key).collect()
}

#[tokio::test]
async fn backfill_matches_direct_get_logs_and_queries_work() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(300, 3);
    let db = builder(&dir.path().join("a.db"), &chain)
        .block_range(40, 1000)
        .start()
        .await
        .unwrap();
    wait(&db, chain.head()).await;

    let all = db.events("Transfer").all().unwrap();
    assert_eq!(
        keys(&all),
        direct_keys(&chain),
        "result must equal a direct eth_getLogs"
    );
    assert!(
        all.iter().all(|e| e.address == TOKEN),
        "unwatched contract leaked in"
    );

    // Indexed field.
    let to3 = db.events("Transfer").where_eq("to", user(3)).all().unwrap();
    let expected: Vec<_> = all
        .iter()
        .filter(|e| e.address_field("to") == Some(user(3)))
        .cloned()
        .collect();
    assert_eq!(to3, expected);
    assert!(!to3.is_empty());

    // Two conditions + block range + contract + limit + order.
    let q = db
        .events("Transfer")
        .contract(TOKEN)
        .where_eq("to", user(3))
        .where_eq("from", user(3))
        .blocks(100..=200)
        .all()
        .unwrap();
    assert!(q.iter().all(|e| (100..=200).contains(&e.block_number)));
    assert!(q.iter().all(|e| e.address_field("from") == Some(user(3))));
    let newest = db.events("Transfer").newest_first().limit(5).all().unwrap();
    assert_eq!(newest.len(), 5);
    assert_eq!(newest[0].block_number, chain.head());
    assert!(newest.windows(2).all(|w| w[0].key() > w[1].key()));

    // Non-indexed uint field is indexed too.
    let v = db
        .events("Transfer")
        .where_eq("value", U256::from(150 * 100 + 2))
        .all()
        .unwrap();
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].block_number, 150);

    // Errors.
    assert!(matches!(
        db.events("Approval").all(),
        Err(Error::UnknownEvent(_))
    ));
    assert!(matches!(
        db.events("Transfer").where_eq("nope", 1u64).all(),
        Err(Error::UnknownField { .. })
    ));
    assert!(matches!(
        db.events("Transfer").where_eq("to", "garbage").all(),
        Err(Error::InvalidValue(_))
    ));
    db.shutdown().await;
}

#[tokio::test]
async fn restart_mid_sync_has_no_duplicates_or_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.db");
    let chain = build_chain(2000, 2);
    chain.set_latency(Duration::from_millis(1));

    let db = builder(&path, &chain)
        .block_range(25, 25)
        .start()
        .await
        .unwrap();
    wait(&db, 600).await;
    db.shutdown().await;
    let partial = ChainLite::open_readonly(&path).unwrap();
    let stopped_at = partial.status().next_block;
    assert!(
        stopped_at > 600 && stopped_at < 2000,
        "should stop mid-way, stopped at {stopped_at}"
    );
    drop(partial);

    let db = builder(&path, &chain)
        .block_range(25, 25)
        .start()
        .await
        .unwrap();
    assert_eq!(
        db.status().next_block,
        stopped_at,
        "resumes from the cursor"
    );
    wait(&db, chain.head()).await;
    assert_eq!(
        keys(&db.events("Transfer").all().unwrap()),
        direct_keys(&chain)
    );
    db.shutdown().await;
}

#[tokio::test]
async fn reorg_replaces_events_and_notifies_subscribers() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(30, 2);
    let db = builder(&dir.path().join("g.db"), &chain)
        .start()
        .await
        .unwrap();
    wait(&db, 30).await;
    let mut sub = db.subscribe("Transfer");
    let before = db.events("Transfer").blocks(26..).all().unwrap();
    assert_eq!(before.len(), 10);

    // Replace blocks 26..=30 with 7 new blocks carrying different transfers.
    chain.reorg(5);
    for n in 26..=32u64 {
        chain.mine(vec![MockLog::erc20_transfer(
            TOKEN,
            user(100),
            user(200 + n),
            U256::from(n),
        )]);
    }
    wait(&db, 32).await;

    let after = db.events("Transfer").blocks(26..).all().unwrap();
    assert_eq!(after.len(), 7);
    assert!(
        after
            .iter()
            .all(|e| e.address_field("from") == Some(user(100)))
    );
    assert_eq!(
        keys(&db.events("Transfer").all().unwrap()),
        direct_keys(&chain)
    );
    assert!(
        db.events("Transfer")
            .where_eq("to", user(28 % 5))
            .blocks(26..)
            .all()
            .unwrap()
            .is_empty()
    );

    let mut reverted = Vec::new();
    let mut new = Vec::new();
    while let Some(n) = sub.try_next() {
        match n {
            Notification::Reverted(e) => reverted.push(e),
            Notification::New(e) => new.push(e),
        }
    }
    reverted.sort_by_key(Event::key);
    assert_eq!(keys(&reverted), keys(&before));
    assert_eq!(keys(&new), keys(&after));
    db.shutdown().await;
}

#[tokio::test]
async fn reorg_to_a_shorter_chain_is_detected() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(20, 1);
    let db = builder(&dir.path().join("s.db"), &chain)
        .start()
        .await
        .unwrap();
    wait(&db, 20).await;

    chain.reorg(4); // head is now 16
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(9),
        user(9),
        U256::from(9),
    )]); // new 17
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if keys(&db.events("Transfer").all().unwrap()) == direct_keys(&chain) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("database never converged to the shorter chain");
    db.shutdown().await;
}

#[tokio::test]
async fn flaky_rpc_with_limits_still_completes() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(500, 2);
    chain.set_fail_every(Some(3));
    chain.set_max_range(Some(30));
    chain.set_max_logs(Some(40));
    let db = builder(&dir.path().join("f.db"), &chain)
        .block_range(1000, 5000)
        .start()
        .await
        .unwrap();
    // Slow on purpose: every third call fails and is retried after a pause (~100 pauses),
    // and each small batch is a durable commit. Allow for a slow disk.
    tokio::time::timeout(4 * TIMEOUT, db.wait_for_block(chain.head()))
        .await
        .unwrap_or_else(|_| panic!("sync stalled: {:?}", db.status()))
        .unwrap();
    assert_eq!(
        keys(&db.events("Transfer").all().unwrap()),
        direct_keys(&chain)
    );
    db.shutdown().await;
}

#[tokio::test]
async fn confirmations_and_status() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(100, 1);
    chain.set_finalized_depth(Some(50));
    let db = builder(&dir.path().join("c.db"), &chain)
        .finality(Finality::Confirmations(10))
        .start()
        .await
        .unwrap();
    let st = tokio::time::timeout(TIMEOUT, db.wait_synced())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(st.next_block, 91);
    let all = db.events("Transfer").all().unwrap();
    assert_eq!(all.last().unwrap().block_number, 90);
    assert_eq!(all[0].status, Status::Finalized);
    assert_eq!(
        all.last().unwrap().status,
        Status::Pending { confirmations: 10 }
    );
    db.shutdown().await;
}

#[tokio::test]
async fn finalized_mode_and_readonly_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("z.db");
    let chain = build_chain(120, 1);
    let db = builder(&path, &chain)
        .finality(Finality::Finalized)
        .start()
        .await
        .unwrap();
    let st = tokio::time::timeout(TIMEOUT, db.wait_synced())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(st.next_block, 120 - 32 + 1);
    let n = db.events("Transfer").count().unwrap();
    db.shutdown().await;

    let ro = ChainLite::open_readonly(&path).unwrap();
    assert_eq!(ro.events("Transfer").count().unwrap(), n);
    assert_eq!(ro.stats().unwrap().events as usize, n);
    assert!(matches!(ro.wait_for_block(1000).await, Err(Error::Stopped)));
}

#[tokio::test]
async fn reopening_without_a_watched_contract_or_on_another_chain_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db");
    let chain = build_chain(5, 1);
    builder(&path, &chain)
        .start()
        .await
        .unwrap()
        .shutdown()
        .await;

    // Leaving out a watched contract is refused unless `drop_unwatched` is called.
    let other = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(OTHER_TOKEN, [TRANSFER])
        .start()
        .await;
    assert!(matches!(other, Err(Error::Unwatched(_))));

    let wrong_chain = MockChain::new(1);
    let res = builder(&path, &wrong_chain).start().await;
    assert!(matches!(
        res,
        Err(Error::ChainMismatch {
            stored: 31337,
            rpc: 1
        })
    ));

    // Same events written differently are the same config.
    let short = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(
            TOKEN,
            ["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .start()
        .await;
    assert!(short.is_ok());
}

#[tokio::test]
async fn short_signature_without_names() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(10, 1);
    let db = ChainLite::open(dir.path().join("n.db"))
        .rpc_client(chain.clone())
        .watch(TOKEN, ["Transfer(address,address,uint256)"])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    wait(&db, 10).await;
    let hits = db
        .events("Transfer")
        .where_eq("arg1", user(3))
        .all()
        .unwrap();
    assert_eq!(hits.len(), 2); // blocks 3 and 8
    db.shutdown().await;
}

#[tokio::test]
async fn subscription_streams_new_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(3, 1);
    let db = builder(&dir.path().join("w.db"), &chain)
        .start()
        .await
        .unwrap();
    wait(&db, 3).await;
    let mut sub = db.subscribe("Transfer");
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(1),
        user(2),
        U256::from(77),
    )]);
    let n = tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .unwrap()
        .unwrap();
    match n {
        Notification::New(ev) => {
            assert_eq!(ev.block_number, 4);
            assert_eq!(ev.uint("value"), Some(U256::from(77)));
            assert!(ev.to_string().starts_with("Transfer@4:0"));
        }
        other => panic!("unexpected {other:?}"),
    }
    db.shutdown().await;
}

#[tokio::test]
async fn non_indexed_fields_and_mixed_topic_counts() {
    use chainlite::primitives::keccak256;
    let dir = tempfile::tempdir().unwrap();
    let chain = MockChain::new(5);
    let nft = address!("0x00000000000000000000000000000000000000cc");
    let sel = keccak256("Transfer(address,address,uint256)");
    for n in 1..=20u64 {
        // ERC-20: value in data. ERC-721: tokenId as a 4th topic. Same selector.
        let erc721 = MockLog::new(
            nft,
            vec![
                sel,
                user(1).into_word(),
                user(n).into_word(),
                U256::from(n % 4).into(),
            ],
            Vec::<u8>::new(),
        );
        chain.mine(vec![
            MockLog::erc20_transfer(TOKEN, user(2), user(n), U256::from(n % 4)),
            erc721,
        ]);
    }
    let db = ChainLite::open(dir.path().join("x.db"))
        .rpc_client(chain.clone())
        .watch(TOKEN, ["Transfer(address,address,uint256)"])
        .watch(nft, ["Transfer(address,address,uint256)"])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    wait(&db, 20).await;

    // arg2 is a topic for the NFT and data for the token: both must be found.
    let hits = db.events("Transfer").where_eq("arg2", 3u64).all().unwrap();
    assert_eq!(hits.len(), 10, "5 blocks x (ERC-20 + ERC-721)");
    assert_eq!(hits.iter().filter(|e| e.address == nft).count(), 5);
    // Indexed field + non-indexed field together.
    let both = db
        .events("Transfer")
        .where_eq("arg1", user(7))
        .where_eq("arg2", 3u64)
        .all()
        .unwrap();
    assert_eq!(both.len(), 2);
    let nft_only = db
        .events("Transfer")
        .contract(nft)
        .where_eq("arg2", 0u64)
        .count()
        .unwrap();
    assert_eq!(nft_only, 5);
    db.shutdown().await;
}

#[tokio::test]
async fn compact_shrinks_file_and_keeps_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.db");
    let chain = MockChain::new(1);
    for n in 1..=300u64 {
        chain.mine(
            (0..20)
                .map(|k| MockLog::erc20_transfer(TOKEN, user(k), user(n), U256::from(n * k)))
                .collect(),
        );
    }
    // Deep reorgs leave freed pages behind.
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .reorg_window(4)
        .block_range(16, 16)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    wait(&db, 300).await;
    for _ in 0..3 {
        chain.reorg(20);
        for n in 0..20u64 {
            chain.mine(vec![MockLog::erc20_transfer(
                TOKEN,
                user(n),
                user(1),
                U256::from(n),
            )]);
        }
        wait(&db, 300).await;
    }
    let count = db.events("Transfer").count().unwrap();
    let to_7 = db.events("Transfer").where_eq("to", user(7)).all().unwrap();

    // Open: refused.
    assert!(matches!(
        ChainLite::compact(&path, CompactMode::Full),
        Err(Error::InUse)
    ));
    db.shutdown().await;

    let balanced = ChainLite::compact(&path, CompactMode::Balanced).unwrap();
    let full = ChainLite::compact(&path, CompactMode::Full).unwrap();
    assert!(
        balanced.bytes_after <= balanced.bytes_before,
        "{balanced:?}"
    );
    assert!(
        full.bytes_after < balanced.bytes_before,
        "{balanced:?} {full:?}"
    );
    assert!(full.bytes_after <= std::fs::metadata(&path).unwrap().len());

    // Data intact, and syncing continues after compaction.
    let ro = ChainLite::open_readonly(&path).unwrap();
    assert_eq!(ro.events("Transfer").count().unwrap(), count);
    assert_eq!(
        ro.events("Transfer").where_eq("to", user(7)).all().unwrap(),
        to_7
    );
    drop(ro);
    chain.mine(vec![MockLog::erc20_transfer(
        TOKEN,
        user(1),
        user(7),
        U256::from(1),
    )]);
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    wait(&db, 301).await;
    assert_eq!(
        db.events("Transfer")
            .where_eq("to", user(7))
            .count()
            .unwrap(),
        to_7.len() + 1
    );
    db.shutdown().await;
}

#[test]
fn compact_rejects_missing_and_foreign_files() {
    let dir = tempfile::tempdir().unwrap();
    assert!(ChainLite::compact(dir.path().join("none.db"), CompactMode::Full).is_err());
    assert!(
        !dir.path().join("none.db").exists(),
        "must not create the file"
    );
    let junk = dir.path().join("junk.db");
    std::fs::write(&junk, b"not a database").unwrap();
    assert!(ChainLite::compact(&junk, CompactMode::Full).is_err());
}

/// Mines blocks (with occasional reorgs) while compaction and queries run against the open,
/// syncing database; at the end the file must equal the chain exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_compaction_while_syncing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.db");
    let chain = MockChain::new(1);
    let mine = |chain: &MockChain, n: u64| {
        chain.mine(
            (0..10)
                .map(|k| {
                    MockLog::erc20_transfer(TOKEN, user(k), user(n % 50), U256::from(n * 10 + k))
                })
                .collect(),
        )
    };
    for n in 1..=200 {
        mine(&chain, n);
    }
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .reorg_window(8)
        .block_range(16, 16)
        .poll_interval(Duration::from_millis(2))
        .compact_every(Duration::from_millis(40), CompactMode::Full)
        .start()
        .await
        .unwrap();

    let miner = {
        let chain = chain.clone();
        tokio::spawn(async move {
            for n in 201..=400u64 {
                if n % 50 == 0 {
                    chain.reorg(3);
                }
                mine(&chain, n);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    let reports = {
        let db = db.clone();
        tokio::spawn(async move {
            let mut out = Vec::new();
            for _ in 0..10 {
                out.push(db.compact_now(CompactMode::Balanced).await.unwrap());
                // Queries keep working between and around compactions.
                db.events("Transfer").where_eq("to", user(7)).all().unwrap();
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            out
        })
    };
    miner.await.unwrap();
    let reports = reports.await.unwrap();
    let head = chain.head();
    wait(&db, head).await;

    assert_eq!(keys(&db.all_events().all().unwrap()), direct_keys(&chain));
    assert!(
        reports.iter().all(|r| r.bytes_after <= r.bytes_before),
        "{reports:?}"
    );
    let status = db.status();
    assert!(status.last_error.is_none(), "{status:?}");

    // shutdown waits for a running compaction, so the file is free right after.
    db.shutdown().await;
    ChainLite::compact(&path, CompactMode::Full).unwrap();
}

/// A node that refuses `eth_getLogs` by block hash (as some public ones do) and, asked by
/// number, has no logs yet for blocks above `processed`.
struct ByNumberOnly {
    chain: MockChain,
    by_hash: Arc<AtomicU64>,
    processed: Arc<AtomicU64>,
}

impl Rpc for ByNumberOnly {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.chain_id()
    }
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.block_number()
    }
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        Box::pin(async move {
            // Fresh blocks, as on a live network.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            Ok(self.chain.header(tag).await?.map(|h| {
                BlockHeader::new(h.number, h.hash, h.parent_hash, now)
                    .with_receipts(h.receipts_root, h.logs_bloom)
            }))
        })
    }
    fn logs<'a>(&'a self, f: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            if let BlockSelector::Hash(_) = f.blocks {
                self.by_hash.fetch_add(1, Ordering::Relaxed);
                return Err(RpcError::Server {
                    code: -32602,
                    message: "archive requests require a token".into(),
                });
            }
            let mut logs = self.chain.logs(f).await?;
            logs.retain(|l| l.block_number <= self.processed.load(Ordering::Relaxed));
            Ok(logs)
        })
    }
}

#[tokio::test]
async fn follows_a_node_that_refuses_logs_by_hash() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let chain = build_chain(10, 2);
    let by_hash = Arc::new(AtomicU64::new(0));
    let processed = Arc::new(AtomicU64::new(u64::MAX));
    let db = builder(&path, &chain)
        .rpc_client(ByNumberOnly {
            chain: chain.clone(),
            by_hash: Arc::clone(&by_hash),
            processed: Arc::clone(&processed),
        })
        .start()
        .await
        .unwrap();
    wait(&db, 10).await;
    let transfer = |n: u64| MockLog::erc20_transfer(TOKEN, user(1), user(2), U256::from(n));
    for n in 11..=30 {
        chain.mine(vec![transfer(n)]);
        wait(&db, n).await;
    }
    // It stopped trying by hash.
    let tried = by_hash.load(Ordering::Relaxed);
    assert!(tried > 0);
    chain.mine(vec![transfer(31)]);
    wait(&db, 31).await;
    assert_eq!(by_hash.load(Ordering::Relaxed), tried);

    // Reorganisations are still noticed.
    chain.reorg(3);
    for n in 70..75 {
        chain.mine(vec![transfer(n)]); // one block further than before
    }
    wait(&db, chain.head()).await;
    let stored = db.events("Transfer").all().unwrap();
    assert_eq!(keys(&stored), direct_keys(&chain));

    // The node announces a block before it has its logs: wait instead of storing none.
    processed.store(chain.head(), Ordering::Relaxed);
    let new = chain.mine(vec![transfer(99)]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(db.status().next_block, new);
    processed.store(u64::MAX, Ordering::Relaxed);
    wait(&db, new).await;
    let stored = db.events("Transfer").all().unwrap();
    assert_eq!(keys(&stored), direct_keys(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn reaches_the_head_of_a_fast_chain() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(200, 1);
    // Several requests per step: more blocks appear during a step than one block takes.
    chain.set_latency(Duration::from_millis(20));
    let miner = tokio::spawn({
        let chain = chain.clone();
        async move {
            loop {
                tokio::time::sleep(Duration::from_millis(25)).await;
                chain.mine(vec![MockLog::erc20_transfer(
                    TOKEN,
                    user(1),
                    user(2),
                    U256::from(1),
                )]);
            }
        }
    });
    let db = builder(&dir.path().join("t.db"), &chain)
        .reorg_window(64)
        .start()
        .await
        .unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while !db.status().synced {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the sync never catches up");
    miner.abort();
    wait(&db, chain.head()).await;
    let stored = db.events("Transfer").all().unwrap();
    assert_eq!(keys(&stored), direct_keys(&chain));
    db.shutdown().await;
}

#[tokio::test]
async fn resume_keeps_what_the_file_holds() {
    use chainlite::Aggregate;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let chain = build_chain(50, 2);
    let db = builder(&path, &chain)
        .aggregate(Aggregate::count("n", "Transfer"))
        .aggregate(Aggregate::count("m", "Transfer"))
        .start()
        .await
        .unwrap();
    wait(&db, chain.head()).await;
    let (watched, events) = (db.watched(), db.stats().unwrap().events);
    assert!(!watched.is_empty() && events > 0);
    db.shutdown().await;

    chain.mine(vec![]);
    let open = || ChainLite::open(&path).rpc_client(chain.clone()).resume();
    let db = open()
        .aggregate(Aggregate::count("m", "Transfer").by("from"))
        .aggregate(Aggregate::balances("Transfer"))
        .start()
        .await
        .unwrap();
    wait(&db, chain.head()).await;
    assert_eq!(db.watched(), watched);
    assert_eq!(db.stats().unwrap().events, events);
    let mut names: Vec<String> = db.aggregates().iter().map(|a| a.name().into()).collect();
    names.sort();
    assert_eq!(names, ["balances", "m", "n"]);
    assert!(db.aggregate("m").key_type().is_some());
    // Open here: another handle is refused with a clear error.
    assert!(matches!(ChainLite::open_readonly(&path), Err(Error::InUse)));
    db.shutdown().await;

    // Nothing to resume: as without `resume`, and nothing is created.
    let missing = dir.path().join("missing.db");
    let b = ChainLite::open(&missing).rpc_client(chain.clone()).resume();
    assert!(matches!(b.start().await, Err(Error::Config(_))));
    assert!(ChainLite::open_readonly(&missing).is_err());
    assert!(!missing.exists());
}

#[tokio::test]
async fn involving_finds_every_event_of_a_wallet_once() {
    let dir = tempfile::tempdir().unwrap();
    // `from` is not indexed: found by reading the events.
    const SENT: &str = "event Sent(address from, address indexed to)";
    let chain = build_chain(100, 3);
    let sel = alloy_primitives::keccak256("Sent(address,address)");
    for n in 0..40 {
        let topics = vec![sel, user(n % 3).into_word()];
        chain.mine(vec![MockLog::new(
            OTHER_TOKEN,
            topics,
            user(n % 4).into_word().to_vec(),
        )]);
    }
    let db = builder(&dir.path().join("t.db"), &chain)
        .watch(OTHER_TOKEN, [SENT])
        .start()
        .await
        .unwrap();
    wait(&db, chain.head()).await;

    let all = db.all_events().all().unwrap();
    for w in (0..8).map(user) {
        let is = |ev: &Event, f: &str| ev.address_field(f) == Some(w);
        let expected: Vec<Event> = all
            .iter()
            .filter(|ev| is(ev, "from") || is(ev, "to"))
            .cloned()
            .collect();
        let q = || db.all_events().involving(w);
        assert_eq!(q().all().unwrap(), expected);
        assert_eq!(q().count().unwrap(), expected.len());
        let newest: Vec<Event> = expected.iter().rev().take(7).cloned().collect();
        assert_eq!(q().newest_first().limit(7).all().unwrap(), newest);
        assert_eq!(q().limit(7).count().unwrap(), expected.len().min(7));
        for name in ["Transfer", "Sent"] {
            let n = expected.iter().filter(|e| e.name == name).count();
            assert_eq!(db.events(name).involving(w).count().unwrap(), n);
        }
        // Together with other conditions.
        let to = expected.iter().filter(|e| is(e, "to")).count();
        assert_eq!(q().where_eq("to", w).count().unwrap(), to);
    }
    // The chain has transfers to oneself, which match twice.
    let me = db.events("Transfer").where_eq("from", user(1));
    assert!(me.where_eq("to", user(1)).count().unwrap() > 0);
    db.shutdown().await;
}

#[tokio::test]
async fn from_time_starts_at_the_first_block_not_older() {
    let dir = tempfile::tempdir().unwrap();
    let chain = build_chain(300, 1);
    let time = |block: u64| 1_700_000_000 + block * 12;
    for (i, (t, start)) in [
        (0, 0),
        (time(0), 0),
        (time(20), 20),
        (time(20) + 1, 21),
        (time(236), 236),
        (time(236) + 1, 237),
        (time(299) + 1, 300),
        (time(300) + 1, 301),
    ]
    .into_iter()
    .enumerate()
    {
        let db = builder(&dir.path().join(format!("{i}.db")), &chain)
            .from_time(t)
            .start()
            .await
            .unwrap();
        tokio::time::timeout(TIMEOUT, db.wait_synced())
            .await
            .unwrap()
            .unwrap();
        let first = db.all_events().first().unwrap().map(|e| e.block_number);
        assert_eq!(first, (start <= 300).then_some(start.max(1)), "{t}");
        assert_eq!(db.stats().unwrap().next_block, 301);
        db.shutdown().await;
    }
}

/// Several nodes behind one URL. Asked for logs by number, the one answering lags behind by
/// `lag` blocks without saying so, or is on a fork of its own.
struct Unreliable {
    chain: MockChain,
    lag: u64,
    forked: bool,
    by_hash: Arc<AtomicU64>,
    by_number: Arc<AtomicU64>,
}

impl Rpc for Unreliable {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.chain_id()
    }
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.chain.block_number()
    }
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        Box::pin(async move {
            // Fresh blocks, as on a live network.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            Ok(self.chain.header(tag).await?.map(|h| {
                BlockHeader::new(h.number, h.hash, h.parent_hash, now)
                    .with_receipts(h.receipts_root, h.logs_bloom)
            }))
        })
    }
    fn logs<'a>(&'a self, f: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let mut logs = self.chain.logs(f).await?;
            if let BlockSelector::Hash(_) = f.blocks {
                self.by_hash.fetch_add(1, Ordering::Relaxed);
                return Ok(logs);
            }
            self.by_number.fetch_add(1, Ordering::Relaxed);
            let has = self.chain.head().saturating_sub(self.lag);
            logs.retain(|l| l.block_number <= has);
            if self.forked {
                for l in &mut logs {
                    l.block_hash = alloy_primitives::keccak256(l.block_hash);
                }
            }
            Ok(logs)
        })
    }
}

#[tokio::test]
async fn blocks_near_the_head_share_a_request_but_lose_nothing() {
    // (blocks the node lags behind, on another fork, every n-th block has events)
    for (lag, forked, every) in [
        (0, false, 1),
        (0, false, 5),
        (3, false, 1),
        (7, false, 5),
        (100, false, 1),
        (0, true, 1),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let chain = MockChain::new(31337);
        for n in 1..=60u64 {
            let log = MockLog::erc20_transfer(TOKEN, user(1), user(2), U256::from(n));
            chain.mine(if n % every == 0 { vec![log; 2] } else { vec![] });
        }
        let (by_hash, by_number) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let db = builder(&dir.path().join("t.db"), &chain)
            .rpc_client(Unreliable {
                chain: chain.clone(),
                lag,
                forked,
                by_hash: Arc::clone(&by_hash),
                by_number: Arc::clone(&by_number),
            })
            // All blocks are near the head.
            .reorg_window(100)
            .start()
            .await
            .unwrap();
        wait(&db, 60).await;
        let case = format!("lag {lag}, forked {forked}, every {every}");
        let stored = db.events("Transfer").all().unwrap();
        assert_eq!(keys(&stored), direct_keys(&chain), "{case}");
        let requests = (
            by_hash.load(Ordering::Relaxed),
            by_number.load(Ordering::Relaxed),
        );
        if lag == 0 && !forked {
            // 61 blocks, 16 at a time; only those after the last events are asked for again.
            assert!(requests.0 <= 4 * (every - 1), "{case}: {requests:?}");
            assert_eq!(requests.1, 4, "{case}");
        } else {
            assert!(requests.0 >= lag.clamp(1, 60), "{case}: {requests:?}");
        }

        // The same after a reorg.
        chain.reorg(5);
        for n in 0..8u64 {
            let log = MockLog::erc20_transfer(TOKEN, user(3), user(4), U256::from(n));
            chain.mine(vec![log]);
        }
        wait(&db, chain.head()).await;
        let stored = db.events("Transfer").all().unwrap();
        assert_eq!(keys(&stored), direct_keys(&chain), "{case}, after a reorg");
        db.shutdown().await;
    }
}
