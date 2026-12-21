//! Changing the watch list of an existing file: added contracts are back-filled in the
//! background, removed ones are deleted only on request.

use std::path::Path;
use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockSelector, LogFilter};
use chainlite::{Address, B256, ChainLite, Error, U256, address};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const APPROVAL: &str =
    "event Approval(address indexed owner, address indexed spender, uint256 value)";
const A: Address = address!("0x00000000000000000000000000000000000000aa");
const B: Address = address!("0x00000000000000000000000000000000000000bb");
const C: Address = address!("0x00000000000000000000000000000000000000cc");
// Only catches a hang: slow CI runners (Windows) need several times the local time.
const TIMEOUT: Duration = Duration::from_secs(60);

fn user(i: u64) -> Address {
    let mut b = [0u8; 20];
    b[12..].copy_from_slice(&(i + 1).to_be_bytes());
    Address::from(b)
}

fn approval(token: Address, owner: Address, spender: Address, v: u64) -> MockLog {
    let sel = chainlite::primitives::keccak256("Approval(address,address,uint256)");
    MockLog::new(
        token,
        vec![sel, owner.into_word(), spender.into_word()],
        U256::from(v).to_be_bytes::<32>().to_vec(),
    )
}

/// Every block: a transfer of A, B and C; every 4th block also an approval of A.
fn mine(chain: &MockChain, blocks: u64) {
    for _ in 0..blocks {
        let n = chain.head() + 1;
        let mut logs = vec![
            MockLog::erc20_transfer(A, user(n % 7), user(n % 5), U256::from(n)),
            MockLog::erc20_transfer(B, user(n % 3), user(n % 4), U256::from(n * 2)),
            MockLog::erc20_transfer(C, user(1), user(2), U256::from(n * 3)),
        ];
        if n.is_multiple_of(4) {
            logs.push(approval(A, user(n % 7), user(9), n));
        }
        chain.mine(logs);
    }
}

fn open(path: &Path, chain: &MockChain) -> chainlite::Builder {
    ChainLite::open(path)
        .rpc_client(chain.clone())
        .from_block(0)
        .block_range(16, 16)
        .reorg_window(8)
        .poll_interval(Duration::from_millis(5))
}

async fn wait(db: &ChainLite, block: u64) {
    tokio::time::timeout(TIMEOUT, db.wait_for_block(block))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for block {block}: {:?}", db.status()))
        .unwrap();
}

async fn wait_backfilled(db: &ChainLite) {
    tokio::time::timeout(TIMEOUT, db.wait_backfilled())
        .await
        .unwrap_or_else(|_| panic!("back-fill timed out: {:?}", db.stats()))
        .unwrap();
}

/// (block, log_index) of `event` logs of `address` on the chain, blocks `from..`.
fn direct(chain: &MockChain, address: Address, event: &str, from: u64) -> Vec<(u64, u64)> {
    let sel = chainlite::primitives::keccak256(event);
    let filter = LogFilter {
        addresses: vec![address],
        topic0: vec![sel],
        blocks: BlockSelector::Range {
            from,
            to: chain.head(),
        },
    };
    chain
        .logs_direct(&filter)
        .iter()
        .map(|l| (l.block_number, l.log_index))
        .collect()
}

fn stored(db: &ChainLite, name: &str, address: Address) -> Vec<(u64, u64)> {
    db.events(name)
        .contract(address)
        .all()
        .unwrap()
        .iter()
        .map(|e| e.key())
        .collect()
}

const T: &str = "Transfer(address,address,uint256)";
const AP: &str = "Approval(address,address,uint256)";

#[tokio::test]
async fn added_contract_is_backfilled_while_the_sync_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 100);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 100).await;
    db.shutdown().await;

    // Reopen with B added; the chain keeps growing meanwhile.
    mine(&chain, 20);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .watch(B, [TRANSFER])
        .start()
        .await
        .unwrap();
    let st = db.stats().unwrap();
    assert_eq!(st.backfill.len(), 1);
    assert_eq!(st.backfill[0].contracts, vec![B]);
    assert_eq!(st.backfill[0].end_block, 101);

    wait(&db, 120).await;
    wait_backfilled(&db).await;
    mine(&chain, 5);
    wait(&db, 125).await;

    assert_eq!(stored(&db, "Transfer", A), direct(&chain, A, T, 0));
    assert_eq!(stored(&db, "Transfer", B), direct(&chain, B, T, 0));
    assert!(stored(&db, "Transfer", C).is_empty());
    assert!(db.stats().unwrap().backfill.is_empty());
    assert!(!db.status().backfilling);
    db.shutdown().await;
}

#[tokio::test]
async fn new_event_of_a_watched_contract_and_watch_from() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 80);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 80).await;
    db.shutdown().await;

    // Approval of A from the start; C only from block 50.
    let db = open(&path, &chain)
        .watch(A, [TRANSFER, APPROVAL])
        .watch_from(C, [TRANSFER], 50)
        .start()
        .await
        .unwrap();
    wait_backfilled(&db).await;
    assert_eq!(stored(&db, "Transfer", A), direct(&chain, A, T, 0));
    assert_eq!(stored(&db, "Approval", A), direct(&chain, A, AP, 0));
    assert_eq!(stored(&db, "Transfer", C), direct(&chain, C, T, 50));
    // The index of the added event works.
    let spender = db
        .events("Approval")
        .where_eq("spender", user(9))
        .count()
        .unwrap();
    assert_eq!(spender, 20);
    db.shutdown().await;
}

#[tokio::test]
async fn removing_a_watch_needs_consent_and_deletes_its_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 40);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER, APPROVAL])
        .watch(B, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 40).await;
    db.shutdown().await;

    // B left out: refused, nothing touched.
    let res = open(&path, &chain)
        .watch(A, [TRANSFER, APPROVAL])
        .start()
        .await;
    match res {
        Err(Error::Unwatched(names)) => {
            assert_eq!(names.len(), 1);
            assert!(names[0].contains("Transfer"), "{names:?}");
        }
        other => panic!("expected Unwatched, got {:?}", other.map(|_| ())),
    }

    // With consent: B's events go, A's stay, indexes stay consistent.
    let db = open(&path, &chain)
        .watch(A, [TRANSFER, APPROVAL])
        .drop_unwatched()
        .start()
        .await
        .unwrap();
    assert!(stored(&db, "Transfer", B).is_empty());
    assert_eq!(stored(&db, "Transfer", A), direct(&chain, A, T, 0));
    let by_field = db
        .events("Transfer")
        .where_eq("from", user(1))
        .all()
        .unwrap();
    assert!(by_field.iter().all(|e| e.address == A));
    assert!(!by_field.is_empty());
    // Dropping a whole event type.
    db.shutdown().await;
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .drop_unwatched()
        .start()
        .await
        .unwrap();
    assert_eq!(db.events("Approval").count().unwrap_or(0), 0);
    assert_eq!(
        db.stats().unwrap().events as usize,
        direct(&chain, A, T, 0).len()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn changed_signature_is_a_removal_plus_an_addition() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 30);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 30).await;
    db.shutdown().await;

    let renamed = "event Transfer(address indexed src, address indexed dst, uint256 wad)";
    let res = open(&path, &chain).watch(A, [renamed]).start().await;
    assert!(matches!(res, Err(Error::Unwatched(_))));

    let db = open(&path, &chain)
        .watch(A, [renamed])
        .drop_unwatched()
        .start()
        .await
        .unwrap();
    wait_backfilled(&db).await;
    let evs = db.events("Transfer").all().unwrap();
    assert_eq!(
        evs.iter().map(|e| e.key()).collect::<Vec<_>>(),
        direct(&chain, A, T, 0)
    );
    assert!(evs.iter().all(|e| e.address_field("dst").is_some()));
    assert_eq!(
        db.events("Transfer")
            .where_eq("src", user(1))
            .count()
            .unwrap(),
        30 / 7 + 1
    );
    db.shutdown().await;
}

#[tokio::test]
async fn backfill_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 400);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 400).await;
    db.shutdown().await;

    let reopen = || {
        open(&path, &chain)
            .block_range(4, 4)
            .watch(A, [TRANSFER])
            .watch(B, [TRANSFER])
            .start()
    };
    let db = reopen().await.unwrap();
    // Stop in the middle of the back-fill.
    tokio::time::timeout(TIMEOUT, async {
        while db
            .stats()
            .unwrap()
            .backfill
            .first()
            .is_some_and(|b| b.next_block < 100)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    db.shutdown().await;
    let db = reopen().await.unwrap();
    let left = db.stats().unwrap().backfill;
    assert!(left.is_empty() || left[0].next_block >= 100, "{left:?}");
    wait_backfilled(&db).await;
    assert_eq!(stored(&db, "Transfer", B), direct(&chain, B, T, 0));
    db.shutdown().await;
}

#[tokio::test]
async fn reorg_during_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 60);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 60).await;
    db.shutdown().await;

    // B is added, and before its history is loaded, the last 6 blocks are replaced.
    chain.reorg(6);
    mine(&chain, 10);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .watch(B, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, chain.head()).await;
    wait_backfilled(&db).await;
    assert_eq!(stored(&db, "Transfer", A), direct(&chain, A, T, 0));
    assert_eq!(stored(&db, "Transfer", B), direct(&chain, B, T, 0));
    // No event of the replaced blocks survived: every stored hash is canonical.
    let canonical: Vec<(u64, B256)> = chain
        .logs_direct(&LogFilter {
            addresses: vec![A, B],
            topic0: vec![],
            blocks: BlockSelector::Range {
                from: 0,
                to: chain.head(),
            },
        })
        .iter()
        .map(|l| (l.block_number, l.block_hash))
        .collect();
    for e in db.events("Transfer").all().unwrap() {
        assert!(
            canonical.contains(&(e.block_number, e.block_hash)),
            "stale {:?}",
            e.key()
        );
    }
    db.shutdown().await;
}

#[tokio::test]
async fn removing_a_contract_still_being_backfilled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 200);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 200).await;
    db.shutdown().await;

    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .watch(B, [TRANSFER])
        .watch(C, [TRANSFER])
        .start()
        .await
        .unwrap();
    db.shutdown().await; // back-fill of B and C barely started

    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .watch(C, [TRANSFER])
        .drop_unwatched()
        .start()
        .await
        .unwrap();
    let jobs = db.stats().unwrap().backfill;
    assert!(jobs.iter().all(|j| j.contracts == vec![C]), "{jobs:?}");
    wait_backfilled(&db).await;
    assert!(stored(&db, "Transfer", B).is_empty());
    assert_eq!(stored(&db, "Transfer", C), direct(&chain, C, T, 0));
    db.shutdown().await;
}

#[tokio::test]
async fn reorg_while_backfilling() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let chain = MockChain::new(1);
    mine(&chain, 300);
    let db = open(&path, &chain)
        .watch(A, [TRANSFER])
        .start()
        .await
        .unwrap();
    wait(&db, 300).await;
    db.shutdown().await;

    let db = open(&path, &chain)
        .block_range(2, 2)
        .watch(A, [TRANSFER])
        .watch(B, [TRANSFER])
        .start()
        .await
        .unwrap();
    // Replace the top blocks several times while B's history is loading.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        chain.reorg(4);
        mine(&chain, 5);
    }
    wait(&db, chain.head()).await;
    wait_backfilled(&db).await;
    tokio::time::timeout(TIMEOUT, async {
        while db.status().next_block <= chain.head() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stored(&db, "Transfer", A), direct(&chain, A, T, 0));
    assert_eq!(stored(&db, "Transfer", B), direct(&chain, B, T, 0));
    let canonical: Vec<(u64, B256)> = chain
        .logs_direct(&LogFilter {
            addresses: vec![A, B],
            topic0: vec![],
            blocks: BlockSelector::Range {
                from: 0,
                to: chain.head(),
            },
        })
        .iter()
        .map(|l| (l.block_number, l.block_hash))
        .collect();
    for e in db.events("Transfer").all().unwrap() {
        assert!(
            canonical.contains(&(e.block_number, e.block_hash)),
            "stale {:?}",
            e.key()
        );
    }
    db.shutdown().await;
}
