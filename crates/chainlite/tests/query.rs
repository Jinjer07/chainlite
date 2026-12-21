//! The query engine: every combination of filters equals a plain filter over all events.

use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::{Address, ChainLite, CompactMode, Error, Event, U256, address};

const A: Address = address!("0x00000000000000000000000000000000000000aa");
const B: Address = address!("0x00000000000000000000000000000000000000bb");
const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const APPROVAL: &str =
    "event Approval(address indexed owner, address indexed spender, uint256 value)";
const TIMEOUT: Duration = Duration::from_secs(60);

fn user(i: u64) -> Address {
    let mut b = [0u8; 20];
    b[12..].copy_from_slice(&(i + 1).to_be_bytes());
    Address::from(b)
}

/// 60 blocks; `Transfer` on two contracts, `Approval` on one; some blocks are empty.
async fn database(path: &std::path::Path) -> ChainLite {
    let chain = MockChain::new(1);
    for n in 1..=60u64 {
        let mut logs = Vec::new();
        for k in 0..n % 5 {
            let token = if (n + k) % 3 == 0 { B } else { A };
            let mut log =
                MockLog::erc20_transfer(token, user(n % 4), user((n * k) % 3), U256::from(k));
            if k == 2 {
                log.address = A;
                log.topics[0] =
                    chainlite::primitives::keccak256("Approval(address,address,uint256)");
            }
            logs.push(log);
        }
        chain.mine(logs);
    }
    let db = ChainLite::open(path)
        .rpc_client(chain)
        .watch(A, [TRANSFER, APPROVAL])
        .watch(B, [TRANSFER])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .start()
        .await
        .unwrap();
    tokio::time::timeout(TIMEOUT, db.wait_for_block(60))
        .await
        .unwrap()
        .unwrap();
    db
}

#[tokio::test]
async fn every_combination_matches_a_plain_filter() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir.path().join("q.db")).await;
    let all = db.all_events().all().unwrap();
    assert!(all.len() > 100);
    assert!(all.windows(2).all(|w| w[0].key() < w[1].key()));

    let users = [None, Some(user(0)), Some(user(1)), Some(user(77))];
    let mut checked = 0;
    for name in [None, Some("Transfer"), Some("Approval")] {
        let (f1, f2) = if name == Some("Approval") {
            ("owner", "spender")
        } else {
            ("from", "to")
        };
        for contract in [None, Some(A), Some(B), Some(user(9))] {
            for (lo, hi) in [(0, u64::MAX), (10, 40), (60, 60), (41, 40), (500, 600)] {
                for a in users {
                    for b in users {
                        for value in [None, Some(U256::from(1))] {
                            let matches = |e: &&Event| {
                                name.is_none_or(|n| e.name == n)
                                    && contract.is_none_or(|c| e.address == c)
                                    && (lo..=hi).contains(&e.block_number)
                                    && a.is_none_or(|a| e.address_field(f1) == Some(a))
                                    && b.is_none_or(|b| e.address_field(f2) == Some(b))
                                    && value.is_none_or(|v| e.uint("value") == Some(v))
                            };
                            let want: Vec<_> = all.iter().filter(matches).map(Event::key).collect();
                            let query = || {
                                let mut q = match name {
                                    Some(n) => db.events(n),
                                    None => db.all_events(),
                                };
                                q = q.blocks(lo..=hi);
                                if let Some(c) = contract {
                                    q = q.contract(c);
                                }
                                if let Some(a) = a {
                                    q = q.where_eq(f1, a);
                                }
                                if let Some(b) = b {
                                    q = q.where_eq(f2, b);
                                }
                                if let Some(v) = value {
                                    q = q.where_eq("value", v);
                                }
                                q
                            };
                            let keys = |q: chainlite::Query<'_>| -> Vec<_> {
                                q.all().unwrap().iter().map(Event::key).collect()
                            };
                            assert_eq!(keys(query()), want);
                            let mut newest = want.clone();
                            newest.reverse();
                            assert_eq!(keys(query().newest_first()), newest);
                            newest.truncate(3);
                            assert_eq!(keys(query().newest_first().limit(3)), newest);
                            assert_eq!(query().count().unwrap(), want.len());
                            assert_eq!(query().limit(3).count().unwrap(), want.len().min(3));
                            assert_eq!(
                                query().first().unwrap().map(|e| e.key()),
                                want.first().copied()
                            );
                            checked += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(checked, 3 * 4 * 5 * 16 * 2);

    // Two different values of one field: nothing.
    let q = db.events("Transfer").where_eq("from", user(0));
    assert_eq!(q.where_eq("from", user(1)).count().unwrap(), 0);
    assert!(matches!(
        db.all_events().where_eq("nope", 1u64).count(),
        Err(Error::UnknownField { .. })
    ));
    db.shutdown().await;
}

#[tokio::test]
async fn for_each_streams_and_stops_on_error() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir.path().join("f.db")).await;
    let all = db.events("Transfer").all().unwrap();
    let mut seen = Vec::new();
    let n = db
        .events("Transfer")
        .for_each(|e| {
            seen.push(e);
            Ok::<_, Error>(())
        })
        .unwrap();
    assert_eq!((n, &seen), (all.len(), &all));

    let mut calls = 0;
    let res: Result<usize, Box<dyn std::error::Error>> = db.events("Transfer").for_each(|_| {
        calls += 1;
        if calls == 4 {
            Err("disk full".into())
        } else {
            Ok(())
        }
    });
    assert_eq!(res.unwrap_err().to_string(), "disk full");
    assert_eq!(calls, 4);

    assert_eq!(
        db.all_events().field_names().unwrap(),
        ["from", "to", "value", "owner", "spender"]
    );
    db.shutdown().await;
}

/// A compaction queued behind a running query must not block the queries it makes itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_inside_a_callback_do_not_deadlock_with_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir.path().join("d.db")).await;
    let (started, wait_started) = tokio::sync::oneshot::channel();
    let reader = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            let mut started = Some(started);
            db.events("Transfer").for_each(|_| {
                if let Some(s) = started.take() {
                    s.send(()).unwrap();
                    // Let the compaction get in line.
                    std::thread::sleep(Duration::from_millis(300));
                    db.stats()?;
                    db.events("Approval").count()?;
                }
                Ok::<_, Error>(())
            })
        })
    };
    wait_started.await.unwrap();
    let compaction = db.compact_now(CompactMode::Balanced);
    let (read, compacted) =
        tokio::time::timeout(TIMEOUT, async { tokio::join!(reader, compaction) })
            .await
            .expect("deadlock");
    assert!(read.unwrap().unwrap() > 0);
    compacted.unwrap();
    db.shutdown().await;
}
