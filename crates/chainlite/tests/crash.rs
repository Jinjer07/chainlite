//! Kills a syncing process at random moments and checks that the file stays consistent.
//!
//! The parent test starts this same binary again as a child, which syncs, follows reorgs,
//! changes its watch list and aggregates from run to run and compacts, until it is killed.
//! `CRASH_ROUNDS=1000 cargo test --release --test crash` runs a longer session.
//!
//! A killed process loses nothing the kernel already has; this does not simulate a power cut.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockSelector, LogFilter};
use chainlite::{
    Address, Aggregate, B256, ChainLite, CompactMode, Error, Event, I256, Period, U256, address,
};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const A: Address = address!("0x00000000000000000000000000000000000000aa");
const B: Address = address!("0x00000000000000000000000000000000000000bb");
const TIMEOUT: Duration = Duration::from_secs(120);
/// Block numbers and forks grow with the round, up to this many times.
const GROWTH: u64 = 60;

fn user(i: u64) -> Address {
    let mut b = [1u8; 20];
    b[12..].copy_from_slice(&i.to_be_bytes());
    Address::from(b)
}

/// The chain as round `round` sees it: each round replaces the last 5 blocks of the one
/// before and adds 3 more.
fn chain(round: u64) -> MockChain {
    let chain = MockChain::new(1);
    let mine = |fork: u64, n: u64| {
        for _ in 0..n {
            let block = chain.head() + 1;
            let logs = (0..6).map(|k| {
                let token = if k % 3 == 0 { B } else { A };
                let i = block * 6 + k + fork;
                MockLog::erc20_transfer(token, user(i % 7), user(i % 11), U256::from(i))
            });
            chain.mine(logs.collect());
        }
    };
    mine(0, 60);
    for fork in 1..=round.min(GROWTH) {
        chain.reorg(5);
        mine(fork, 8);
    }
    chain
}

fn configure(path: &Path, chain: &MockChain, both: bool, aggregates: u64) -> chainlite::Builder {
    let mut b = ChainLite::open(path)
        .rpc_client(chain.clone())
        .watch(A, [TRANSFER])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .block_range(8, 16)
        .drop_unwatched();
    if both {
        b = b.watch(B, [TRANSFER]);
    }
    if aggregates & 1 != 0 {
        b = b.aggregate(Aggregate::balances("Transfer"));
    }
    if aggregates & 2 != 0 {
        b = b.aggregate(Aggregate::sum("sent", "Transfer", "value").by("from"));
    }
    if aggregates & 4 != 0 {
        b = b.aggregate(Aggregate::count("transfers", "Transfer"));
    }
    if aggregates & 8 != 0 {
        let hourly = Aggregate::sum("hourly", "Transfer", "value").by("to");
        b = b.aggregate(hourly.per(Period::Hour));
    }
    b
}

/// Not a test of its own: the process that gets killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child() {
    let Ok(path) = std::env::var("CRASH_CHILD_DB") else {
        return;
    };
    let seed: u64 = std::env::var("CRASH_CHILD_SEED").unwrap().parse().unwrap();
    let round: u64 = std::env::var("CRASH_CHILD_ROUND").unwrap().parse().unwrap();
    let chain = chain(round);
    std::fs::write(format!("{path}.ready"), b"").unwrap();
    let aggregates = seed >> 1 & 7 | seed >> 2 & 8;
    let db = configure(Path::new(&path), &chain, seed & 1 != 0, aggregates)
        .start()
        .await
        .unwrap();
    loop {
        if seed & 16 != 0 {
            db.compact_now(CompactMode::Full).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
}

/// (contract, period start, key) → (count, sum).
type Rows = BTreeMap<(Address, Option<u64>, B256), (u64, I256)>;

fn expected(name: &str, events: &[Event]) -> Rows {
    let mut rows = Rows::new();
    let mut add = |contract, period, key, value| {
        let e = rows
            .entry((contract, period, key))
            .or_insert((0, I256::ZERO));
        e.0 += 1;
        e.1 += value;
    };
    for e in events {
        let from = e.address_field("from").unwrap().into_word();
        let to = e.address_field("to").unwrap().into_word();
        let v = I256::from_raw(e.uint("value").unwrap());
        match name {
            "balances" => {
                add(e.address, None, to, v);
                add(e.address, None, from, -v);
            }
            "sent" => add(e.address, None, from, v),
            "hourly" => {
                // The time `MockChain` gives a block.
                let time = 1_700_000_000 + e.block_number * 12;
                assert_eq!(e.block_timestamp, Some(time));
                add(e.address, Some(time / 3600 * 3600), to, v);
            }
            _ => add(e.address, None, B256::ZERO, I256::ZERO),
        }
    }
    rows
}

/// Events, their indexes and the aggregates agree with each other.
fn check(db: &ChainLite, context: &str) -> Vec<Event> {
    let events = db.all_events().all().unwrap();
    assert_eq!(
        db.stats().unwrap().events as usize,
        events.len(),
        "{context}"
    );
    for (field, users) in [("from", 7), ("to", 11)] {
        let mut total = 0;
        for u in (0..users).map(user) {
            let by_index = db.events("Transfer").where_eq(field, u).all().unwrap();
            let by_scan = events.iter().filter(|e| e.address_field(field) == Some(u));
            assert!(by_index.iter().eq(by_scan), "{context}: {field} {u}");
            // The index alone: finds entries whose event is gone.
            let n = db.events("Transfer").where_eq(field, u).count().unwrap();
            assert_eq!(n, by_index.len(), "{context}: stray index entries");
            total += n;
        }
        assert_eq!(total, events.len(), "{context}: {field}");
    }
    for a in db.aggregates() {
        let rows: Rows = db
            .aggregate(a.name())
            .all()
            .unwrap()
            .into_iter()
            .map(|r| ((r.contract, r.period_start, r.key), (r.count, r.sum)))
            .collect();
        assert_eq!(rows, expected(a.name(), &events), "{context}: {}", a.name());
    }
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_at_any_moment_the_file_stays_consistent() {
    if std::env::var("CRASH_CHILD_DB").is_ok() {
        return;
    }
    let rounds: u64 = std::env::var("CRASH_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("crash.db");
    let fresh = dir.path().join("fresh.db");
    let mut rng = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
        | 1;
    let (mut unfinished, mut loading) = (0, 0);
    for round in 0..rounds {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let (seed, delay) = (
            rng >> 8 & 31,
            Duration::from_micros((rng >> 16 & 0x3ffff) >> (rng >> 40 & 7)),
        );
        // Also cover the creation of the file, which takes a few milliseconds.
        let (path, delay) = if round % 4 == 0 {
            std::fs::remove_file(&fresh).ok();
            (&fresh, delay / 32)
        } else {
            (&path, delay)
        };
        let ready = path.with_extension("db.ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child", "--nocapture"])
            .env("CRASH_CHILD_DB", path)
            .env("CRASH_CHILD_SEED", seed.to_string())
            .env("CRASH_CHILD_ROUND", round.to_string())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let started = Instant::now();
        while !ready.exists() {
            assert!(started.elapsed() < TIMEOUT, "the child did not start");
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(delay);
        let context = format!("round {round}, seed {seed}, killed after {delay:?}");
        assert!(
            child.try_wait().unwrap().is_none(),
            "{context}: child failed"
        );
        child.kill().unwrap();
        child.wait().unwrap();
        std::fs::remove_file(&ready).unwrap();

        match ChainLite::open_readonly(path) {
            Ok(db) => {
                check(&db, &context);
                let s = db.stats().unwrap();
                unfinished += u64::from(s.next_block <= 60 + 3 * round.min(GROWTH));
                loading += u64::from(!s.backfill.is_empty());
            }
            // Killed before the new file was there or set up.
            Err(Error::Config(_)) => unfinished += 1,
            Err(e) => {
                // For looking into it.
                let keep = std::env::temp_dir().join(format!("chainlite-crash-{rng:x}.db"));
                std::fs::copy(path, &keep).unwrap();
                panic!("{context}: {e}; kept as {}", keep.display());
            }
        }
    }
    println!("{rounds} kills: {unfinished} mid-sync, {loading} with a back-fill pending");

    // The survivor catches up and holds exactly what the chain does.
    let chain = chain(rounds);
    let db = configure(&path, &chain, true, 15).start().await.unwrap();
    tokio::time::timeout(TIMEOUT, async {
        db.wait_for_block(chain.head()).await.unwrap();
        db.wait_backfilled().await.unwrap();
    })
    .await
    .unwrap();
    let events = check(&db, "at the end");
    assert_eq!(db.aggregates().len(), 4);
    let direct = chain.logs_direct(&LogFilter {
        addresses: vec![A, B],
        topic0: vec![],
        blocks: BlockSelector::Range {
            from: 0,
            to: chain.head(),
        },
    });
    assert_eq!(events.len(), direct.len());
    for (e, l) in events.iter().zip(&direct) {
        assert_eq!(e.key(), (l.block_number, l.log_index));
        assert_eq!((e.block_hash, &e.data), (l.block_hash, &l.data));
    }
    db.shutdown().await;
}
