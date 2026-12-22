//! Balances, sums and counts: always equal to a recomputation from the stored events.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::rpc::{BlockTag, BoxFuture, LogFilter, Rpc};
use chainlite::{
    Address, Aggregate, AggregateRow, B256, BlockHeader, ChainLite, Error, Event, I256, Period,
    RawLog, RpcError, U256, address,
};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
const OTHER: Address = address!("0x00000000000000000000000000000000000000bb");
const ZERO: Address = Address::ZERO;
const TIMEOUT: Duration = Duration::from_secs(60);

chainlite::sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

fn user(i: u64) -> Address {
    let mut b = [0u8; 20];
    b[12..].copy_from_slice(&(i + 1).to_be_bytes());
    Address::from(b)
}

/// Block 1 mints to five users of each token; later blocks move tokens around.
fn mine(chain: &MockChain, from: u64, to: u64) {
    for n in from..=to {
        let logs = if n == 1 {
            [TOKEN, OTHER]
                .iter()
                .flat_map(|&t| {
                    (0..5).map(move |u| {
                        MockLog::erc20_transfer(t, ZERO, user(u), U256::from(1_000_000))
                    })
                })
                .collect()
        } else {
            vec![
                MockLog::erc20_transfer(TOKEN, user(n % 5), user((n + 1) % 5), U256::from(n * 10)),
                MockLog::erc20_transfer(TOKEN, user(n % 3), user(n % 4), U256::from(n)),
                MockLog::erc20_transfer(OTHER, user(n % 2), user(4), U256::from(7)),
            ]
        };
        chain.mine(logs);
    }
}

fn chain(blocks: u64) -> MockChain {
    let chain = MockChain::new(1);
    mine(&chain, 1, blocks);
    chain
}

fn open(path: &Path, chain: &MockChain) -> chainlite::Builder {
    ChainLite::open(path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .watch(OTHER, [TRANSFER])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .reorg_window(8)
}

fn all_aggregates(b: chainlite::Builder) -> chainlite::Builder {
    b.aggregate(Aggregate::balances("Transfer"))
        .aggregate(Aggregate::sum("sent", "Transfer", "value").by("from"))
        .aggregate(Aggregate::count("transfers", "Transfer"))
}

async fn wait(db: &ChainLite, block: u64) {
    tokio::time::timeout(TIMEOUT, db.wait_for_block(block))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for block {block}: {:?}", db.status()))
        .unwrap();
}

type Rows = BTreeMap<(Address, B256), (u64, I256)>;

fn rows(rows: Vec<AggregateRow>) -> Rows {
    rows.into_iter()
        .map(|r| ((r.contract, r.key), (r.count, r.sum)))
        .collect()
}

fn add(m: &mut Rows, contract: Address, key: B256, value: I256) {
    let e = m.entry((contract, key)).or_insert((0, I256::ZERO));
    e.0 += 1;
    e.1 += value;
}

/// Recomputes every aggregate from the events.
fn expected(events: &[Event]) -> (Rows, Rows, Rows) {
    let (mut balances, mut sent, mut count) = (Rows::new(), Rows::new(), Rows::new());
    for e in events {
        let from = e.address_field("from").unwrap();
        let to = e.address_field("to").unwrap();
        let v = I256::from_raw(e.uint("value").unwrap());
        add(&mut balances, e.address, to.into_word(), v);
        add(&mut balances, e.address, from.into_word(), -v);
        add(&mut sent, e.address, from.into_word(), v);
        add(&mut count, e.address, B256::ZERO, I256::ZERO);
    }
    balances.retain(|_, (c, s)| *c != 0 || !s.is_zero());
    (balances, sent, count)
}

fn check(db: &ChainLite) {
    let events = db.events("Transfer").all().unwrap();
    let (balances, sent, count) = expected(&events);
    assert_eq!(rows(db.aggregate("balances").all().unwrap()), balances);
    assert_eq!(rows(db.aggregate("sent").all().unwrap()), sent);
    assert_eq!(rows(db.aggregate("transfers").all().unwrap()), count);
}

#[tokio::test]
async fn balances_sums_and_counts_match_the_events() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(60);
    let db = all_aggregates(open(&dir.path().join("a.db"), &chain))
        .start()
        .await
        .unwrap();
    wait(&db, 60).await;
    check(&db);

    // Token supply: every balance adds up to minus the zero address's.
    let rows = db.aggregate("balances").contract(TOKEN).all().unwrap();
    let held: I256 = rows
        .iter()
        .filter(|r| r.key_address() != ZERO)
        .map(|r| r.sum)
        .fold(I256::ZERO, |a, b| a + b);
    assert_eq!(held, I256::try_from(5_000_000).unwrap());
    assert_eq!(db.balance(TOKEN, ZERO).unwrap(), -held);
    assert_eq!(db.balance(TOKEN, user(99)).unwrap(), I256::ZERO);

    let top = db.aggregate("balances").contract(TOKEN).top(3).unwrap();
    assert_eq!(top.len(), 3);
    assert!(top.windows(2).all(|w| w[0].sum >= w[1].sum));
    assert!(top.iter().all(|r| r.contract == TOKEN));

    let transfers = db
        .aggregate("transfers")
        .contract(TOKEN)
        .total()
        .unwrap()
        .unwrap();
    assert_eq!(transfers.count, 5 + 59 * 2);
    let by_sender = db
        .aggregate("sent")
        .contract(OTHER)
        .get(user(1))
        .unwrap()
        .unwrap();
    assert_eq!(by_sender.count, 29); // odd blocks 3..=59
    assert_eq!(by_sender.sum, I256::try_from(29 * 7).unwrap());
    let busiest = db.aggregate("sent").most_frequent(1).unwrap();
    assert!(busiest[0].count >= by_sender.count);

    // Only an ungrouped aggregate has a total (not the zero address's row).
    let balances = db.aggregate("balances").contract(TOKEN);
    assert!(matches!(balances.total(), Err(Error::Config(_))));
    assert!(matches!(balances.total_at(5), Err(Error::Config(_))));
    assert_eq!(balances.key_type(), Some("address"));
    assert_eq!(db.aggregate("transfers").key_type(), None);

    // A key present for both tokens needs a contract.
    assert!(matches!(
        db.aggregate("balances").get(user(4)),
        Err(Error::Config(_))
    ));
    assert!(matches!(db.aggregate("nope").all(), Err(Error::Config(_))));
    db.shutdown().await;
}

#[tokio::test]
async fn reorgs_undo_their_contribution() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(40);
    let db = all_aggregates(open(&dir.path().join("r.db"), &chain))
        .start()
        .await
        .unwrap();
    wait(&db, 40).await;
    let before = db.balance(TOKEN, user(7)).unwrap();
    assert_eq!(before, I256::ZERO);

    chain.reorg(5);
    for n in 36..=43u64 {
        chain.mine(vec![MockLog::erc20_transfer(
            TOKEN,
            user(n % 5),
            user(7),
            U256::from(n),
        )]);
    }
    wait(&db, 43).await;
    check(&db);
    assert_eq!(
        db.balance(TOKEN, user(7)).unwrap(),
        I256::try_from((36..=43).sum::<u64>()).unwrap()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn aggregates_follow_the_configuration_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.db");
    let chain = chain(30);

    // Synced without aggregates: added later, computed from the stored events.
    let db = open(&path, &chain).start().await.unwrap();
    wait(&db, 30).await;
    db.shutdown().await;
    let db = all_aggregates(open(&path, &chain)).start().await.unwrap();
    check(&db);
    mine(&chain, 31, 35);
    wait(&db, 35).await;
    check(&db);
    db.shutdown().await;

    // Read-only reopen reads them; resuming keeps them in step.
    let ro = ChainLite::open_readonly(&path).unwrap();
    check(&ro);
    drop(ro);
    mine(&chain, 36, 40);
    let db = all_aggregates(open(&path, &chain)).start().await.unwrap();
    wait(&db, 40).await;
    check(&db);
    db.shutdown().await;

    // Changed definition under the same name: recomputed.
    let db = open(&path, &chain)
        .aggregate(Aggregate::sum("sent", "Transfer", "value").by("to"))
        .start()
        .await
        .unwrap();
    let to_four = db
        .aggregate("sent")
        .contract(OTHER)
        .get(user(4))
        .unwrap()
        .unwrap();
    let direct = db
        .events("Transfer")
        .where_eq("to", user(4))
        .all()
        .unwrap()
        .into_iter()
        .filter(|e| e.address == OTHER)
        .count();
    assert_eq!(to_four.count as usize, direct);
    // Left out: gone.
    assert!(db.aggregate("balances").all().is_err());
    db.shutdown().await;

    // Dropping a watched contract recomputes what is left.
    let db = all_aggregates(
        ChainLite::open(&path)
            .rpc_client(chain.clone())
            .watch(TOKEN, [TRANSFER])
            .poll_interval(Duration::from_millis(5))
            .drop_unwatched(),
    )
    .start()
    .await
    .unwrap();
    check(&db);
    assert!(
        db.aggregate("balances")
            .contract(OTHER)
            .all()
            .unwrap()
            .is_empty()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn back_filled_contract_is_added_to_aggregates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.db");
    let chain = chain(30);
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .aggregate(Aggregate::balances("Transfer"))
        .start()
        .await
        .unwrap();
    wait(&db, 30).await;
    db.shutdown().await;

    let db = open(&path, &chain)
        .aggregate(Aggregate::balances("Transfer"))
        .start()
        .await
        .unwrap();
    tokio::time::timeout(TIMEOUT, db.wait_backfilled())
        .await
        .unwrap()
        .unwrap();
    let (balances, _, _) = expected(&db.events("Transfer").all().unwrap());
    assert_eq!(rows(db.aggregate("balances").all().unwrap()), balances);
    assert_eq!(
        db.balance(OTHER, user(4)).unwrap(),
        I256::try_from(1_000_000 + 29 * 7).unwrap()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn short_signatures_and_typed_events() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(10);
    let db = ChainLite::open(dir.path().join("s.db"))
        .rpc_client(chain.clone())
        .watch(TOKEN, ["Transfer(address,address,uint256)"])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .aggregate(Aggregate::balances_with("Transfer", "arg0", "arg1", "arg2"))
        .start()
        .await
        .unwrap();
    wait(&db, 10).await;
    assert!(db.balance(TOKEN, user(4)).unwrap() > I256::ZERO);
    db.shutdown().await;

    let db = ChainLite::open(dir.path().join("t.db"))
        .rpc_client(chain.clone())
        .watch_event::<Transfer>(TOKEN)
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .aggregate(Aggregate::balances_of::<Transfer>())
        .start()
        .await
        .unwrap();
    wait(&db, 10).await;
    let holders = db.aggregate("balances").top(100).unwrap();
    let total = holders.iter().fold(I256::ZERO, |a, r| a + r.sum);
    assert_eq!(total, I256::ZERO);
    db.shutdown().await;
}

#[tokio::test]
async fn invalid_definitions_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(3);
    let cases = [
        Aggregate::balances("Approval"),
        Aggregate::sum("s", "Transfer", "amount"),
        Aggregate::sum("s", "Transfer", "to"),
        Aggregate::count("c", "Transfer").by("nope"),
    ];
    for (i, agg) in cases.into_iter().enumerate() {
        let res = open(&dir.path().join(format!("{i}.db")), &chain)
            .aggregate(agg.clone())
            .start()
            .await;
        assert!(matches!(res, Err(Error::Config(_))), "{agg:?}");
    }
    // Arrays and structs are not single values.
    for (i, agg) in [
        Aggregate::sum("s", "Batch", "ids"),
        Aggregate::count("c", "Batch").by("ids"),
        Aggregate::count("c", "Batch").by("p"),
    ]
    .into_iter()
    .enumerate()
    {
        let res = open(&dir.path().join(format!("batch{i}.db")), &chain)
            .watch(TOKEN, ["event Batch(uint256[] ids, (uint256,address) p)"])
            .aggregate(agg.clone())
            .start()
            .await;
        match res {
            Err(Error::Config(m)) => assert!(m.starts_with("aggregate"), "{m}"),
            other => panic!("{agg:?}: {:?}", other.map(|_| ())),
        }
    }
    let res = open(&dir.path().join("dup.db"), &chain)
        .aggregate(Aggregate::count("c", "Transfer"))
        .aggregate(Aggregate::sum("c", "Transfer", "value"))
        .start()
        .await;
    assert!(matches!(res, Err(Error::Config(_))));
}

/// Rows as they were at the end of `block`.
fn expected_at(events: &[Event], block: u64) -> (Rows, Rows, Rows) {
    let upto: Vec<Event> = events
        .iter()
        .filter(|e| e.block_number <= block)
        .cloned()
        .collect();
    expected(&upto)
}

#[tokio::test]
async fn rows_at_past_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.db");
    let chain = chain(50);
    let db = all_aggregates(open(&path, &chain))
        .aggregate(Aggregate::count("by_value", "Transfer").by("value"))
        .start()
        .await
        .unwrap();
    wait(&db, 50).await;
    chain.reorg(4);
    mine(&chain, 47, 52);
    wait(&db, 52).await;

    let events = db.events("Transfer").all().unwrap();
    for block in [0, 1, 2, 17, 33, 46, 51, 52, 1_000, u64::MAX] {
        let (balances, sent, count) = expected_at(&events, block);
        for token in [TOKEN, OTHER] {
            for u in [ZERO, user(0), user(1), user(3), user(4), user(77)] {
                let want = balances
                    .get(&(token, u.into_word()))
                    .map_or(I256::ZERO, |r| r.1);
                assert_eq!(
                    db.balance_at(token, u, block).unwrap(),
                    want,
                    "{token} {u} @{block}"
                );
                let got = db
                    .aggregate("sent")
                    .contract(token)
                    .get_at(u, block)
                    .unwrap();
                let want = sent.get(&(token, u.into_word())).copied();
                assert_eq!(got.map(|r| (r.count, r.sum)), want, "sent {u} @{block}");
            }
            let got = db
                .aggregate("transfers")
                .contract(token)
                .total_at(block)
                .unwrap();
            let want = count.get(&(token, B256::ZERO)).copied();
            assert_eq!(got.map(|r| (r.count, r.sum)), want, "transfers @{block}");
        }
    }
    // At the last block it is the current row.
    assert_eq!(
        db.balance_at(TOKEN, user(1), 52).unwrap(),
        db.balance(TOKEN, user(1)).unwrap()
    );
    // `value` is not indexed: no history.
    assert!(matches!(
        db.aggregate("by_value")
            .contract(TOKEN)
            .get_at(U256::from(7), 10),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        db.aggregate("sent").get_at(user(1), 10),
        Err(Error::Config(_))
    ));
    db.shutdown().await;

    let ro = ChainLite::open_readonly(&path).unwrap();
    let (balances, _, _) = expected_at(&events, 20);
    let want = balances
        .get(&(OTHER, user(4).into_word()))
        .map_or(I256::ZERO, |r| r.1);
    assert_eq!(ro.balance_at(OTHER, user(4), 20).unwrap(), want);
}

/// (contract, period start, key) → (count, sum).
type PeriodRows = BTreeMap<(Address, u64, B256), (u64, I256)>;

fn period_rows(rows: Vec<AggregateRow>) -> PeriodRows {
    let n = rows.len();
    let map: PeriodRows = rows
        .into_iter()
        .map(|r| {
            let key = (r.contract, r.period_start.unwrap(), r.key);
            (key, (r.count, r.sum))
        })
        .collect();
    assert_eq!(map.len(), n, "rows repeat");
    map
}

/// `mock_time` is the time `MockChain` gives a block.
fn mock_time(block: u64) -> u64 {
    1_700_000_000 + block * 12
}

fn with_periods(b: chainlite::Builder) -> chainlite::Builder {
    let sent = Aggregate::sum("sent hourly", "Transfer", "value").by("from");
    b.aggregate(sent.per(Period::Hour))
        .aggregate(Aggregate::count("daily", "Transfer").per(Period::Day))
        .aggregate(
            Aggregate::balances("Transfer")
                .named("flows")
                .per(Period::Hour),
        )
        .aggregate(Aggregate::balances("Transfer"))
}

/// Compares every row with a recomputation from the events and the chain's block times.
fn check_periods(db: &ChainLite) -> PeriodRows {
    let (mut hourly, mut daily, mut flows) =
        (PeriodRows::new(), PeriodRows::new(), PeriodRows::new());
    for ev in db.events("Transfer").all().unwrap() {
        let time = mock_time(ev.block_number);
        assert_eq!(ev.block_timestamp, Some(time));
        let (hour, day) = (time / 3600 * 3600, time / 86_400 * 86_400);
        let v = I256::from_raw(ev.uint("value").unwrap());
        let from = ev.address_field("from").unwrap().into_word();
        let to = ev.address_field("to").unwrap().into_word();
        let add = |m: &mut PeriodRows, t: u64, key: B256, v: I256| {
            let e = m.entry((ev.address, t, key)).or_insert((0, I256::ZERO));
            e.0 += 1;
            e.1 += v;
        };
        add(&mut hourly, hour, from, v);
        add(&mut daily, day, B256::ZERO, I256::ZERO);
        add(&mut flows, hour, to, v);
        add(&mut flows, hour, from, -v);
    }
    let all = |name: &str| period_rows(db.aggregate(name).all().unwrap());
    assert_eq!(all("sent hourly"), hourly);
    assert_eq!(all("daily"), daily);
    assert_eq!(all("flows"), flows);
    hourly
}

#[tokio::test]
async fn hours_and_days_match_the_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    // 300 blocks an hour: four hours, across midnight UTC.
    let chain = chain(1000);
    let db = with_periods(open(&path, &chain)).start().await.unwrap();
    wait(&db, 1000).await;
    let hourly = check_periods(&db);
    let hours: Vec<u64> = {
        let mut h: Vec<u64> = hourly.keys().map(|k| k.1).collect();
        h.sort_unstable();
        h.dedup();
        h
    };
    assert!(hours.len() >= 4);

    // One key over time, all contracts and one, whole and in part.
    for u in 0..6 {
        let key = user(u).into_word();
        for contract in [None, Some(TOKEN), Some(OTHER)] {
            for (lo, hi) in [
                (0, u64::MAX),
                (hours[1], hours[2]),
                (hours[1] + 1, hours[2]),
            ] {
                let mut q = db.aggregate("sent hourly").time(lo..=hi);
                if let Some(c) = contract {
                    q = q.contract(c);
                }
                let expected: PeriodRows = hourly
                    .iter()
                    .filter(|((c, t, _), _)| {
                        contract.is_none_or(|x| x == *c) && (lo..=hi).contains(t)
                    })
                    .map(|(k, v)| (*k, *v))
                    .collect();
                assert_eq!(period_rows(q.all().unwrap()), expected);
                let one: PeriodRows = expected.into_iter().filter(|(k, _)| k.2 == key).collect();
                let series = q.series(user(u)).unwrap();
                assert!(series.is_sorted_by_key(|r| (r.contract, r.period_start)));
                assert_eq!(period_rows(series), one);
            }
        }
    }
    let q = db.aggregate("sent hourly").contract(TOKEN);
    assert!(q.time(hours[1]..hours[1]).all().unwrap().is_empty());
    let top = db
        .aggregate("sent hourly")
        .contract(TOKEN)
        .time(hours[1]..=hours[1])
        .top(1)
        .unwrap();
    let most = hourly
        .iter()
        .filter(|(k, _)| k.0 == TOKEN && k.1 == hours[1])
        .map(|(_, v)| v.1)
        .max();
    assert_eq!(Some(top[0].sum), most);

    // Methods that do not fit say so.
    let config = |r: Result<_, Error>| matches!(r, Err(Error::Config(_)));
    assert!(config(db.aggregate("daily").total().map(drop)));
    assert!(config(db.aggregate("sent hourly").get(user(1)).map(drop)));
    assert!(config(
        db.aggregate("sent hourly")
            .contract(TOKEN)
            .get_at(user(1), 5)
            .map(drop)
    ));
    assert!(config(db.aggregate("balances").series(user(1)).map(drop)));
    assert!(config(db.aggregate("balances").time(1..).all().map(drop)));

    // A reorg across an hour's start takes back what it removes.
    let before = db.aggregate("daily").all().unwrap();
    chain.reorg(5);
    mine(&chain, 996, 1010);
    wait(&db, 1010).await;
    check_periods(&db);
    assert_ne!(db.aggregate("daily").all().unwrap(), before);
    db.shutdown().await;

    // The rows are in the file, and survive a restart.
    let db = ChainLite::open_readonly(&path).unwrap();
    check_periods(&db);
    let periods: Vec<_> = db.aggregates().iter().map(Aggregate::period).collect();
    assert_eq!(
        periods,
        [
            Some(Period::Hour),
            Some(Period::Day),
            Some(Period::Hour),
            None
        ]
    );
}

#[tokio::test]
async fn periods_added_to_a_file_without_block_times() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let chain = chain(700);
    // `MockChain` leaves the times out of its logs, as some providers do.
    let db = open(&path, &chain).start().await.unwrap();
    wait(&db, 700).await;
    let events = db.events("Transfer").all().unwrap();
    assert!(events.iter().any(|e| e.block_timestamp.is_none()));
    db.shutdown().await;

    let db = with_periods(open(&path, &chain)).start().await.unwrap();
    check_periods(&db);
    mine(&chain, 701, 720);
    wait(&db, 720).await;
    check_periods(&db);
    db.shutdown().await;

    // Another period under the same name is computed anew; none at all is fine as well.
    let daily = |p| Aggregate::count("daily", "Transfer").per(p);
    let db = open(&path, &chain)
        .aggregate(daily(Period::Hour))
        .start()
        .await
        .unwrap();
    let rows = db.aggregate("daily").all().unwrap();
    assert!(rows.len() > 4);
    assert_eq!(rows.iter().map(|r| r.count).sum::<u64>(), 10 + 719 * 3);
    db.shutdown().await;
    let db = open(&path, &chain).start().await.unwrap();
    assert!(db.aggregates().is_empty());
    db.shutdown().await;
}

#[tokio::test]
async fn periods_of_back_filled_contracts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let chain = chain(400);
    let one = |c: &MockChain| {
        ChainLite::open(&path)
            .rpc_client(c.clone())
            .watch(TOKEN, [TRANSFER])
            .from_block(0)
            .poll_interval(Duration::from_millis(5))
            .reorg_window(8)
    };
    let db = with_periods(one(&chain)).start().await.unwrap();
    wait(&db, 400).await;
    check_periods(&db);
    db.shutdown().await;
    let db = with_periods(open(&path, &chain)).start().await.unwrap();
    tokio::time::timeout(TIMEOUT, db.wait_backfilled())
        .await
        .unwrap()
        .unwrap();
    check_periods(&db);
    assert!(db.events("Transfer").contract(OTHER).count().unwrap() > 300);
    db.shutdown().await;
}

/// Sends time 0 with every log, as Arbitrum's public node does.
struct ZeroTimes(MockChain);

impl Rpc for ZeroTimes {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.0.chain_id()
    }
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.0.block_number()
    }
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        self.0.header(tag)
    }
    fn logs<'a>(&'a self, f: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let mut logs = self.0.logs(f).await?;
            for l in &mut logs {
                l.block_timestamp = Some(0);
            }
            Ok(logs)
        })
    }
}

#[tokio::test]
async fn zero_block_times_are_not_believed() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(400);
    let db = with_periods(open(&dir.path().join("t.db"), &chain))
        .rpc_client(ZeroTimes(chain.clone()))
        .start()
        .await
        .unwrap();
    wait(&db, 400).await;
    check_periods(&db);
    db.shutdown().await;

    // Without such aggregates the time is unknown, not 1970.
    let db = open(&dir.path().join("u.db"), &chain)
        .rpc_client(ZeroTimes(chain.clone()))
        .start()
        .await
        .unwrap();
    wait(&db, 400).await;
    let events = db.events("Transfer").all().unwrap();
    assert!(events.iter().all(|e| e.block_timestamp != Some(0)));
    assert!(events.iter().any(|e| e.block_timestamp.is_none()));
    db.shutdown().await;
}
