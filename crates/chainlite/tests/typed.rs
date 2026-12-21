//! Typed events declared with `chainlite::sol!`.

use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::{Address, ChainLite, Error, Notification, U256, address};

chainlite::sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
    event Approval(address indexed owner, address indexed spender, uint256 value);
}

mod nft {
    chainlite::sol! {
        event Transfer(address indexed from, address indexed to, uint256 indexed tokenId);
    }
}

const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
const OTHER: Address = address!("0x00000000000000000000000000000000000000bb");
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

fn chain(blocks: u64) -> MockChain {
    let chain = MockChain::new(1);
    for n in 1..=blocks {
        chain.mine(vec![
            MockLog::erc20_transfer(TOKEN, user(n % 7), user(n % 5), U256::from(n)),
            MockLog::erc20_transfer(OTHER, user(1), user(2), U256::from(1)),
            approval(TOKEN, user(n % 3), user(9), n * 10),
        ]);
    }
    chain
}

fn open(path: &std::path::Path, chain: &MockChain) -> chainlite::Builder {
    ChainLite::open(path)
        .rpc_client(chain.clone())
        .from_block(0)
        .reorg_window(4)
        .poll_interval(Duration::from_millis(5))
}

async fn wait(db: &ChainLite, block: u64) {
    tokio::time::timeout(TIMEOUT, db.wait_for_block(block))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn typed_queries_match_dynamic_ones() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(40);
    let db = open(&dir.path().join("t.db"), &chain)
        .watch_event::<Transfer>(TOKEN)
        .watch_event::<Approval>(TOKEN)
        .start()
        .await
        .unwrap();
    wait(&db, 40).await;

    let typed = db.events_of::<Transfer>().all().unwrap();
    let dynamic = db.events("Transfer").all().unwrap();
    assert_eq!(typed.len(), 40);
    for (t, d) in typed.iter().zip(&dynamic) {
        assert_eq!(t.key(), d.key());
        assert_eq!(t.address, TOKEN);
        assert_eq!(Some(t.from), d.address_field("from"));
        assert_eq!(Some(t.to), d.address_field("to"));
        assert_eq!(Some(t.value), d.uint("value"));
        assert_eq!(t.tx_hash, d.tx_hash);
    }

    // Filters, order and limits behave as for dynamic queries.
    let to3 = db
        .events_of::<Transfer>()
        .where_eq("to", user(3))
        .blocks(10..)
        .newest_first()
        .limit(3)
        .all()
        .unwrap();
    assert_eq!(to3.len(), 3);
    assert!(to3.iter().all(|t| t.to == user(3) && t.block_number >= 10));
    assert!(to3.windows(2).all(|w| w[0].key() > w[1].key()));

    let approvals = db
        .events_of::<Approval>()
        .where_eq("spender", user(9))
        .count()
        .unwrap();
    assert_eq!(approvals, 40);
    let first = db.events_of::<Approval>().first().unwrap().unwrap();
    assert_eq!((first.owner, first.value), (user(1), U256::from(10)));
    db.shutdown().await;
}

#[tokio::test]
async fn typed_queries_on_a_file_watching_a_short_signature() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(20);
    let db = open(&dir.path().join("t.db"), &chain)
        .watch(TOKEN, ["Transfer(address,address,uint256)"])
        .start()
        .await
        .unwrap();
    wait(&db, 20).await;
    // The file knows the fields as arg0, arg1, arg2; the type's names still work.
    let typed = db
        .events_of::<Transfer>()
        .where_eq("to", user(2))
        .all()
        .unwrap();
    let dynamic = db
        .events("Transfer")
        .where_eq("arg1", user(2))
        .all()
        .unwrap();
    assert_eq!(typed.len(), dynamic.len());
    assert!(!typed.is_empty());
    assert!(typed.iter().all(|t| t.to == user(2)));
    db.shutdown().await;
}

#[tokio::test]
async fn wrong_or_unwatched_types_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(5);
    let db = open(&dir.path().join("t.db"), &chain)
        .watch_event::<Transfer>(TOKEN)
        .start()
        .await
        .unwrap();
    wait(&db, 5).await;
    // Same selector, but `tokenId` indexed: the logs cannot be decoded as this type.
    assert!(matches!(
        db.events_of::<nft::Transfer>().all(),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        db.events_of::<Approval>().all(),
        Err(Error::UnknownEvent(_))
    ));
    // A dynamic event decodes as a typed one, and refuses another type.
    let ev = db.events("Transfer").first().unwrap().unwrap();
    assert_eq!(ev.decode::<Transfer>().unwrap().value, U256::from(1));
    assert!(matches!(ev.decode::<Approval>(), Err(Error::Decode(_))));
    db.shutdown().await;
}

#[tokio::test]
async fn typed_subscription_sees_new_and_reverted_events() {
    let dir = tempfile::tempdir().unwrap();
    let chain = chain(10);
    let db = open(&dir.path().join("t.db"), &chain)
        .watch_event::<Transfer>(TOKEN)
        .watch_event::<Approval>(TOKEN)
        .start()
        .await
        .unwrap();
    wait(&db, 10).await;
    let mut sub = db.subscribe_to::<Approval>();

    chain.mine(vec![approval(TOKEN, user(4), user(5), 777)]);
    let n = tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .unwrap()
        .unwrap();
    match &n {
        Notification::New(a) => {
            assert_eq!(
                (a.owner, a.spender, a.value),
                (user(4), user(5), U256::from(777))
            );
            assert_eq!(a.block_number, 11);
        }
        other => panic!("expected New, got {other:?}"),
    }

    chain.reorg(1);
    chain.mine(vec![]);
    let n = tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&n, Notification::Reverted(a) if a.value == U256::from(777)),
        "{n:?}"
    );
    // Transfers were not delivered to this subscription.
    assert!(sub.try_next().is_none());
    db.shutdown().await;
}
