//! Parquet files read back equal what queries return.
#![cfg(feature = "parquet")]

use std::path::Path;
use std::time::Duration;

use alloy_dyn_abi::DynSolValue as V;
use chainlite::mock::{MockChain, MockLog};
use chainlite::primitives::keccak256;
use chainlite::{Address, Aggregate, B256, ChainLite, I256, Period, U256, address};
use parquet::basic::{LogicalType, TimeUnit};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;

const A: Address = address!("0x00000000000000000000000000000000000000aa");
const B: Address = address!("0x00000000000000000000000000000000000000Bb");
const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const MANY: &str = "event Many(uint64 big, int8 small, bool flag, bytes4 sel, string text, \
                    uint256[] list, int256 wide, uint16 block, bytes32 indexed id)";
/// The same name as in `MANY`'s contract, other fields and another type of `big`.
const MANY_ELSE: &str = "event Many(uint256 big, address who)";

fn user(i: u8) -> Address {
    Address::repeat_byte(i)
}

fn many(big: u64, small: i64, flag: bool, text: &str) -> MockLog {
    let sel = keccak256("Many(uint64,int8,bool,bytes4,string,uint256[],int256,uint16,bytes32)");
    let word = |b: &[u8]| B256::right_padding_from(b);
    let data = V::Tuple(vec![
        V::Uint(U256::from(big), 64),
        V::Int(I256::try_from(small).unwrap(), 8),
        V::Bool(flag),
        V::FixedBytes(word(&[0xde, 0xad, 0xbe, 0xef]), 4),
        V::String(text.into()),
        V::Array(vec![V::Uint(U256::MAX, 256), V::Uint(U256::from(2), 256)]),
        V::Int(I256::MIN, 256),
        V::Uint(U256::from(9), 16),
    ]);
    MockLog::new(A, vec![sel, B256::repeat_byte(7)], data.abi_encode_params())
}

fn many_else(big: U256) -> MockLog {
    let sel = keccak256("Many(uint256,address)");
    let data = V::Tuple(vec![V::Uint(big, 256), V::Address(user(3))]);
    MockLog::new(B, vec![sel], data.abi_encode_params())
}

async fn open(path: &Path, chain: &MockChain) -> ChainLite {
    let db = ChainLite::open(path)
        .rpc_client(chain.clone())
        .watch(A, [TRANSFER, MANY])
        .watch(B, [TRANSFER, MANY_ELSE])
        .from_block(0)
        .poll_interval(Duration::from_millis(5))
        .aggregate(Aggregate::balances("Transfer"))
        .aggregate(Aggregate::count("n", "Transfer"))
        .aggregate(
            Aggregate::sum("hourly", "Transfer", "value")
                .by("from")
                .per(Period::Hour),
        )
        .start()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), db.wait_for_block(chain.head()))
        .await
        .unwrap()
        .unwrap();
    db
}

type Row = Vec<(String, Field)>;

fn read(path: &Path) -> Vec<Row> {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let rows = reader.get_row_iter(None).unwrap();
    rows.map(|r| {
        let r = r.unwrap();
        r.get_column_iter()
            .map(|(n, f)| (n.clone(), f.clone()))
            .collect()
    })
    .collect()
}

fn text(s: impl ToString) -> Field {
    Field::Str(s.to_string())
}

fn names(row: &Row) -> Vec<&str> {
    row.iter().map(|(n, _)| n.as_str()).collect()
}

#[tokio::test]
async fn events_and_aggregates_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let chain = MockChain::new(1);
    for n in 1..=100u64 {
        chain.mine(vec![
            MockLog::erc20_transfer(A, user(1), user(n as u8), U256::from(n)),
            MockLog::erc20_transfer(B, user(n as u8), user(1), U256::MAX - U256::from(n)),
        ]);
    }
    chain.mine(vec![
        many(u64::MAX, -128, true, "a \"quoted\" ünicode, text"),
        many_else(U256::MAX),
        many(0, 127, false, ""),
    ]);
    let db = open(&dir.path().join("t.db"), &chain).await;
    let out = dir.path().join("out.parquet");
    let create = || std::fs::File::create(&out).unwrap();

    // Plain events, in the order of the query.
    let q = || db.events("Transfer").newest_first().blocks(5..);
    let events = q().all().unwrap();
    assert_eq!(q().write_parquet(create()).unwrap(), events.len());
    let rows = read(&out);
    assert_eq!(rows.len(), events.len());
    for (row, ev) in rows.iter().zip(&events) {
        let time = ev.block_timestamp.map_or(Field::Null, |t| {
            Field::TimestampMillis(i64::try_from(t).unwrap() * 1000)
        });
        let expected: Row = [
            ("event", text("Transfer")),
            ("block", Field::Long(ev.block_number as i64)),
            ("timestamp", time),
            ("log_index", Field::Long(ev.log_index as i64)),
            ("tx_hash", text(ev.tx_hash)),
            ("contract", text(ev.address)),
            ("from", text(ev.address_field("from").unwrap())),
            ("to", text(ev.address_field("to").unwrap())),
            ("value", text(ev.uint("value").unwrap())),
        ]
        .map(|(n, f)| (n.to_string(), f))
        .into();
        assert_eq!(*row, expected);
    }
    // `MockChain` sends times only with some headers: both kinds occur.
    assert!(events.iter().any(|e| e.block_timestamp.is_some()));

    // Every type; two events of one name, whose fields differ.
    assert_eq!(db.events("Many").write_parquet(create()).unwrap(), 3);
    let rows = read(&out);
    assert_eq!(
        names(&rows[0])[6..],
        [
            "big", "small", "flag", "sel", "text", "list", "wide", "block_", "id", "who"
        ]
    );
    let values = |i: usize| -> Vec<Field> { rows[i][6..].iter().map(|f| f.1.clone()).collect() };
    let list = format!("[\"{}\",\"2\"]", U256::MAX);
    let id = B256::repeat_byte(7);
    let first = |big: &str, small, flag, t: &str| {
        vec![
            text(big),
            Field::Long(small),
            Field::Bool(flag),
            text("0xdeadbeef"),
            text(t),
            text(&list),
            text(I256::MIN),
            Field::Long(9),
            text(id),
            Field::Null,
        ]
    };
    let quoted = "a \"quoted\" ünicode, text";
    assert_eq!(values(0), first(&u64::MAX.to_string(), -128, true, quoted));
    assert_eq!(values(2), first("0", 127, false, ""));
    let mut other = vec![Field::Null; 10];
    other[0] = text(U256::MAX);
    other[9] = text(user(3));
    assert_eq!(values(1), other);

    // `uint64` alone is a number, all 64 bits of it.
    let q = db.events("Many").where_eq("flag", true);
    assert_eq!(q.write_parquet(create()).unwrap(), 1);
    assert_eq!(read(&out)[0][6].1, Field::ULong(u64::MAX));

    // No events: a valid file with the columns.
    let q = db.events("Transfer").blocks(..1);
    assert_eq!(q.write_parquet(create()).unwrap(), 0);
    let reader = SerializedFileReader::new(std::fs::File::open(&out).unwrap()).unwrap();
    let schema = reader.metadata().file_metadata().schema_descr();
    assert_eq!(schema.num_columns(), 9);
    assert_eq!(
        schema.column(2).logical_type_ref(),
        Some(&LogicalType::timestamp(true, TimeUnit::MILLIS))
    );
    assert!(read(&out).is_empty());

    // Aggregates: columns that say nothing are left out.
    let write = |name: &str| {
        let q = db.aggregate(name);
        let rows = q.all().unwrap();
        q.write_parquet(&rows, create()).unwrap();
        let read = read(&out);
        assert_eq!(read.len(), rows.len());
        assert!(!rows.is_empty());
        (rows, read)
    };
    let (rows, table) = write("n");
    assert_eq!(names(&table[0]), ["contract", "count"]);
    assert_eq!(table[0][1].1, Field::Long(rows[0].count as i64));
    let (rows, table) = write("balances");
    assert_eq!(names(&table[0]), ["contract", "key", "count", "sum"]);
    for (r, t) in rows.iter().zip(&table) {
        assert_eq!(t[1].1, text(r.key_address()));
        assert_eq!(t[3].1, text(r.sum));
    }
    let (rows, table) = write("hourly");
    assert_eq!(
        names(&table[0]),
        ["contract", "period", "key", "count", "sum"]
    );
    for (r, t) in rows.iter().zip(&table) {
        let start = r.period_start.unwrap() as i64 * 1000;
        assert_eq!(t[1].1, Field::TimestampMillis(start));
    }
    db.shutdown().await;
}

/// A disk that fills up.
struct Full(usize);

impl std::io::Write for Full {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(b.len())
            .ok_or_else(|| std::io::Error::other("disk full"))?;
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn write_errors_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let chain = MockChain::new(1);
    chain.mine(vec![MockLog::erc20_transfer(
        A,
        user(1),
        user(2),
        U256::from(1),
    )]);
    let db = open(&dir.path().join("t.db"), &chain).await;
    for space in [0, 100, 600] {
        let e = db.events("Transfer").write_parquet(Full(space));
        let e = e.unwrap_err().to_string();
        assert!(e.contains("disk full"), "{space}: {e}");
    }
    db.shutdown().await;
}
