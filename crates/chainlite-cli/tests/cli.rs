//! Runs the program on a file synced from a mock chain.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use chainlite::mock::{MockChain, MockLog};
use chainlite::{Address, Aggregate, ChainLite, Period, U256};

const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";

fn token() -> Address {
    Address::repeat_byte(0xaa)
}

/// 2000 transfers of 1.5 with 6 decimals, one per block.
async fn database(dir: &Path) -> PathBuf {
    let path = dir.join("t.db");
    let chain = MockChain::new(1);
    let (from, to) = (Address::repeat_byte(1), Address::repeat_byte(2));
    for _ in 0..2000 {
        let log = MockLog::erc20_transfer(token(), from, to, U256::from(1_500_000));
        chain.mine(vec![log]);
    }
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(token(), [TRANSFER])
        .aggregate(Aggregate::balances("Transfer"))
        .aggregate(Aggregate::sum("sent", "Transfer", "value").by("from"))
        // Has the times of all blocks fetched.
        .aggregate(Aggregate::count("daily", "Transfer").per(Period::Day))
        .from_block(0)
        .start()
        .await
        .unwrap();
    let synced = tokio::time::timeout(Duration::from_secs(60), db.wait_for_block(chain.head()));
    synced.await.unwrap().unwrap();
    db.shutdown().await;
    path
}

fn chainlite(args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_chainlite"));
    c.args(args)
        .env_remove("CHAINLITE_RPC")
        .env_remove("CHAINLITE_DB")
        .env("RUST_LOG", "off");
    c
}

fn stdout(o: &Output) -> String {
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    String::from_utf8(o.stdout.clone()).unwrap()
}

#[track_caller]
fn fails(c: &mut Command, message: &str) {
    let o = c.output().unwrap();
    let err = String::from_utf8(o.stderr).unwrap();
    assert!(!o.status.success());
    assert!(err.contains(message), "{err}");
}

#[tokio::test]
async fn reads_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(dir.path()).await;
    let db = path.to_str().unwrap();
    let run = |args: &[&str]| {
        let o = chainlite(args).env("CHAINLITE_DB", db).output().unwrap();
        stdout(&o)
    };

    let stats = run(&["stats"]);
    assert!(stats.contains(&token().to_string()), "{stats}");
    assert!(stats.contains("event Transfer(address indexed from"));
    assert!(stats.contains("first event") && stats.contains("last event"));

    let holder = Address::repeat_byte(2).to_string();
    let token = token().to_string();
    let args = ["balances", "--token", &token, "--holder", &holder];
    assert_eq!(run(&args), "3000000000\n");
    assert_eq!(run(&[&args[..], &["--decimals", "7"]].concat()), "300\n");
    let sent = run(&["aggregate", "sent", "--decimals", "10"]);
    assert!(sent.contains("count=2000 sum=0.3\n"), "{sent}");

    // The only token of the file need not be named.
    let largest = run(&["balances", "--csv", "--top", "1", "--decimals", "6"]);
    assert_eq!(largest, format!("holder,balance\n{holder},3000\n"));

    let stranger = Address::repeat_byte(3).to_string();
    assert_eq!(run(&["query", "--wallet", &holder, "--count"]), "2000\n");
    assert_eq!(run(&["query", "--wallet", &stranger, "--count"]), "0\n");
    let args = ["query", "--limit", "1", "--decimals", "value=6"];
    assert!(run(&args).ends_with(", value: 1.5 }\n"));
    assert!(run(&[&args[..], &["--csv"]].concat()).ends_with(",1.5\n"));
    // Apart from the amount, the text is the usual one.
    let plain = run(&args[..3]);
    assert_eq!(run(&args), plain.replace("1500000", "1.5"));

    let stats: serde_json::Value = serde_json::from_str(&run(&["stats", "--json"])).unwrap();
    assert_eq!(stats["events"], 2000);
    assert_eq!(stats["behind"], 0);
    assert_eq!(stats["first_event"]["block"], 1);
    assert_eq!(stats["watched"][0]["contract"], token);

    // Selecting by time equals selecting by the times printed.
    let all = run(&["query", "--csv"]);
    assert_eq!(all.lines().count(), 2001);
    let json = run(&["query", "--json"]);
    let events: Vec<(u64, u64)> = json
        .lines()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(l).unwrap();
            let n = |k: &str| v[k].as_u64().unwrap_or_else(|| panic!("{k}: {v}"));
            (n("block"), n("timestamp"))
        })
        .collect();
    let (first, last) = (events[0].1, events[1999].1);
    for (since, until) in [
        (0, first),
        (0, first + 1),
        (first + 1, last),
        (events[700].1, events[900].1),
        (last, last + 1),
        (last + 1, u64::MAX),
        (0, u64::MAX),
    ] {
        let expected = events.iter().filter(|e| (since..until).contains(&e.1));
        let (since, until) = (since.to_string(), until.to_string());
        let out = run(&["query", "--csv", "--since", &since, "--until", &until]);
        assert_eq!(
            out.lines().count() - 1,
            expected.count(),
            "{since}..{until}"
        );
    }
}

#[tokio::test]
async fn explains_mistakes() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(dir.path()).await;
    let db = path.to_str().unwrap();
    let missing = dir.path().join("missing.db");
    let new = missing.to_str().unwrap();
    let sync = |watch: &str| {
        let url = "http://127.0.0.1:1";
        chainlite(&["sync", "--db", new, "--rpc", url, "--watch", watch])
    };
    let query = |args: &[&str]| chainlite(&[&["query", "--db", db], args].concat());

    fails(&mut chainlite(&["stats", "--db", new]), "no such file");
    fails(
        &mut query(&["--event", "transfer"]),
        "did you mean `Transfer`?",
    );
    fails(
        &mut query(&["--event", "Swap"]),
        "no event `Swap`; there is: Transfer",
    );
    fails(
        &mut query(&["--where", "form=0x1"]),
        "no field `form`; there is: from, to, value",
    );
    fails(
        &mut query(&["--where", "from=0x1"]),
        "`0x1` is not an address",
    );
    fails(
        &mut query(&["--decimals", "valeu=6"]),
        "no field `valeu`; there is: from, to, value",
    );
    fails(&mut query(&["--decimals", "from=6"]), "no integer");
    fails(&mut query(&["--decimals", "6"]), "expected FIELD=N");
    let mut c = chainlite(&["aggregate", "--db", db, "nope"]);
    fails(&mut c, "there is: balances, daily, sent");

    let token = token().to_string();
    fails(&mut sync(&token), "=erc20`");
    fails(&mut sync("0x12=erc20"), "`0x12` is not an address");
    fails(&mut sync(&format!("{token}=erc99")), "neither `erc20`");
    fails(
        &mut sync(&format!("{token}=erc20.transfer")),
        "did you mean `Transfer`?",
    );
    let mut c = chainlite(&["sync", "--db", new]);
    fails(
        c.env("CHAINLITE_RPC", "http://127.0.0.1:1"),
        "does not exist yet",
    );
    // The URL may hold a key.
    let mut c = chainlite(&["sync", "--db", db]);
    let o = c.env("CHAINLITE_RPC", "node.example/KEY").output().unwrap();
    let err = String::from_utf8(o.stderr).unwrap();
    assert!(err.contains("must start with http"), "{err}");
    assert!(!err.contains("KEY"), "{err}");
    assert!(!missing.exists());

    // Held open by another handle.
    let held = ChainLite::open_readonly(&path).unwrap();
    fails(&mut query(&[]), "open elsewhere");
    drop(held);
}

/// `chainlite … | head -1` ends quietly.
#[tokio::test]
async fn a_closed_pipe_is_no_error() {
    use std::io::{BufRead, BufReader, Read};
    let dir = tempfile::tempdir().unwrap();
    let path = database(dir.path()).await;
    for args in [&["query"][..], &["completions", "bash"]] {
        let mut child = chainlite(args)
            .env("CHAINLITE_DB", &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::with_capacity(16, child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(!line.is_empty());
        let mut err = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut err)
            .unwrap();
        assert!(child.wait().unwrap().success(), "{args:?}: {err}");
        assert!(!err.contains("panicked"), "{err}");
    }
}
