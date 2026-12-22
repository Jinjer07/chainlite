# Examples

[Install the program](../README.md#command-line), then copy, paste, change the address. The
commands use USDC on Ethereum; `erc20` works for any token, `erc721` for NFT collections, and
[the guide](GUIDE.md#cli) shows how to watch any other event.

```sh
export CHAINLITE_RPC=https://ethereum-rpc.publicnode.com
export USDC=0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48
```

Free public nodes like this one serve recent blocks only and limit requests. For days or months
of history, or a busy token on a fast network such as Base, use a provider with a key, and a
longer `--since` or a `--from-block`.

## History of a wallet

```sh
chainlite sync  --db wallet.db --watch $USDC=erc20.Transfer --since 1h --once
chainlite query --db wallet.db --wallet 0x… --decimals value=6 --newest
chainlite query --db wallet.db --wallet 0x… --decimals value=6 --csv > wallet.csv
```

## Who received the most

```sh
chainlite sync     --db top.db --watch $USDC=erc20.Transfer --balances Transfer --since 1h --once
chainlite balances --db top.db --top 10 --decimals 6
```

These are changes since the first block of the file. The zero address stands for burned
tokens. For real balances load the token from the
block it was deployed in.

## Volume per hour or day

```sh
chainlite sync --db volume.db --watch $USDC=erc20.Transfer --since 1h --once \
  --sum 'hourly=Transfer.value per hour' --sum 'daily=Transfer.value per day'
chainlite aggregate --db volume.db hourly --decimals 6
chainlite aggregate --db volume.db daily  --decimals 6 --csv > daily.csv
```

## Analysis in DuckDB

```sh
chainlite sync  --db usdc.db --watch $USDC=erc20.Transfer --since 1h --once
chainlite query --db usdc.db --event Transfer --parquet transfers.parquet
```

```sql
-- the largest senders
SELECT "from", count(*) AS transfers, sum(value::HUGEINT) / 1e6 AS usdc
FROM 'transfers.parquet' GROUP BY ALL ORDER BY usdc DESC LIMIT 10;
```

## Live events

```sh
chainlite sync --db live.db --watch $USDC=erc20.Transfer     # prints them until Ctrl-C
chainlite sync --db live.db                                  # later: goes on where it stopped
```

## Programs in Rust

In [`crates/chainlite/examples`](../crates/chainlite/examples); run them from a clone of the
repository.

| | |
|---|---|
| `cargo run --example offline_demo` | everything on an in-memory chain, no RPC needed |
| `cargo run --example usdc_transfers` | download transfers, then find those to one address |
| `cargo run --example alert_bot` | report large transfers, and take it back after a reorg |
| `cargo run --example nft_sales` | history of one NFT of a collection |

All but the first need `CHAINLITE_RPC` set to an Ethereum node; `usdc_transfers` and
`nft_sales` start at block 21,000,000, so theirs must have an archive.
