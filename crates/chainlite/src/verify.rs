//! Verification of logs against a trusted block header (`verify` feature).
//!
//! For every block the synchroniser stores, the header comes from a trusted source (a local
//! [Helios](https://github.com/a16z/helios) node, which checks headers against the beacon
//! chain). The logs come from the ordinary RPC and are accepted only if:
//!
//! - the block has logs of a watched contract (or its `logsBloom` says it may have): all
//!   receipts of the block are fetched, their trie root must equal the header's
//!   `receiptsRoot`, and the watched logs extracted from them must equal the RPC's logs
//!   exactly — same count, addresses, topics, data and log indexes. A changed, added or
//!   omitted log is rejected;
//! - otherwise the trusted `logsBloom` must rule out every watched (contract, event) pair,
//!   which proves the block has none of them without downloading receipts.
//!
//! Not covered: the transaction hash of a log (it is not part of the receipts trie).

use alloy_consensus::{Eip658Value, Receipt, ReceiptEnvelope, ReceiptWithBloom};
use alloy_primitives::{B256, BloomInput, Log};

use crate::abi::Registry;
use crate::types::{BlockHeader, BlockReceipt, RawLog};

/// Root of the receipts trie of a block, as in its header's `receiptsRoot`.
///
/// Fails on a receipt type this build does not know.
pub fn receipts_root(receipts: &[BlockReceipt]) -> Result<B256, String> {
    let envelopes = receipts
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let rwb = ReceiptWithBloom {
                receipt: Receipt {
                    status: Eip658Value::Eip658(r.success),
                    cumulative_gas_used: r.cumulative_gas_used,
                    logs: r
                        .logs
                        .iter()
                        .map(|l| Log::new_unchecked(l.address, l.topics.clone(), l.data.clone()))
                        .collect(),
                },
                logs_bloom: r.logs_bloom,
            };
            Ok(match r.tx_type {
                0 => ReceiptEnvelope::Legacy(rwb),
                1 => ReceiptEnvelope::Eip2930(rwb),
                2 => ReceiptEnvelope::Eip1559(rwb),
                3 => ReceiptEnvelope::Eip4844(rwb),
                4 => ReceiptEnvelope::Eip7702(rwb),
                t => return Err(format!("receipt {i} has unsupported transaction type {t}")),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(alloy_consensus::proofs::calculate_receipt_root(&envelopes))
}

/// `false` only if the header's bloom proves the block has no log of a watched pair.
pub(crate) fn may_contain_watched(header: &BlockHeader, reg: &Registry) -> bool {
    let bloom = &header.logs_bloom;
    reg.pairs().any(|(address, selector)| {
        bloom.contains_input(BloomInput::Raw(address.as_slice()))
            && bloom.contains_input(BloomInput::Raw(selector.as_slice()))
    })
}

/// Checks the RPC's watched logs of one block (`logs`, sorted by index) against the block's
/// receipts and the trusted header.
pub(crate) fn check_block(
    trusted: &BlockHeader,
    receipts: &[BlockReceipt],
    logs: &[RawLog],
    reg: &Registry,
) -> Result<(), String> {
    let root = receipts_root(receipts)?;
    if root != trusted.receipts_root {
        return Err(format!(
            "receipts root {root} does not match the trusted header's {}",
            trusted.receipts_root
        ));
    }
    let mut expected = Vec::new();
    let mut index = 0u64;
    for r in receipts {
        for l in &r.logs {
            let log = RawLog {
                address: l.address,
                topics: l.topics.clone(),
                data: l.data.clone(),
                block_number: trusted.number,
                block_hash: trusted.hash,
                tx_hash: r.tx_hash,
                log_index: index,
                block_timestamp: None,
                removed: false,
            };
            if reg.accepts(&log) {
                expected.push(log);
            }
            index += 1;
        }
    }
    let same = |a: &RawLog, b: &RawLog| {
        a.log_index == b.log_index
            && a.address == b.address
            && a.topics == b.topics
            && a.data == b.data
            && a.block_hash == b.block_hash
    };
    for (i, exp) in expected.iter().enumerate() {
        match logs.get(i) {
            Some(got) if same(got, exp) => {}
            Some(got) if got.log_index == exp.log_index => {
                return Err(format!("log {} differs from the receipts", exp.log_index));
            }
            _ => return Err(format!("log {} is missing", exp.log_index)),
        }
    }
    if let Some(extra) = logs.get(expected.len()) {
        return Err(format!("log {} is not in the receipts", extra.log_index));
    }
    Ok(())
}
