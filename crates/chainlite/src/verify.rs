//! Verification of logs against a trusted block header (`verify` feature).
//!
//! For every block the synchroniser stores, the header comes from a trusted source (a local
//! [Helios](https://github.com/a16z/helios) node, which checks headers against the beacon
//! chain, or on Base and Optimism against the sequencer's signature). The logs come from the ordinary RPC and are accepted only if:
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

use alloy_consensus::proofs::ordered_trie_root_with_encoder;
use alloy_consensus::{Eip658Value, Receipt};
use alloy_primitives::bytes::BufMut;
use alloy_primitives::{B256, Log};
use alloy_rlp::{Encodable, Header};

use crate::abi::Registry;
use crate::types::{BlockHeader, BlockReceipt, RawLog};

/// Transaction type of OP Stack deposits (Base, Optimism).
const OP_DEPOSIT: u8 = 0x7e;
/// Pre-Nitro transactions of Arbitrum One: encoded like legacy ones.
const ARBITRUM_LEGACY: u8 = 0x78;

/// Root of the receipts trie of a block, as in its header's `receiptsRoot`.
///
/// Types of Ethereum, Arbitrum and OP Stack networks (Base, Optimism) are known. Any other
/// type is encoded the standard way: if that is wrong for it, the root differs and the block
/// is rejected.
pub fn receipts_root(receipts: &[BlockReceipt]) -> B256 {
    ordered_trie_root_with_encoder(receipts, |r, buf| {
        if !matches!(r.tx_type, 0 | ARBITRUM_LEGACY) {
            buf.put_u8(r.tx_type);
        }
        let receipt = Receipt {
            status: Eip658Value::Eip658(r.success),
            cumulative_gas_used: r.cumulative_gas_used,
            logs: r
                .logs
                .iter()
                .map(|l| Log::new_unchecked(l.address, l.topics.clone(), l.data.clone()))
                .collect(),
        };
        // Deposits hash two more fields, but only since the Canyon upgrade, which also
        // introduced the version. Before it the nonce was reported and not hashed.
        let deposit = match (r.tx_type, r.deposit_nonce, r.deposit_receipt_version) {
            (OP_DEPOSIT, Some(nonce), Some(version)) => Some((nonce, version)),
            _ => None,
        };
        let mut payload_length = receipt.rlp_encoded_fields_length_with_bloom(&r.logs_bloom);
        if let Some((nonce, version)) = deposit {
            payload_length += nonce.length() + version.length();
        }
        Header {
            list: true,
            payload_length,
        }
        .encode(buf);
        receipt.rlp_encode_fields_with_bloom(&r.logs_bloom, buf);
        if let Some((nonce, version)) = deposit {
            nonce.encode(buf);
            version.encode(buf);
        }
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
    let root = receipts_root(receipts);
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
