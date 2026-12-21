//! Byte layouts of index keys. All integers are big-endian, so byte order == numeric order.

use alloy_primitives::B256;

/// `selector(32) ‖ block(8) ‖ log_index(8)`
pub(crate) fn event_key(sel: &B256, block: u64, log_index: u64) -> Vec<u8> {
    let mut k = event_prefix(sel);
    k.extend_from_slice(&block.to_be_bytes());
    k.extend_from_slice(&log_index.to_be_bytes());
    k
}

pub(crate) fn event_prefix(sel: &B256) -> Vec<u8> {
    let mut k = Vec::with_capacity(48);
    k.extend_from_slice(sel.as_slice());
    k
}

/// `selector(32) ‖ field(1) ‖ word(32) ‖ block(8) ‖ log_index(8)`
pub(crate) fn field_key(sel: &B256, field: u8, word: &B256, block: u64, log_index: u64) -> Vec<u8> {
    let mut k = field_prefix(sel, field, word);
    k.extend_from_slice(&block.to_be_bytes());
    k.extend_from_slice(&log_index.to_be_bytes());
    k
}

pub(crate) fn field_prefix(sel: &B256, field: u8, word: &B256) -> Vec<u8> {
    let mut k = Vec::with_capacity(81);
    k.extend_from_slice(sel.as_slice());
    k.push(field);
    k.extend_from_slice(word.as_slice());
    k
}

/// The `(block, log_index)` stored in the last 16 bytes of any index key.
pub(crate) fn tail_key(key: &[u8]) -> (u64, u64) {
    let n = key.len();
    let mut b = [0u8; 8];
    let mut i = [0u8; 8];
    b.copy_from_slice(&key[n - 16..n - 8]);
    i.copy_from_slice(&key[n - 8..]);
    (u64::from_be_bytes(b), u64::from_be_bytes(i))
}
