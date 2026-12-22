//! Lazy index scans: keys come out in order, one at a time, and nothing past the last one
//! needed is read.

use alloy_primitives::B256;
use redb::{OwnedRange, ReadOnlyTable, ReadTransaction, ReadableTable};

use super::{EVENTS, IDX_EVENT, IDX_FIELD, keys, topics_of};
use crate::abi::EventSpec;
use crate::error::Result;

/// `(block, log_index)` of an event.
pub(super) type Key = (u64, u64);

type Index = ReadOnlyTable<&'static [u8], ()>;

fn after(k: Key) -> Option<Key> {
    match k.1.checked_add(1) {
        Some(i) => Some((k.0, i)),
        None => k.0.checked_add(1).map(|b| (b, 0)),
    }
}

fn before(k: Key) -> Option<Key> {
    match k.1.checked_sub(1) {
        Some(i) => Some((k.0, i)),
        None => k.0.checked_sub(1).map(|b| (b, u64::MAX)),
    }
}

fn range(t: &Index, prefix: &[u8], lo: Key, hi: Key) -> Result<OwnedRange<&'static [u8], ()>> {
    let key = |k: Key| {
        let mut v = prefix.to_vec();
        v.extend_from_slice(&k.0.to_be_bytes());
        v.extend_from_slice(&k.1.to_be_bytes());
        v
    };
    Ok(t.range_owned(key(lo).as_slice()..=key(hi).as_slice())?)
}

fn step(r: &mut OwnedRange<&'static [u8], ()>, reverse: bool) -> Result<Option<Key>> {
    let item = if reverse { r.next_back() } else { r.next() };
    Ok(match item {
        Some(item) => Some(keys::tail_key(item?.0.value())),
        None => None,
    })
}

/// The events of one signature, optionally with given values of indexed fields.
pub(super) enum Scan<'a> {
    /// Walks one index range.
    Walk(OwnedRange<&'static [u8], ()>),
    /// Intersects several: each one in turn jumps to the candidate of the others, so the
    /// cost follows the rarest value, not the most common one.
    Intersect {
        index: Index,
        prefixes: Vec<Vec<u8>>,
        /// Keys still to visit; `None` when done.
        left: Option<(Key, Key)>,
    },
    /// Walks all events of the signature and reads each to compare its fields: for blocks
    /// that `idx_field` does not cover yet.
    Filter {
        walk: OwnedRange<&'static [u8], ()>,
        events: ReadOnlyTable<(u64, u64), &'static [u8]>,
        spec: &'a EventSpec,
        fields: Vec<(u8, B256)>,
    },
    /// Two scans, the first one of lower blocks than the second.
    Both(Box<[Scan<'a>; 2]>),
}

impl<'a> Scan<'a> {
    /// `fields`: position and value of each condition; every field must be always indexed.
    /// `blocks`: first and last. `tail`: the first block `idx_field` does not cover, if any.
    pub fn new(
        txn: &ReadTransaction,
        spec: &'a EventSpec,
        fields: &[(u8, B256)],
        blocks: (u64, u64),
        tail: Option<u64>,
    ) -> Result<Self> {
        let sel = &spec.selector;
        if let Some(tail) = tail.filter(|t| !fields.is_empty() && *t <= blocks.1) {
            let (lo, hi) = ((blocks.0.max(tail), 0), (blocks.1, u64::MAX));
            let filter = Self::Filter {
                walk: range(
                    &txn.open_table(IDX_EVENT)?,
                    &keys::event_prefix(sel),
                    lo,
                    hi,
                )?,
                events: txn.open_table(EVENTS)?,
                spec,
                fields: fields.to_vec(),
            };
            if tail <= blocks.0 {
                return Ok(filter);
            }
            let indexed = Self::new(txn, spec, fields, (blocks.0, tail - 1), None)?;
            return Ok(Self::Both(Box::new([indexed, filter])));
        }
        let (lo, hi) = ((blocks.0, 0), (blocks.1, u64::MAX));
        Ok(match fields {
            [] => {
                let t = txn.open_table(IDX_EVENT)?;
                Self::Walk(range(&t, &keys::event_prefix(sel), lo, hi)?)
            }
            [(f, w)] => {
                let t = txn.open_table(IDX_FIELD)?;
                Self::Walk(range(&t, &keys::field_prefix(sel, *f, w), lo, hi)?)
            }
            many => Self::Intersect {
                index: txn.open_table(IDX_FIELD)?,
                prefixes: many
                    .iter()
                    .map(|(f, w)| keys::field_prefix(sel, *f, w))
                    .collect(),
                left: Some((lo, hi)),
            },
        })
    }

    pub fn next(&mut self, reverse: bool) -> Result<Option<Key>> {
        match self {
            Self::Walk(r) => step(r, reverse),
            Self::Filter {
                walk,
                events,
                spec,
                fields,
            } => {
                while let Some(k) = step(walk, reverse)? {
                    let Some(v) = events.get(k)? else { continue };
                    let words = spec.index_words(&topics_of(v.value())?);
                    if fields.iter().all(|f| words.contains(f)) {
                        return Ok(Some(k));
                    }
                }
                Ok(None)
            }
            Self::Both(scans) => {
                let [low, high] = &mut **scans;
                let (first, second) = if reverse { (high, low) } else { (low, high) };
                match first.next(reverse)? {
                    Some(k) => Ok(Some(k)),
                    None => second.next(reverse),
                }
            }
            Self::Intersect {
                index,
                prefixes,
                left,
            } => {
                // `candidate` was found in the last `agreed` prefixes.
                let (mut candidate, mut agreed) = (None, 0);
                for prefix in prefixes.iter().cycle() {
                    let Some((lo, hi)) = *left else { break };
                    let Some(k) = step(&mut range(index, prefix, lo, hi)?, reverse)? else {
                        *left = None;
                        break;
                    };
                    agreed = if candidate == Some(k) { agreed + 1 } else { 1 };
                    candidate = Some(k);
                    *left = Some(if reverse { (lo, k) } else { (k, hi) });
                    if agreed == prefixes.len() {
                        *left = if reverse {
                            before(k).filter(|k| *k >= lo).map(|k| (lo, k))
                        } else {
                            after(k).filter(|k| *k <= hi).map(|k| (k, hi))
                        };
                        return Ok(candidate);
                    }
                }
                Ok(None)
            }
        }
    }
}
