//! The query builder.

use std::ops::{Bound, RangeBounds};

use alloy_primitives::{Address, B256};

use crate::abi::FieldValue;
use crate::builder::Shared;
use crate::error::{Error, Result};
use crate::store::{IndexKind, Scan, event_key, field_key};
use crate::types::Event;

/// A query over stored events. Created by [`ChainLite::events`](crate::ChainLite::events).
///
/// Results are ordered by `(block_number, log_index)`, oldest first unless
/// [`newest_first`](Self::newest_first) is set. Queries read a consistent snapshot of the
/// file and never touch the network.
#[must_use = "a query does nothing until .all(), .first() or .count() is called"]
pub struct Query<'a> {
    shared: &'a Shared,
    name: Option<String>,
    contract: Option<Address>,
    from: u64,
    to: u64,
    eqs: Vec<(String, B256)>,
    limit: Option<usize>,
    reverse: bool,
    error: Option<Error>,
}

impl<'a> Query<'a> {
    pub(crate) fn new(shared: &'a Shared, name: Option<String>) -> Self {
        Self {
            shared,
            name,
            contract: None,
            from: 0,
            to: u64::MAX,
            eqs: Vec::new(),
            limit: None,
            reverse: false,
            error: None,
        }
    }

    /// Only events emitted by this contract.
    pub fn contract(mut self, address: Address) -> Self {
        self.contract = Some(address);
        self
    }

    /// Only events in these blocks, e.g. `.blocks(21_000_000..=21_000_100)` or `.blocks(21_000_000..)`.
    pub fn blocks(mut self, range: impl RangeBounds<u64>) -> Self {
        self.from = match range.start_bound() {
            Bound::Included(&b) => b,
            Bound::Excluded(&b) => b.saturating_add(1),
            Bound::Unbounded => 0,
        };
        self.to = match range.end_bound() {
            Bound::Included(&b) => b,
            Bound::Excluded(&b) => match b.checked_sub(1) {
                Some(b) => b,
                None => {
                    self.from = 1; // empty range
                    0
                }
            },
            Bound::Unbounded => u64::MAX,
        };
        self
    }

    /// Only events whose field `field` equals `value`. Can be called several times (AND).
    ///
    /// Fields declared `indexed` (the log's topics) are looked up in an index, so the query
    /// is fast. Other fields (e.g. `value` of an ERC-20 `Transfer`) work too, but every event in
    /// the block range is decoded and compared — narrow it with [`blocks`](Self::blocks) or
    /// combine it with a condition on an indexed field. Values are compared as 32-byte words:
    /// `address`, `uintN`, `intN`, `bool`, `bytesN`; indexed `string`/`bytes` are stored as
    /// their keccak hash.
    pub fn where_eq(mut self, field: &str, value: impl FieldValue) -> Self {
        match value.to_word() {
            Ok(w) => self.eqs.push((field.to_string(), w)),
            Err(e) => {
                self.error
                    .get_or_insert(Error::InvalidValue(format!("{field}: {e}")));
            }
        }
        self
    }

    /// Returns at most `n` events.
    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    /// Newest events first.
    pub fn newest_first(mut self) -> Self {
        self.reverse = true;
        self
    }

    /// Runs the query.
    pub fn all(self) -> Result<Vec<Event>> {
        let limit = self.limit;
        self.run(limit)
    }

    /// The first matching event.
    pub fn first(self) -> Result<Option<Event>> {
        Ok(self.run(Some(1))?.into_iter().next())
    }

    /// Number of matching events.
    pub fn count(self) -> Result<usize> {
        let limit = self.limit;
        Ok(self.run(limit)?.len())
    }

    fn run(self, limit: Option<usize>) -> Result<Vec<Event>> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let reg = &self.shared.registry;
        let specs: Vec<_> = match &self.name {
            Some(name) => reg.specs_named(name).collect(),
            None => reg.all_specs().iter().collect(),
        };
        if let Some(name) = &self.name
            && specs.is_empty()
        {
            return Err(Error::UnknownEvent(name.clone()));
        }
        if self.from > self.to {
            return Ok(Vec::new());
        }

        let mut scans = Vec::new();
        for spec in specs {
            let mut conds = Vec::with_capacity(self.eqs.len());
            for (field, word) in &self.eqs {
                match spec.field_index(field) {
                    Some(i) => conds.push((i, *word)),
                    None => break,
                }
            }
            if conds.len() != self.eqs.len() {
                continue; // this event lacks one of the fields
            }
            let sel = spec.selector;
            let min_topics = self.shared.store.min_topics(&sel)?;
            // Use the index of the first condition on an indexed field; other conditions (and
            // conditions on non-indexed fields) are checked on the decoded events.
            let indexed = conds
                .iter()
                .find(|(fi, _)| spec.field_always_indexed(*fi, min_topics));
            scans.push(match indexed {
                Some(&(fi, w)) => Scan {
                    index: IndexKind::Field,
                    lo: field_key(&sel, fi, &w, self.from, 0),
                    hi: field_key(&sel, fi, &w, self.to, u64::MAX),
                },
                None => Scan {
                    index: IndexKind::Event,
                    lo: event_key(&sel, self.from, 0),
                    hi: event_key(&sel, self.to, u64::MAX),
                },
            });
        }
        if scans.is_empty() {
            let (field, _) = &self.eqs[0];
            return Err(Error::UnknownField {
                event: self.name.clone().unwrap_or_else(|| "*".into()),
                field: field.clone(),
            });
        }

        let contract = self.contract;
        let eqs = self.eqs;
        self.shared
            .store
            .collect(reg, &scans, self.reverse, limit, |ev| {
                contract.is_none_or(|c| ev.address == c)
                    && eqs
                        .iter()
                        .all(|(f, w)| ev.get(f).and_then(|v| v.as_word()) == Some(*w))
            })
    }
}
