//! The query builder.

use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};

use alloy_primitives::{Address, B256};

use crate::abi::FieldValue;
use crate::builder::Shared;
use crate::error::{Error, Result};
use crate::store::{IndexKind, Scan, event_key, field_key};
use crate::types::{Event, Typed, TypedEvent};

/// A query over stored events. Created by [`ChainLite::events`](crate::ChainLite::events).
///
/// Results are ordered by `(block_number, log_index)`, oldest first unless
/// [`newest_first`](Self::newest_first) is set. Queries read a consistent snapshot of the
/// file and never touch the network.
#[must_use = "a query does nothing until .all(), .first() or .count() is called"]
pub struct Query<'a> {
    shared: &'a Shared,
    name: Option<String>,
    /// Only this event signature (typed queries: the name alone may be overloaded).
    selector: Option<B256>,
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
            selector: None,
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
        let mut specs: Vec<_> = match &self.name {
            Some(name) => reg.specs_named(name).collect(),
            None => reg.all_specs().iter().collect(),
        };
        if let Some(sel) = self.selector {
            specs.retain(|s| s.selector == sel);
        }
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

/// A query over stored events of the [`sol!`](crate::sol)-declared type `E`. Created by
/// [`ChainLite::events_of`](crate::ChainLite::events_of); the methods are those of
/// [`Query`], the results are [`Typed<E>`].
#[must_use = "a query does nothing until .all(), .first() or .count() is called"]
pub struct TypedQuery<'a, E> {
    inner: Query<'a>,
    /// Parameter names as `E` declares them, and as the file stores them (they differ when
    /// the file watches a short signature such as `Transfer(address,address,uint256)`).
    names: Vec<(String, String)>,
    _event: PhantomData<fn() -> E>,
}

impl<'a, E: TypedEvent> TypedQuery<'a, E> {
    pub(crate) fn new(shared: &'a Shared) -> Self {
        let name = E::abi().name;
        let mut inner = Query::new(shared, Some(name.clone()));
        inner.selector = Some(E::SIGNATURE_HASH);
        let mut names = Vec::new();
        // The file must store this event with the `indexed` flags `E` declares, or its raw
        // logs would not decode as `E`.
        match (
            shared.registry.spec(&E::SIGNATURE_HASH),
            crate::abi::EventSpec::parse(&E::declaration()),
        ) {
            (_, Err(e)) => inner.error = Some(e),
            (None, _) => inner.error = Some(Error::UnknownEvent(E::SIGNATURE.to_string())),
            (Some(stored), Ok(declared)) => {
                if let Some(flags) = stored.indexed_flags()
                    && Some(flags) != declared.indexed_flags()
                {
                    inner.error = Some(Error::Config(format!(
                        "`{name}` is watched as `{}`; the type declares other `indexed` parameters",
                        stored.canonical()
                    )));
                }
                for i in 0..=u8::MAX {
                    match (declared.field_name(i), stored.field_name(i)) {
                        (Some(d), Some(s)) => names.push((d.to_string(), s.to_string())),
                        _ => break,
                    }
                }
            }
        }
        Self {
            inner,
            names,
            _event: PhantomData,
        }
    }

    /// See [`Query::contract`].
    pub fn contract(self, address: Address) -> Self {
        self.map(|q| q.contract(address))
    }

    /// See [`Query::blocks`].
    pub fn blocks(self, range: impl RangeBounds<u64>) -> Self {
        self.map(|q| q.blocks(range))
    }

    /// See [`Query::where_eq`]; `field` is the parameter name in the declaration.
    pub fn where_eq(self, field: &str, value: impl FieldValue) -> Self {
        let stored = self
            .names
            .iter()
            .find(|(d, _)| d == field)
            .map_or_else(|| field.to_string(), |(_, s)| s.clone());
        self.map(|q| q.where_eq(&stored, value))
    }

    /// See [`Query::limit`].
    pub fn limit(self, n: usize) -> Self {
        self.map(|q| q.limit(n))
    }

    /// See [`Query::newest_first`].
    pub fn newest_first(self) -> Self {
        self.map(Query::newest_first)
    }

    /// Runs the query.
    pub fn all(self) -> Result<Vec<Typed<E>>> {
        self.inner.all()?.iter().map(Event::typed).collect()
    }

    /// The first matching event.
    pub fn first(self) -> Result<Option<Typed<E>>> {
        self.inner.first()?.as_ref().map(Event::typed).transpose()
    }

    /// Number of matching events.
    pub fn count(self) -> Result<usize> {
        self.inner.count()
    }

    fn map(self, f: impl FnOnce(Query<'a>) -> Query<'a>) -> Self {
        Self {
            inner: f(self.inner),
            names: self.names,
            _event: PhantomData,
        }
    }
}
