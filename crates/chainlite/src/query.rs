//! The query builder.

use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};

use alloy_primitives::{Address, B256};

use crate::abi::{EventSpec, FieldValue};
use crate::builder::Shared;
use crate::error::{Error, Result};
use crate::store::Selection;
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
    /// An address that one of the fields must hold.
    involving: Option<Address>,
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
            involving: None,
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
    /// is fast; conditions on several indexed fields cost as much as the rarest value. Other fields (e.g. `value` of an ERC-20 `Transfer`) work too, but every event in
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

    /// Only events with `address` in any of their `address` fields, each once: everything a
    /// wallet took part in, e.g. the transfers from it and to it. Events without such a field
    /// are left out; arrays and tuples are not searched. As fast as
    /// [`where_eq`](Self::where_eq) if the address fields are `indexed`.
    pub fn involving(mut self, address: Address) -> Self {
        self.involving = Some(address);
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
        let mut out = Vec::new();
        self.for_each(|ev| {
            out.push(ev);
            Ok::<_, Error>(())
        })?;
        Ok(out)
    }

    /// Passes the matching events to `f` one at a time, so a result of any size needs little
    /// memory. An error from `f` stops the query and is returned. Returns the number of
    /// events passed.
    ///
    /// All events come from one snapshot of the file. The sync goes on meanwhile, but online
    /// compaction waits for the query to end, and the sync then waits for the compaction.
    /// `f` may run other queries on the same database.
    ///
    /// ```no_run
    /// # fn run(db: chainlite::ChainLite) -> Result<(), Box<dyn std::error::Error>> {
    /// use std::io::Write;
    /// let mut out = std::io::BufWriter::new(std::fs::File::create("transfers.txt")?);
    /// db.events("Transfer").for_each(|ev| {
    ///     writeln!(out, "{} {:?}", ev.block_number, ev.uint("value"))?;
    ///     Ok::<_, Box<dyn std::error::Error>>(())
    /// })?;
    /// # Ok(()) }
    /// ```
    pub fn for_each<E: From<Error>>(
        self,
        mut f: impl FnMut(Event) -> std::result::Result<(), E>,
    ) -> std::result::Result<usize, E> {
        self.run(Some(&mut f))
    }

    /// The first matching event.
    pub fn first(mut self) -> Result<Option<Event>> {
        self.limit = Some(self.limit.map_or(1, |l| l.min(1)));
        Ok(self.all()?.into_iter().next())
    }

    /// Number of matching events. Reads only the index when every condition is on an
    /// `indexed` field.
    pub fn count(self) -> Result<usize> {
        self.run::<Error>(None)
    }

    /// Names of the fields the selected events can have, in declaration order, each once:
    /// the columns of a table of the results.
    pub fn field_names(&self) -> Result<Vec<String>> {
        Ok(self.fields()?.into_iter().map(|(name, _)| name).collect())
    }

    /// [`field_names`](Self::field_names) with the Solidity types; an empty one if events
    /// disagree.
    /// For the command-line tool; not part of the stable API.
    #[doc(hidden)]
    pub fn fields(&self) -> Result<Vec<(String, String)>> {
        let mut fields: Vec<(String, String)> = Vec::new();
        for (spec, _) in self.parts()? {
            for i in 0..=u8::MAX {
                let Some(name) = spec.field_name(i) else {
                    break;
                };
                let ty = spec.field_type(usize::from(i));
                match fields.iter_mut().find(|(n, _)| n == name) {
                    Some((_, t)) if t != ty => t.clear(),
                    Some(_) => {}
                    None => fields.push((name.to_string(), ty.to_string())),
                }
            }
        }
        Ok(fields)
    }

    /// The event signatures that can match, with the conditions by field position. With
    /// `involving`, a signature comes once per address field.
    #[allow(clippy::type_complexity)]
    fn parts(&self) -> Result<Vec<(&'a EventSpec, Vec<(u8, B256)>)>> {
        let reg = &self.shared.registry;
        let mut specs: Vec<&EventSpec> = match &self.name {
            Some(name) => reg.all_specs().iter().filter(|s| s.name == *name).collect(),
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
        let mut parts = Vec::new();
        for spec in specs {
            let conds: Option<Vec<(u8, B256)>> = self
                .eqs
                .iter()
                .map(|(field, word)| spec.field_index(field).map(|i| (i, *word)))
                .collect();
            // `None`: this event lacks one of the fields.
            if let Some(conds) = conds {
                parts.push((spec, conds));
            }
        }
        if parts.is_empty() {
            return Err(Error::UnknownField {
                event: self.name.clone().unwrap_or_else(|| "*".into()),
                field: self.eqs.first().map(|e| e.0.clone()).unwrap_or_default(),
            });
        }
        if let Some(address) = self.involving {
            let mut each = Vec::new();
            for (spec, conds) in parts {
                for i in 0..=u8::MAX {
                    if spec.field_name(i).is_none() {
                        break;
                    }
                    if spec.field_type(usize::from(i)) == "address" {
                        let mut conds = conds.clone();
                        conds.push((i, address.into_word()));
                        each.push((spec, conds));
                    }
                }
            }
            parts = each;
        }
        Ok(parts)
    }

    fn run<E: From<Error>>(
        mut self,
        f: Option<&mut dyn FnMut(Event) -> std::result::Result<(), E>>,
    ) -> std::result::Result<usize, E> {
        if let Some(e) = self.error.take() {
            return Err(e.into());
        }
        let parts = self.parts()?;
        if self.from > self.to {
            return Ok(0);
        }
        let selection = Selection {
            parts,
            contract: self.contract,
            blocks: (self.from, self.to),
            reverse: self.reverse,
            limit: self.limit,
        };
        self.shared
            .store
            .visit(&self.shared.registry, &selection, f)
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

    /// See [`Query::involving`].
    pub fn involving(self, address: Address) -> Self {
        self.map(|q| q.involving(address))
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

    /// See [`Query::for_each`].
    pub fn for_each<X: From<Error>>(
        self,
        mut f: impl FnMut(Typed<E>) -> std::result::Result<(), X>,
    ) -> std::result::Result<usize, X> {
        self.inner.for_each(|ev| f(ev.typed()?))
    }

    /// The first matching event.
    pub fn first(self) -> Result<Option<Typed<E>>> {
        self.inner.first()?.as_ref().map(Event::typed).transpose()
    }

    /// Number of matching events.
    pub fn count(self) -> Result<usize> {
        self.inner.count()
    }

    #[cfg(feature = "parquet")]
    pub(crate) fn into_inner(self) -> Query<'a> {
        self.inner
    }

    fn map(self, f: impl FnOnce(Query<'a>) -> Query<'a>) -> Self {
        Self {
            inner: f(self.inner),
            names: self.names,
            _event: PhantomData,
        }
    }
}
