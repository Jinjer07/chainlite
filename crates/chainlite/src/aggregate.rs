//! Derived tables kept up to date with the events: token balances, sums and counts.
//!
//! An [`Aggregate`] is a set of rules "for each event `E`, add (or subtract) field `v`,
//! grouped by contract and field `g`". Rows change in the same transaction as the events,
//! so they are never out of step with them, and reorgs subtract what they remove.

use std::collections::{BTreeMap, HashMap};

use alloy_dyn_abi::DynSolValue;
use alloy_primitives::{Address, B256, I256, keccak256};
use serde::{Deserialize, Serialize};

use crate::abi::{FieldValue, Registry};
use crate::error::{Error, Result};
use crate::types::TypedEvent;

/// A derived table maintained during sync. Register it with
/// [`Builder::aggregate`](crate::Builder::aggregate), read it with
/// [`ChainLite::aggregate`](crate::ChainLite::aggregate).
///
/// Every row is keyed by the emitting contract and a group key (a field value, or nothing
/// for a per-contract total) and holds a count and a signed 256-bit sum.
///
/// ```
/// use chainlite::Aggregate;
/// // ERC-20 balances: +value for `to`, -value for `from`.
/// let balances = Aggregate::balances("Transfer");
/// // Number of transfers and volume sent per sender.
/// let sent = Aggregate::sum("sent", "Transfer", "value").by("from");
/// // Transfers per contract.
/// let transfers = Aggregate::count("transfers", "Transfer");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Aggregate {
    name: String,
    rules: Vec<Rule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Rule {
    event: String,
    group: Option<String>,
    /// `None`: only counts.
    value: Option<String>,
    negate: bool,
}

impl Aggregate {
    /// Token balances named `"balances"` from an ERC-20-style event with `from`, `to` and
    /// `value` fields: each event adds `value` to `to` and subtracts it from `from`. Read
    /// them with [`ChainLite::balance`](crate::ChainLite::balance).
    ///
    /// Balances are computed from the indexed history only: start the file at the token's
    /// deployment for true balances; otherwise they are changes since the first block, and
    /// may be negative.
    pub fn balances(event: &str) -> Self {
        Self::balances_with(event, "from", "to", "value")
    }

    /// [`balances`](Self::balances) for the [`sol!`](crate::sol)-declared event `E`.
    pub fn balances_of<E: TypedEvent>() -> Self {
        Self::balances(&E::abi().name)
    }

    /// [`balances`](Self::balances) with other field names, e.g. `arg0`, `arg1`, `arg2`
    /// for a short signature.
    pub fn balances_with(event: &str, from: &str, to: &str, value: &str) -> Self {
        let rule = |group: &str, negate| Rule {
            event: event.to_string(),
            group: Some(group.to_string()),
            value: Some(value.to_string()),
            negate,
        };
        Self {
            name: "balances".into(),
            rules: vec![rule(to, false), rule(from, true)],
        }
    }

    /// The sum of an integer field of `event` (and the number of events), per contract;
    /// add [`by`](Self::by) to group by a field.
    pub fn sum(name: &str, event: &str, value: &str) -> Self {
        Self {
            name: name.into(),
            rules: vec![Rule {
                event: event.into(),
                group: None,
                value: Some(value.into()),
                negate: false,
            }],
        }
    }

    /// The number of `event`s per contract; add [`by`](Self::by) to group by a field.
    pub fn count(name: &str, event: &str) -> Self {
        Self {
            name: name.into(),
            rules: vec![Rule {
                event: event.into(),
                group: None,
                value: None,
                negate: false,
            }],
        }
    }

    /// Groups a [`sum`](Self::sum) or [`count`](Self::count) by a field (a single-word
    /// value: address, integer, bool, `bytesN`).
    pub fn by(mut self, field: &str) -> Self {
        for r in &mut self.rules {
            if r.group.is_none() {
                r.group = Some(field.into());
            }
        }
        self
    }

    /// Renames the table (e.g. to keep balances of two different events apart).
    pub fn named(mut self, name: &str) -> Self {
        self.name = name.into();
        self
    }

    /// The table's name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// One row of an aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct AggregateRow {
    /// Contract that emitted the events.
    pub contract: Address,
    /// The group key as an ABI word (zero for per-contract totals).
    pub key: B256,
    /// Number of events counted (for balances: transfers in plus out).
    pub count: u64,
    /// Sum of the values (for balances: the balance).
    pub sum: I256,
}

impl AggregateRow {
    /// The group key read as an address (for keys such as `from` or `to`).
    pub fn key_address(&self) -> Address {
        Address::from_word(self.key)
    }
}

/// Aggregates resolved against a registry: rules by event selector.
#[derive(Debug, Default)]
pub(crate) struct AggSet {
    pub defs: Vec<Aggregate>,
    by_sel: HashMap<B256, Vec<Resolved>>,
    /// Solidity type of the group field, by aggregate name.
    key_types: HashMap<String, String>,
}

#[derive(Debug)]
pub(crate) struct Resolved {
    pub prefix: [u8; 8],
    pub group: Option<usize>,
    value: Option<usize>,
    negate: bool,
}

/// Accumulated row changes: key → (count, sum).
pub(crate) type Deltas = BTreeMap<Vec<u8>, (i64, I256)>;

/// Row key: `keccak(name)[..8] ‖ contract(20) ‖ group(32)`.
pub(crate) fn prefix(name: &str) -> [u8; 8] {
    let mut p = [0u8; 8];
    p.copy_from_slice(&keccak256(name.as_bytes())[..8]);
    p
}

impl AggSet {
    /// Checks every rule against the watched events: the event must be watched, the fields
    /// must exist, values must be integers and groups single words.
    pub fn resolve(defs: Vec<Aggregate>, reg: &Registry) -> Result<Self> {
        let mut by_sel: HashMap<B256, Vec<Resolved>> = HashMap::new();
        let mut key_types = HashMap::new();
        let mut names = std::collections::HashSet::new();
        for def in &defs {
            if !names.insert(def.name.as_str()) {
                return Err(Error::Config(format!(
                    "two aggregates are named `{}`; rename one with Aggregate::named",
                    def.name
                )));
            }
            for rule in &def.rules {
                let mut found = false;
                for spec in reg.specs_named(&rule.event) {
                    found = true;
                    let field = |f: &str| {
                        spec.field_index(f).map(usize::from).ok_or_else(|| {
                            Error::Config(format!(
                                "aggregate `{}`: `{}` has no field `{f}` (it is `{}`)",
                                def.name,
                                rule.event,
                                spec.canonical()
                            ))
                        })
                    };
                    let group = rule.group.as_deref().map(field).transpose()?;
                    let value = rule.value.as_deref().map(field).transpose()?;
                    if let Some(v) = value {
                        let ty = spec.field_type(v);
                        let integer = ty.starts_with("uint") || ty.starts_with("int");
                        if !integer || ty.ends_with(']') {
                            return Err(Error::Config(format!(
                                "aggregate `{}`: field `{}` of `{}` is `{ty}`, not an integer",
                                def.name,
                                rule.value.as_deref().unwrap_or_default(),
                                rule.event
                            )));
                        }
                    }
                    if let Some(g) = group {
                        let ty = spec.field_type(g);
                        let dynamic = ty == "string"
                            || ty == "bytes"
                            || ty.ends_with(']')
                            || ty.starts_with("tuple");
                        if dynamic {
                            return Err(Error::Config(format!(
                                "aggregate `{}`: cannot group by `{ty}` field `{}`",
                                def.name,
                                rule.group.as_deref().unwrap_or_default()
                            )));
                        }
                    }
                    if let Some(g) = group {
                        key_types
                            .entry(def.name.clone())
                            .or_insert_with(|| spec.field_type(g).to_string());
                    }
                    by_sel.entry(spec.selector).or_default().push(Resolved {
                        prefix: prefix(&def.name),
                        group,
                        value,
                        negate: rule.negate,
                    });
                }
                if !found {
                    return Err(Error::Config(format!(
                        "aggregate `{}`: event `{}` is not watched",
                        def.name, rule.event
                    )));
                }
            }
        }
        Ok(Self {
            defs,
            by_sel,
            key_types,
        })
    }

    /// Adds (`sign` 1) or removes (`sign` -1) one decoded event's contribution.
    pub fn add(
        &self,
        deltas: &mut Deltas,
        address: Address,
        selector: &B256,
        fields: &[(String, DynSolValue)],
        sign: i64,
    ) {
        let Some(rules) = self.by_sel.get(selector) else {
            return;
        };
        for r in rules {
            add_one(r, deltas, address, fields, sign);
        }
    }

    /// The rules of aggregate `name`, with the event they apply to.
    pub fn rules_of(&self, name: &str) -> Vec<(B256, &Resolved)> {
        let p = prefix(name);
        let mut out: Vec<(B256, &Resolved)> = self
            .by_sel
            .iter()
            .flat_map(|(sel, rules)| rules.iter().filter(|r| r.prefix == p).map(|r| (*sel, r)))
            .collect();
        out.sort_by_key(|(sel, r)| (*sel, r.group, r.negate));
        out
    }
}

/// Adds one rule's contribution of one event.
pub(crate) fn add_one(
    r: &Resolved,
    deltas: &mut Deltas,
    address: Address,
    fields: &[(String, DynSolValue)],
    sign: i64,
) {
    let group = match r.group {
        Some(g) => match fields.get(g).and_then(|(_, v)| v.to_word().ok()) {
            Some(w) => w,
            None => return,
        },
        None => B256::ZERO,
    };
    let value = match r.value {
        Some(v) => match fields.get(v).map(|(_, v)| v) {
            Some(DynSolValue::Uint(u, _)) => I256::from_raw(*u),
            Some(DynSolValue::Int(i, _)) => *i,
            _ => return,
        },
        None => I256::ZERO,
    };
    let value = if r.negate != (sign < 0) {
        value.wrapping_neg()
    } else {
        value
    };
    let mut key = Vec::with_capacity(60);
    key.extend_from_slice(&r.prefix);
    key.extend_from_slice(address.as_slice());
    key.extend_from_slice(group.as_slice());
    let e = deltas.entry(key).or_insert((0, I256::ZERO));
    e.0 += sign;
    e.1 = e.1.wrapping_add(value);
}

/// Row value: `count(i64 BE) ‖ sum(I256 BE, two's complement)`.
pub(crate) fn encode_row(count: i64, sum: I256) -> [u8; 40] {
    let mut v = [0u8; 40];
    v[..8].copy_from_slice(&count.to_be_bytes());
    v[8..].copy_from_slice(&sum.to_be_bytes::<32>());
    v
}

pub(crate) fn decode_row(v: &[u8]) -> Result<(i64, I256)> {
    if v.len() != 40 {
        return Err(Error::Storage("corrupted aggregate row".into()));
    }
    let mut c = [0u8; 8];
    c.copy_from_slice(&v[..8]);
    let mut s = [0u8; 32];
    s.copy_from_slice(&v[8..]);
    Ok((i64::from_be_bytes(c), I256::from_be_bytes(s)))
}

pub(crate) fn row_from(key: &[u8], value: &[u8]) -> Result<AggregateRow> {
    if key.len() != 60 {
        return Err(Error::Storage("corrupted aggregate key".into()));
    }
    let (count, sum) = decode_row(value)?;
    Ok(AggregateRow {
        contract: Address::from_slice(&key[8..28]),
        key: B256::from_slice(&key[28..60]),
        count: u64::try_from(count).unwrap_or(0),
        sum,
    })
}

impl AggSet {
    /// Definitions of a file opened read-only: enough to read rows, not to update them.
    pub fn unresolved(defs: Vec<Aggregate>) -> Self {
        Self {
            defs,
            by_sel: HashMap::new(),
            key_types: HashMap::new(),
        }
    }
}

/// Reads an aggregate. Made by [`ChainLite::aggregate`](crate::ChainLite::aggregate).
#[must_use = "a query does nothing until get, all or top is called"]
pub struct AggregateQuery<'a> {
    shared: &'a crate::builder::Shared,
    name: String,
    contract: Option<Address>,
}

impl std::fmt::Debug for AggregateQuery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregateQuery")
            .field("name", &self.name)
            .field("contract", &self.contract)
            .finish()
    }
}

impl<'a> AggregateQuery<'a> {
    pub(crate) fn new(shared: &'a crate::builder::Shared, name: &str) -> Self {
        Self {
            shared,
            name: name.to_string(),
            contract: None,
        }
    }

    /// Only rows of events emitted by `contract`.
    pub fn contract(mut self, contract: Address) -> Self {
        self.contract = Some(contract);
        self
    }

    fn check(&self) -> Result<()> {
        if self.shared.aggs.defs.iter().any(|a| a.name == self.name) {
            Ok(())
        } else {
            Err(Error::Config(format!(
                "no aggregate named `{}`; register it with Builder::aggregate",
                self.name
            )))
        }
    }

    fn check_ungrouped(&self) -> Result<()> {
        self.check()?;
        let mut defs = self.shared.aggs.defs.iter();
        if defs.any(|a| a.name == self.name && a.rules.iter().any(|r| r.group.is_some())) {
            return Err(Error::Config(format!(
                "aggregate `{}` is grouped by a field and has no per-contract total; use get, all or top",
                self.name
            )));
        }
        Ok(())
    }

    /// Solidity type of the group key, e.g. `address`; `None` for per-contract totals.
    pub fn key_type(&self) -> Option<&str> {
        self.shared
            .aggs
            .key_types
            .get(&self.name)
            .map(String::as_str)
    }

    /// The row of one group key, e.g. a holder's address. Needs [`contract`](Self::contract)
    /// when the aggregate covers several contracts.
    pub fn get(&self, key: impl FieldValue) -> Result<Option<AggregateRow>> {
        self.check()?;
        let key = key.to_word().map_err(Error::InvalidValue)?;
        match self.contract {
            Some(c) => self.shared.store.aggregate_row(&self.name, c, key),
            None => {
                let rows: Vec<AggregateRow> = self
                    .shared
                    .store
                    .aggregate_rows(&self.name, None)?
                    .into_iter()
                    .filter(|r| r.key == key)
                    .collect();
                match rows.len() {
                    0 => Ok(None),
                    1 => Ok(rows.into_iter().next()),
                    _ => Err(Error::Config(format!(
                        "aggregate `{}` has this key for several contracts; pick one with .contract()",
                        self.name
                    ))),
                }
            }
        }
    }

    /// The row of `key` as it was at the end of block `block`: the current row minus the
    /// events stored above it. Needs [`contract`](Self::contract). The group field must be
    /// `indexed` (as `from` and `to` of ERC-20 `Transfer` are), so the events are found
    /// through its index. Below the file's first block this is `None`, the start of the
    /// indexed history; above the last synced block it is the current row.
    ///
    /// ```no_run
    /// # fn run(db: chainlite::ChainLite) -> chainlite::Result<()> {
    /// use chainlite::address;
    /// let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    /// let holder = address!("0x28C6c06298d514Db089934071355E5743bf21d60");
    /// let then = db.aggregate("balances").contract(usdc).get_at(holder, 21_000_000)?;
    /// # Ok(()) }
    /// ```
    pub fn get_at(&self, key: impl FieldValue, block: u64) -> Result<Option<AggregateRow>> {
        self.check()?;
        let key = key.to_word().map_err(Error::InvalidValue)?;
        let contract = self
            .contract
            .ok_or_else(|| Error::Config("get_at needs .contract(address)".into()))?;
        self.shared.store.aggregate_row_at(
            &self.shared.registry,
            &self.shared.aggs,
            &self.name,
            contract,
            key,
            block,
        )
    }

    /// [`total`](Self::total) at the end of block `block`; see [`get_at`](Self::get_at).
    pub fn total_at(&self, block: u64) -> Result<Option<AggregateRow>> {
        self.check_ungrouped()?;
        self.get_at(B256::ZERO, block)
    }

    /// The per-contract total of an aggregate without [`by`](Aggregate::by).
    pub fn total(&self) -> Result<Option<AggregateRow>> {
        self.check_ungrouped()?;
        self.get(B256::ZERO)
    }

    /// Every row, ordered by contract and key.
    pub fn all(&self) -> Result<Vec<AggregateRow>> {
        self.check()?;
        self.shared.store.aggregate_rows(&self.name, self.contract)
    }

    /// The `n` rows with the largest sums (for balances: the largest holders), largest
    /// first. Reads every row.
    pub fn top(&self, n: usize) -> Result<Vec<AggregateRow>> {
        let mut rows = self.all()?;
        rows.sort_by(|a, b| b.sum.cmp(&a.sum).then(b.count.cmp(&a.count)));
        rows.truncate(n);
        Ok(rows)
    }

    /// The `n` rows with the most events, most first.
    pub fn most_frequent(&self, n: usize) -> Result<Vec<AggregateRow>> {
        let mut rows = self.all()?;
        rows.sort_by(|a, b| b.count.cmp(&a.count).then(b.sum.cmp(&a.sum)));
        rows.truncate(n);
        Ok(rows)
    }
}
