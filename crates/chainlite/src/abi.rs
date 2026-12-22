//! Event signatures: parsing, decoding and the per-database registry.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use alloy_dyn_abi::{DynSolValue, EventExt};
use alloy_json_abi::Event as AbiEvent;
use alloy_primitives::{Address, B256, I256, U256};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::types::RawLog;

/// One parsed event signature.
#[derive(Debug, Clone)]
pub(crate) struct EventSpec {
    pub name: String,
    pub selector: B256,
    event: AbiEvent,
    /// `true` if the signature marks `indexed` params itself; otherwise indexed params are
    /// inferred from the topic count of each log (the first `topics.len() - 1` params).
    explicit_indexed: bool,
}

impl EventSpec {
    /// Accepts both `Transfer(address,address,uint256)` and
    /// `event Transfer(address indexed from, address indexed to, uint256 value)`.
    pub fn parse(signature: &str) -> Result<Self> {
        let s = signature.trim();
        let full = if s.starts_with("event ") {
            s.to_string()
        } else {
            format!("event {s}")
        };
        let invalid = |reason: String| Error::InvalidSignature {
            signature: signature.to_string(),
            reason,
        };
        let mut event = AbiEvent::parse(&full).map_err(|e| invalid(e.to_string()))?;
        if event.anonymous {
            return Err(invalid("anonymous events are not supported".into()));
        }
        let mut seen = HashSet::new();
        for (i, p) in event.inputs.iter_mut().enumerate() {
            if p.name.is_empty() {
                p.name = format!("arg{i}");
            }
            if !seen.insert(p.name.clone()) {
                return Err(invalid(format!("duplicate parameter name `{}`", p.name)));
            }
        }
        let explicit_indexed = event.inputs.iter().any(|p| p.indexed);
        Ok(Self {
            name: event.name.clone(),
            selector: event.selector(),
            event,
            explicit_indexed,
        })
    }

    pub fn field_index(&self, field: &str) -> Option<u8> {
        self.event
            .inputs
            .iter()
            .position(|p| p.name == field)
            .and_then(|i| u8::try_from(i).ok())
    }

    /// Solidity type of the parameter at `field`, e.g. `uint256`.
    pub fn field_type(&self, field: usize) -> &str {
        self.event.inputs.get(field).map_or("", |p| p.ty.as_str())
    }

    /// Name of the parameter at `field`.
    pub fn field_name(&self, field: u8) -> Option<&str> {
        self.event
            .inputs
            .get(usize::from(field))
            .map(|p| p.name.as_str())
    }

    /// The `indexed` flag of every parameter, if the signature states them.
    pub fn indexed_flags(&self) -> Option<Vec<bool>> {
        self.explicit_indexed
            .then(|| self.event.inputs.iter().map(|p| p.indexed).collect())
    }

    pub fn canonical(&self) -> String {
        let params: Vec<String> = self
            .event
            .inputs
            .iter()
            .map(|p| {
                format!(
                    "{}{} {}",
                    p.ty,
                    if p.indexed { " indexed" } else { "" },
                    p.name
                )
            })
            .collect();
        format!("{}({})", self.name, params.join(","))
    }

    fn resolved(&self, topics: usize) -> Cow<'_, AbiEvent> {
        if self.explicit_indexed {
            return Cow::Borrowed(&self.event);
        }
        let mut ev = self.event.clone();
        for p in ev.inputs.iter_mut().take(topics.saturating_sub(1)) {
            p.indexed = true;
        }
        Cow::Owned(ev)
    }

    /// Index entries of a log: `(field position, topic)` for every `indexed` parameter.
    /// Non-indexed parameters (the log's data) are not indexed, to keep the file small.
    pub fn index_words(&self, topics: &[B256]) -> Vec<(u8, B256)> {
        let ev = self.resolved(topics.len());
        ev.inputs
            .iter()
            .enumerate()
            .filter(|(_, p)| p.indexed)
            .zip(topics.iter().skip(1))
            .filter_map(|((i, _), t)| u8::try_from(i).ok().map(|i| (i, *t)))
            .collect()
    }

    /// Whether every stored log of this event has an index entry for `field`.
    /// For short signatures indexing is inferred per log, so it depends on the smallest
    /// topic count seen so far (`None`: no log stored yet).
    pub fn field_always_indexed(&self, field: u8, min_topics: Option<usize>) -> bool {
        let i = usize::from(field);
        if self.explicit_indexed {
            self.event.inputs.get(i).is_some_and(|p| p.indexed)
        } else {
            min_topics.is_some_and(|m| i + 1 < m)
        }
    }

    /// Decodes a log into `(name, value)` pairs in declaration order.
    pub fn decode(&self, topics: &[B256], data: &[u8]) -> Result<Vec<(String, DynSolValue)>> {
        let ev = self.resolved(topics.len());
        let decoded = ev
            .decode_log_parts(topics.iter().copied(), data)
            .map_err(|e| Error::Inconsistent(format!("cannot decode {}: {e}", self.name)))?;
        let mut indexed = decoded.indexed.into_iter();
        let mut body = decoded.body.into_iter();
        ev.inputs
            .iter()
            .map(|p| {
                let v = if p.indexed {
                    indexed.next()
                } else {
                    body.next()
                };
                v.map(|v| (p.name.clone(), v))
                    .ok_or_else(|| Error::Inconsistent(format!("missing value for {}", p.name)))
            })
            .collect()
    }
}

/// What the user asked to watch, persisted in `meta` so a file can be reopened offline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WatchSpec {
    pub address: Address,
    pub signatures: Vec<String>,
}

/// All event specs and watched (contract, event) pairs of one database.
#[derive(Debug)]
pub(crate) struct Registry {
    specs: Vec<EventSpec>,
    by_selector: HashMap<B256, usize>,
    pairs: HashSet<(Address, B256)>,
    addresses: Vec<Address>,
    selectors: Vec<B256>,
}

impl Registry {
    pub fn new(watches: &[WatchSpec]) -> Result<Self> {
        let mut specs: Vec<EventSpec> = Vec::new();
        let mut by_selector = HashMap::new();
        let mut pairs = HashSet::new();
        for w in watches {
            for sig in &w.signatures {
                let spec = EventSpec::parse(sig)?;
                let sel = spec.selector;
                if let Some(&i) = by_selector.get(&sel) {
                    let existing: &EventSpec = &specs[i];
                    if existing.canonical() != spec.canonical() {
                        return Err(Error::Config(format!(
                            "event {} is declared twice with different parameter names or indexing",
                            spec.name
                        )));
                    }
                } else {
                    by_selector.insert(sel, specs.len());
                    specs.push(spec);
                }
                pairs.insert((w.address, sel));
            }
        }
        if pairs.is_empty() {
            return Err(Error::Config(
                "nothing to watch: call .watch(address, [events])".into(),
            ));
        }
        let mut addresses: Vec<Address> = pairs.iter().map(|(a, _)| *a).collect();
        addresses.sort();
        addresses.dedup();
        let mut selectors: Vec<B256> = by_selector.keys().copied().collect();
        selectors.sort();
        Ok(Self {
            specs,
            by_selector,
            pairs,
            addresses,
            selectors,
        })
    }

    pub fn addresses(&self) -> &[Address] {
        &self.addresses
    }

    pub fn selectors(&self) -> &[B256] {
        &self.selectors
    }

    pub fn spec(&self, selector: &B256) -> Option<&EventSpec> {
        self.by_selector.get(selector).map(|&i| &self.specs[i])
    }

    pub fn specs_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a EventSpec> + 'a {
        self.specs.iter().filter(move |s| s.name == name)
    }

    pub fn all_specs(&self) -> &[EventSpec] {
        &self.specs
    }

    /// Watched (contract, event selector) pairs.
    #[cfg_attr(not(feature = "verify"), allow(dead_code))]
    pub fn pairs(&self) -> impl Iterator<Item = (Address, B256)> + '_ {
        self.pairs.iter().copied()
    }

    /// Each watched (contract, selector) pair with the canonical form of its event, which
    /// changes when parameter names or indexing change.
    pub fn pair_specs(&self) -> BTreeMap<(Address, B256), String> {
        self.pairs
            .iter()
            .map(|&(a, s)| {
                let c = self.spec(&s).map(EventSpec::canonical).unwrap_or_default();
                ((a, s), c)
            })
            .collect()
    }

    /// Whether a log belongs to a watched (contract, event) pair.
    pub fn accepts(&self, log: &RawLog) -> bool {
        log.topics
            .first()
            .is_some_and(|t0| self.pairs.contains(&(log.address, *t0)))
    }
}

/// A value that can be compared with an event field in [`Query::where_eq`](crate::Query::where_eq).
///
/// Values are compared as 32-byte ABI words, the same encoding Ethereum uses for topics:
/// addresses are left-padded, integers are big-endian.
pub trait FieldValue {
    /// Encodes the value as a 32-byte ABI word.
    fn to_word(&self) -> std::result::Result<B256, String>;
}

impl FieldValue for Address {
    fn to_word(&self) -> std::result::Result<B256, String> {
        Ok(self.into_word())
    }
}
impl FieldValue for B256 {
    fn to_word(&self) -> std::result::Result<B256, String> {
        Ok(*self)
    }
}
impl FieldValue for U256 {
    fn to_word(&self) -> std::result::Result<B256, String> {
        Ok(B256::from(self.to_be_bytes::<32>()))
    }
}
impl FieldValue for I256 {
    fn to_word(&self) -> std::result::Result<B256, String> {
        Ok(B256::from(self.to_be_bytes::<32>()))
    }
}
impl FieldValue for bool {
    fn to_word(&self) -> std::result::Result<B256, String> {
        U256::from(*self as u8).to_word()
    }
}
macro_rules! uint_field {
    ($($t:ty),*) => {$(
        impl FieldValue for $t {
            fn to_word(&self) -> std::result::Result<B256, String> { U256::from(*self).to_word() }
        }
    )*};
}
uint_field!(u8, u16, u32, u64, u128, usize);
macro_rules! int_field {
    ($($t:ty),*) => {$(
        impl FieldValue for $t {
            fn to_word(&self) -> std::result::Result<B256, String> {
                I256::try_from(*self as i128).map_err(|e| e.to_string())?.to_word()
            }
        }
    )*};
}
int_field!(i8, i16, i32, i64, i128);
impl FieldValue for DynSolValue {
    fn to_word(&self) -> std::result::Result<B256, String> {
        self.as_word()
            .ok_or_else(|| "only single-word values (no strings/arrays) can be compared".into())
    }
}
/// Parses `0x…` addresses (40 hex digits), `0x…` 32-byte words, decimal / hex integers, negative
/// decimal integers, `true` and `false`.
impl FieldValue for str {
    fn to_word(&self) -> std::result::Result<B256, String> {
        let s = self.trim();
        if let Ok(a) = s.parse::<Address>() {
            return Ok(a.into_word());
        }
        if let Ok(w) = s.parse::<B256>() {
            return Ok(w);
        }
        if let Ok(b) = s.parse::<bool>() {
            return b.to_word();
        }
        if s.len() > 1
            && s.starts_with('-')
            && let Ok(i) = I256::from_dec_str(s)
        {
            return i.to_word();
        }
        s.parse::<U256>()
            .map(|u| B256::from(u.to_be_bytes::<32>()))
            .map_err(|_| format!("cannot parse `{s}`"))
    }
}
impl FieldValue for String {
    fn to_word(&self) -> std::result::Result<B256, String> {
        self.as_str().to_word()
    }
}
impl<T: FieldValue + ?Sized> FieldValue for &T {
    fn to_word(&self) -> std::result::Result<B256, String> {
        (**self).to_word()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;

    #[test]
    fn short_signature_infers_indexed_from_topics() {
        let spec = EventSpec::parse("Transfer(address,address,uint256)").unwrap();
        assert_eq!(spec.name, "Transfer");
        let from = address!("0x1111111111111111111111111111111111111111");
        let to = address!("0x2222222222222222222222222222222222222222");
        let topics = [spec.selector, from.into_word(), to.into_word()];
        let data = U256::from(5).to_be_bytes::<32>();
        let fields = spec.decode(&topics, &data).unwrap();
        assert_eq!(fields[0], ("arg0".into(), DynSolValue::Address(from)));
        assert_eq!(fields[1], ("arg1".into(), DynSolValue::Address(to)));
        assert_eq!(
            fields[2],
            ("arg2".into(), DynSolValue::Uint(U256::from(5), 256))
        );
    }

    #[test]
    fn full_signature_keeps_names() {
        let spec = EventSpec::parse(
            "event Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_eq!(spec.field_index("to"), Some(1));
        assert_eq!(
            spec.selector,
            EventSpec::parse("Transfer(address,address,uint256)")
                .unwrap()
                .selector
        );
    }

    #[test]
    fn only_indexed_params_get_index_words() {
        let full = EventSpec::parse(
            "event Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let topics = [full.selector, B256::repeat_byte(1), B256::repeat_byte(2)];
        assert_eq!(
            full.index_words(&topics),
            vec![(0, B256::repeat_byte(1)), (1, B256::repeat_byte(2))]
        );
        assert!(full.field_always_indexed(1, None));
        assert!(!full.field_always_indexed(2, Some(3)));

        // Short form: inferred per log; ERC-721 logs carry the third param as a topic.
        let short = EventSpec::parse("Transfer(address,address,uint256)").unwrap();
        let erc721 = [
            short.selector,
            B256::repeat_byte(1),
            B256::repeat_byte(2),
            B256::repeat_byte(3),
        ];
        assert_eq!(short.index_words(&erc721).len(), 3);
        assert_eq!(short.index_words(&topics).len(), 2);
        assert!(short.field_always_indexed(2, Some(4)));
        assert!(!short.field_always_indexed(2, Some(3)));
        assert!(!short.field_always_indexed(0, None));
    }

    #[test]
    fn str_values() {
        let a = address!("0x2222222222222222222222222222222222222222");
        assert_eq!(
            "0x2222222222222222222222222222222222222222"
                .to_word()
                .unwrap(),
            a.into_word()
        );
        assert_eq!("42".to_word().unwrap(), U256::from(42).to_word().unwrap());
        assert_eq!("true".to_word().unwrap(), true.to_word().unwrap());
        assert_eq!("-5".to_word().unwrap(), (-5i64).to_word().unwrap());
        assert!("nope".to_word().is_err());
        assert!("-".to_word().is_err());
    }
}
