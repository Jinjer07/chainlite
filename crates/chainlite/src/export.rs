//! Export to [Parquet](https://parquet.apache.org) files (`parquet` feature).

use std::io::Write;
use std::sync::Arc;

use alloy_dyn_abi::DynSolValue;
use alloy_primitives::{Address, I256, U256};
use parquet::basic::{Compression, LogicalType, Repetition, TimeUnit, Type as Physical, ZstdLevel};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int64Type};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{ColumnPath, Type};

use crate::aggregate::{AggregateQuery, AggregateRow};
use crate::error::{Error, Result};
use crate::query::{Query, TypedQuery};
use crate::types::{Event, TypedEvent, value_json};

impl From<ParquetError> for Error {
    fn from(e: ParquetError) -> Self {
        Error::Export(e.to_string())
    }
}

/// How the values of a column are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Int,
    /// `uint64`, whose upper half does not fit a signed column.
    Uint64,
    Bool,
    Time,
}

impl Kind {
    /// For a Solidity type. Integers of more than 64 bits become text: no Parquet type that
    /// common tools read holds them all.
    fn of(ty: &str) -> Self {
        let bits = |prefix: &str| ty.strip_prefix(prefix)?.parse::<u16>().ok();
        match (bits("uint"), bits("int")) {
            _ if ty == "bool" => Kind::Bool,
            (Some(64), _) => Kind::Uint64,
            (Some(..64), _) | (_, Some(..=64)) => Kind::Int,
            _ => Kind::Text,
        }
    }
}

enum Values {
    Text(Vec<ByteArray>),
    Int(Vec<i64>),
    Bool(Vec<bool>),
}

struct Column {
    name: String,
    values: Values,
    /// For every row 1 if it has a value, else 0.
    present: Vec<i16>,
}

/// A table being written, buffered up to one row group.
struct Table<W: Write + Send> {
    writer: SerializedFileWriter<W>,
    columns: Vec<Column>,
    rows: usize,
    /// Bytes of text buffered.
    bytes: usize,
}

impl<W: Write + Send> Table<W> {
    fn new(out: W, columns: Vec<(String, Kind)>) -> Result<Self> {
        let mut fields = Vec::new();
        let mut props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_created_by(concat!("chainlite ", env!("CARGO_PKG_VERSION")).into());
        for (name, kind) in &columns {
            let (physical, logical) = match kind {
                Kind::Text => (Physical::BYTE_ARRAY, Some(LogicalType::String)),
                Kind::Int => (Physical::INT64, None),
                Kind::Uint64 => (Physical::INT64, Some(LogicalType::integer(64, false))),
                Kind::Bool => (Physical::BOOLEAN, None),
                Kind::Time => (
                    Physical::INT64,
                    Some(LogicalType::timestamp(true, TimeUnit::MILLIS)),
                ),
            };
            let field = Type::primitive_type_builder(name, physical)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(logical)
                .build()?;
            fields.push(Arc::new(field));
            if name == "tx_hash" {
                // Hardly ever repeats: a dictionary would only cost.
                let path = ColumnPath::from(name.as_str());
                props = props.set_column_dictionary_enabled(path, false);
            }
        }
        let schema = Type::group_type_builder("chainlite")
            .with_fields(fields)
            .build()?;
        let writer = SerializedFileWriter::new(out, Arc::new(schema), Arc::new(props.build()))?;
        let columns = columns
            .into_iter()
            .map(|(name, kind)| Column {
                name,
                values: match kind {
                    Kind::Text => Values::Text(Vec::new()),
                    Kind::Int | Kind::Uint64 | Kind::Time => Values::Int(Vec::new()),
                    Kind::Bool => Values::Bool(Vec::new()),
                },
                present: Vec::new(),
            })
            .collect();
        Ok(Self {
            writer,
            columns,
            rows: 0,
            bytes: 0,
        })
    }

    fn put_text(&mut self, column: usize, text: String) {
        let c = &mut self.columns[column];
        if let Values::Text(v) = &mut c.values {
            self.bytes += text.len();
            v.push(ByteArray::from(text.into_bytes()));
            c.present.push(1);
        }
    }

    fn put_int(&mut self, column: usize, n: u64) {
        let c = &mut self.columns[column];
        if let Values::Int(v) = &mut c.values {
            v.push(n.cast_signed());
            c.present.push(1);
        }
    }

    fn put_time(&mut self, column: usize, seconds: Option<u64>) {
        match seconds {
            Some(s) => self.put_int(column, s.saturating_mul(1000)),
            None => self.columns[column].present.push(0),
        }
    }

    /// `None`: the event has no such field.
    fn put_value(&mut self, column: usize, value: Option<&DynSolValue>) -> Result<()> {
        let c = &mut self.columns[column];
        let Some(value) = value else {
            c.present.push(0);
            return Ok(());
        };
        match (&mut c.values, value) {
            (Values::Text(_), v) => {
                let text = match value_json(v) {
                    serde_json::Value::String(s) => s,
                    other => other.to_string(),
                };
                self.put_text(column, text);
                return Ok(());
            }
            (Values::Bool(b), DynSolValue::Bool(v)) => b.push(*v),
            (Values::Int(n), DynSolValue::Uint(v, _)) if *v <= U256::from(u64::MAX) => {
                n.push(v.to::<u64>().cast_signed());
            }
            (Values::Int(n), DynSolValue::Int(v, _)) if i64::try_from(*v).is_ok() => {
                n.push(v.as_i64());
            }
            (_, v) => {
                return Err(Error::Export(format!(
                    "unexpected value {v:?} in column `{}`",
                    c.name
                )));
            }
        }
        c.present.push(1);
        Ok(())
    }

    /// Ends a row; writes the buffered ones out if there are enough.
    fn end_row(&mut self) -> Result<()> {
        const MAX_ROWS: usize = 128 * 1024;
        const MAX_BYTES: usize = 64 << 20;
        self.rows += 1;
        debug_assert!(self.columns.iter().all(|c| c.present.len() == self.rows));
        if self.rows >= MAX_ROWS || self.bytes >= MAX_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let mut group = self.writer.next_row_group()?;
        for c in &mut self.columns {
            let Some(mut w) = group.next_column()? else {
                return Err(Error::Export("fewer columns than expected".into()));
            };
            let present = Some(c.present.as_slice());
            match &mut c.values {
                Values::Text(v) => {
                    w.typed::<ByteArrayType>().write_batch(v, present, None)?;
                    v.clear();
                }
                Values::Int(v) => {
                    w.typed::<Int64Type>().write_batch(v, present, None)?;
                    v.clear();
                }
                Values::Bool(v) => {
                    w.typed::<BoolType>().write_batch(v, present, None)?;
                    v.clear();
                }
            }
            w.close()?;
            c.present.clear();
        }
        group.close()?;
        self.rows = 0;
        self.bytes = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        self.flush()?;
        self.writer
            .into_inner()?
            .flush()
            .map_err(ParquetError::from)?;
        Ok(())
    }
}

/// Columns every event has, before those of its fields.
const EVENT_COLUMNS: [(&str, Kind); 6] = [
    ("event", Kind::Text),
    ("block", Kind::Int),
    ("timestamp", Kind::Time),
    ("log_index", Kind::Int),
    ("tx_hash", Kind::Text),
    ("contract", Kind::Text),
];

/// Names and kinds of all columns for events with these fields (name, Solidity type). A field
/// that shares its name with another column gets underscores appended: names must differ, and
/// many tools ignore case.
fn event_columns(fields: &[(String, String)]) -> Vec<(String, Kind)> {
    let mut columns: Vec<(String, Kind)> = EVENT_COLUMNS.map(|(n, k)| (n.into(), k)).into();
    for (name, ty) in fields {
        let mut name = name.clone();
        while columns.iter().any(|(n, _)| n.eq_ignore_ascii_case(&name)) {
            name.push('_');
        }
        columns.push((name, Kind::of(ty)));
    }
    columns
}

impl Query<'_> {
    #[cfg_attr(docsrs, doc(cfg(feature = "parquet")))]
    /// Writes the matching events to `out` as a Parquet file, for DuckDB, pandas, Polars,
    /// Spark and the like. Returns the number of events. Needs little memory, whatever the
    /// size of the result; see also [`for_each`](Self::for_each).
    ///
    /// The columns are `event`, `block`, `timestamp` (UTC; null if not known), `log_index`,
    /// `tx_hash`, `contract` and then the fields. Integers of up to 64 bits are numbers, and
    /// `bool`s booleans. Larger integers are decimal text, which keeps them exact: cast them
    /// where they are used, e.g. `sum(value::HUGEINT)` in DuckDB. Addresses and bytes are
    /// `0x…` text; arrays and tuples are JSON.
    ///
    /// If this fails, `out` holds an incomplete file that readers refuse.
    ///
    /// ```no_run
    /// # fn run(db: chainlite::ChainLite) -> Result<(), Box<dyn std::error::Error>> {
    /// let file = std::fs::File::create("transfers.parquet")?;
    /// let n = db.events("Transfer").blocks(21_000_000..).write_parquet(file)?;
    /// println!("{n} events");
    /// # Ok(()) }
    /// ```
    pub fn write_parquet(self, out: impl Write + Send) -> Result<usize> {
        let fields = self.fields()?;
        let mut table = Table::new(out, event_columns(&fields))?;
        let n = self.for_each(|ev: Event| {
            table.put_text(0, ev.name.clone());
            table.put_int(1, ev.block_number);
            table.put_time(2, ev.block_timestamp);
            table.put_int(3, ev.log_index);
            table.put_text(4, ev.tx_hash.to_string());
            table.put_text(5, ev.address.to_string());
            for (i, (name, _)) in fields.iter().enumerate() {
                table.put_value(EVENT_COLUMNS.len() + i, ev.get(name))?;
            }
            table.end_row()
        })?;
        table.finish()?;
        Ok(n)
    }
}

impl<E: TypedEvent> TypedQuery<'_, E> {
    #[cfg_attr(docsrs, doc(cfg(feature = "parquet")))]
    /// See [`Query::write_parquet`]. The columns are named as the fields are in the file.
    pub fn write_parquet(self, out: impl Write + Send) -> Result<usize> {
        self.into_inner().write_parquet(out)
    }
}

impl AggregateQuery<'_> {
    #[cfg_attr(docsrs, doc(cfg(feature = "parquet")))]
    /// Writes `rows` of this aggregate, e.g. from [`all`](Self::all) or [`top`](Self::top),
    /// to `out` as a Parquet file.
    ///
    /// The columns are `contract`, `period` (its start, UTC; only with
    /// [`Aggregate::per`](crate::Aggregate::per)), `key` (only with
    /// [`Aggregate::by`](crate::Aggregate::by)), `count` and `sum` (decimal text; not for
    /// [`Aggregate::count`](crate::Aggregate::count)). Types are those of
    /// [`Query::write_parquet`].
    ///
    /// ```no_run
    /// # fn run(db: chainlite::ChainLite) -> Result<(), Box<dyn std::error::Error>> {
    /// let volume = db.aggregate("volume");
    /// volume.write_parquet(&volume.all()?, std::fs::File::create("volume.parquet")?)?;
    /// # Ok(()) }
    /// ```
    pub fn write_parquet(&self, rows: &[AggregateRow], out: impl Write + Send) -> Result<()> {
        let def = self.check()?;
        let (timed, summed) = (def.period().is_some(), def.sums());
        let key = self.key_type().map(|ty| (ty, Kind::of(ty)));
        let mut columns = vec![("contract".to_string(), Kind::Text)];
        columns.extend(timed.then(|| ("period".into(), Kind::Time)));
        columns.extend(key.map(|(_, kind)| ("key".into(), kind)));
        columns.push(("count".into(), Kind::Int));
        columns.extend(summed.then(|| ("sum".into(), Kind::Text)));
        let mut table = Table::new(out, columns)?;
        for r in rows {
            let mut next = 0;
            let mut column = || {
                next += 1;
                next - 1
            };
            table.put_text(column(), r.contract.to_string());
            if timed {
                table.put_time(column(), r.period_start);
            }
            if let Some((ty, _)) = key {
                table.put_value(column(), Some(&key_value(r, ty)))?;
            }
            table.put_int(column(), r.count);
            if summed {
                table.put_text(column(), r.sum.to_string());
            }
            table.end_row()?;
        }
        table.finish()
    }
}

/// The group key of a row as a value of its Solidity type.
fn key_value(r: &AggregateRow, ty: &str) -> DynSolValue {
    match ty {
        "address" => DynSolValue::Address(Address::from_word(r.key)),
        "bool" => DynSolValue::Bool(!r.key.is_zero()),
        t if t.starts_with("uint") => DynSolValue::Uint(U256::from_be_bytes(r.key.0), 256),
        t if t.starts_with("int") => DynSolValue::Int(I256::from_be_bytes(r.key.0), 256),
        t => {
            let len = t.strip_prefix("bytes").and_then(|n| n.parse().ok());
            DynSolValue::FixedBytes(r.key, len.unwrap_or(32).min(32))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_kinds() {
        for (ty, kind) in [
            ("uint8", Kind::Int),
            ("uint56", Kind::Int),
            ("uint64", Kind::Uint64),
            ("uint72", Kind::Text),
            ("uint256", Kind::Text),
            ("int64", Kind::Int),
            ("int24", Kind::Int),
            ("int128", Kind::Text),
            ("uint8[]", Kind::Text),
            ("bool", Kind::Bool),
            ("bool[2]", Kind::Text),
            ("address", Kind::Text),
            ("bytes32", Kind::Text),
        ] {
            assert_eq!(Kind::of(ty), kind, "{ty}");
        }
    }

    #[test]
    fn column_names_differ() {
        let fields = ["from", "block", "Block", "value"].map(|n| (n.into(), "address".into()));
        let names: Vec<String> = event_columns(&fields).into_iter().map(|c| c.0).collect();
        assert_eq!(names[6..], ["from", "block_", "Block__", "value"]);
    }
}
