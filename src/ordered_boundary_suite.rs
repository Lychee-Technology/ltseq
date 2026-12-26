//! The boundary kernel's test suite on the Rust side (#597, for #557).
//!
//! The kernel finds where runs of equal keys start in a stream of batches.
//! These tests check any implementation of [`BoundaryKernel`]; #557 adds the
//! production one to [`kernels`]. The Python suite
//! (`py-seqframe/tests/boundary_kernel`) checks more key types and layouts and
//! minimizes its counterexamples; this one runs every short sequence in every
//! cut on each `cargo test`. They share `fixtures/ordered_boundary.txt`, whose
//! answers are written by hand, and nothing else.
//!
//! [`reference_starts`] reads [`Logical`] values, never an Arrow array.
//! [`Double`] is a correct kernel to run the suite on until #557, and with a
//! [`Fault`] a wrong one that the suite must reject. All of it compiles only
//! under `cargo test`, and none of it uses a comparator of this crate.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, Int8Array, StringArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt64Array,
};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type, Int8Type,
    TimeUnit, TimestampMicrosecondType, TimestampNanosecondType, UInt64Type,
};

/// The shared examples; the file documents its own syntax.
const EXAMPLES: &str = include_str!("../py-seqframe/tests/fixtures/ordered_boundary.txt");

// The interface.

/// The key columns of one batch.
type Batch = Vec<ArrayRef>;

/// The rows of one batch that each path decided, counted in that path's loop.
type Work = BTreeMap<&'static str, usize>;

/// What one execution returned. `None` marks a form the kernel does not
/// produce; one that has positions must be there.
#[derive(Debug, Default)]
struct Observation {
    /// One flag per row of the stream, set at each start.
    mask: Option<Vec<bool>>,
    /// The global row of each start, ascending.
    offsets: Option<Vec<usize>>,
    lengths: Option<Vec<usize>>,
    count: Option<usize>,
    /// The path the dispatcher chose.
    path: &'static str,
    /// For each batch of the stream, empty ones too, the rows after its first
    /// that each path's loop decided. The first is compared across the seam,
    /// which is no step.
    work: Vec<Work>,
}

/// One way a kernel can run.
#[derive(Clone, Copy)]
struct Path {
    name: &'static str,
    /// Rows per step, counted from a batch's second row.
    lanes: usize,
    /// The path that may take what whole steps leave over in each batch.
    remainder: Option<&'static str>,
    /// Why this machine cannot run it.
    unsupported: Option<&'static str>,
}

trait BoundaryKernel {
    fn paths(&self) -> Vec<Path>;

    /// One execution over the batches of a stream, in order. `force` names a
    /// path; a path the machine lacks is an `Err` that says so.
    fn run(&self, batches: &[Batch], force: Option<&str>) -> Result<Observation, String>;
}

/// The kernels under test. #557 adds the production kernel here.
fn kernels() -> Vec<Box<dyn BoundaryKernel>> {
    vec![Box::new(Double { fault: None })]
}

/// Runs `kernel` and, for a forced path, refuses a run that path did not do,
/// from what the dispatcher chose and what each loop counted. The counts are
/// judged batch by batch: in a sum, the tails of some batches would pay for a
/// whole step that another batch did not do on the path.
fn observe(
    kernel: &dyn BoundaryKernel,
    batches: &[Batch],
    force: Option<&str>,
) -> Result<Observation, String> {
    let observed = kernel.run(batches, force)?;
    let Some(force) = force else {
        return Ok(observed);
    };
    let paths = kernel.paths();
    let path = paths
        .iter()
        .find(|path| path.name == force)
        .ok_or_else(|| format!("no path {force}"))?;
    if let Some(why) = path.unsupported {
        return Err(format!("{force} ran although it is unsupported: {why}"));
    }
    if observed.path != force {
        return Err(format!(
            "forced to {force}, the kernel chose {}",
            observed.path
        ));
    }
    if observed.work.len() != batches.len() {
        return Err(format!(
            "forced to {force}, the kernel reports the work of {} of {} batches",
            observed.work.len(),
            batches.len()
        ));
    }
    for (number, (batch, work)) in batches.iter().zip(&observed.work).enumerate() {
        let rows = batch[0].len().saturating_sub(1);
        let decided: usize = work.values().sum();
        if decided != rows {
            return Err(format!(
                "forced to {force}, the loops decided {decided} of {rows} rows in batch {number}"
            ));
        }
        // Always less than one step, so no whole step fits in it.
        let allowed = rows % path.lanes;
        for (&name, &rows) in work {
            if name != force && rows > 0 && (path.remainder != Some(name) || rows > allowed) {
                return Err(format!(
                    "forced to {force}, {name} decided {rows} rows in batch {number}"
                ));
            }
        }
    }
    Ok(observed)
}

/// Compares every form the kernel returned with the expected starts.
fn verify(expected: &[usize], rows: usize, observed: &Observation) -> Result<(), String> {
    let mask: Vec<bool> = (0..rows).map(|row| expected.contains(&row)).collect();
    let ends = expected.iter().skip(1).copied().chain([rows]);
    let lengths: Vec<usize> = expected.iter().zip(ends).map(|(a, b)| b - a).collect();
    if observed.mask.is_none() && observed.offsets.is_none() && observed.lengths.is_none() {
        return Err("no form says where a run starts".into());
    }
    let same = observed.mask.as_ref().is_none_or(|m| *m == mask)
        && observed.offsets.as_ref().is_none_or(|o| o == expected)
        && observed.lengths.as_ref().is_none_or(|l| *l == lengths)
        && observed.count.is_none_or(|count| count == expected.len());
    if same {
        Ok(())
    } else {
        Err(format!("expected starts {expected:?}, got {observed:?}"))
    }
}

// Values and the reference.

/// A key value as contract §18 compares it.
#[derive(Clone, Debug, PartialEq)]
enum Logical {
    Null,
    Nan,
    /// Any other float; `f64` equality already has `-0.0 == 0.0`.
    Float(f64),
    Int(i128),
    Bool(bool),
    Text(String),
}

/// What a slot holds, whether or not it is NULL.
#[derive(Clone, Debug, PartialEq)]
enum Slot {
    /// A float's bits.
    Bits(u64),
    Int(i128),
    Bool(bool),
    Text(String),
    /// A NULL dictionary entry.
    NullEntry,
}

#[derive(Clone, Debug)]
struct Value {
    logical: Logical,
    slot: Slot,
    valid: bool,
}

/// Row 0 starts a run, and so does every row with a column that differs from
/// the row before.
fn reference_starts(rows: &[Vec<Logical>]) -> Vec<usize> {
    (0..rows.len())
        .filter(|&row| row == 0 || rows[row] != rows[row - 1])
        .collect()
}

/// The value a token names in a column of `kind`.
fn parse(kind: &str, token: &str) -> Value {
    if token == "^" {
        return Value {
            logical: Logical::Null,
            slot: Slot::NullEntry,
            valid: true,
        };
    }
    if let Some(payload) = token.strip_prefix('~') {
        let zero = match kind {
            "utf8" | "dict_utf8" => "\"\"",
            "bool" => "false",
            _ => "0",
        };
        let payload = if payload.is_empty() { zero } else { payload };
        return Value {
            logical: Logical::Null,
            slot: parse(kind, payload).slot,
            valid: false,
        };
    }
    let (logical, slot) = match kind {
        "utf8" | "dict_utf8" => {
            let text = unescape(token.trim_matches('"'));
            (Logical::Text(text.clone()), Slot::Text(text))
        }
        "bool" => {
            let flag = token == "true";
            (Logical::Bool(flag), Slot::Bool(flag))
        }
        "float64" | "dict_float64" => {
            let float = match token.strip_prefix('x') {
                Some(hex) => f64::from_bits(u64::from_str_radix(hex, 16).unwrap()),
                None => token.parse().unwrap(),
            };
            (logical_float(float), Slot::Bits(float.to_bits()))
        }
        "float32" => {
            let float = match token.strip_prefix('x') {
                Some(hex) => f32::from_bits(u32::from_str_radix(hex, 16).unwrap()),
                None => token.parse().unwrap(),
            };
            (
                logical_float(f64::from(float)),
                Slot::Bits(u64::from(float.to_bits())),
            )
        }
        _ => {
            let number = token.parse().unwrap();
            (Logical::Int(number), Slot::Int(number))
        }
    };
    Value {
        logical,
        slot,
        valid: true,
    }
}

fn logical_float(float: f64) -> Logical {
    if float.is_nan() {
        Logical::Nan
    } else {
        Logical::Float(float)
    }
}

fn unescape(text: &str) -> String {
    let mut parts = text.split("\\u");
    let mut plain = parts.next().unwrap_or_default().to_string();
    for part in parts {
        plain.push(char::from_u32(u32::from_str_radix(&part[..4], 16).unwrap()).unwrap());
        plain.push_str(&part[4..]);
    }
    plain
}

// Arrow arrays.

/// The array of `values`, cut at `lead` out of a longer one whose other slots
/// hold values no neighbour equals. `rotation` turns a dictionary's entries.
fn array(kind: &str, values: &[Value], lead: usize, rotation: usize) -> ArrayRef {
    let (one, other) = match kind {
        "utf8" | "dict_utf8" => ("\"junk\"", "\"other\""),
        "bool" => ("true", "false"),
        _ => ("77", "78"),
    };
    let junk = |i: usize| parse(kind, if i.is_multiple_of(2) { one } else { other });
    let mut slots: Vec<Value> = (0..lead).map(junk).collect();
    slots.extend_from_slice(values);
    slots.extend((0..9).map(junk));
    whole(kind, &slots, rotation).slice(lead, values.len())
}

fn whole(kind: &str, slots: &[Value], rotation: usize) -> ArrayRef {
    let nulls = Some(NullBuffer::from_iter(slots.iter().map(|slot| slot.valid)));
    let int = |value: &Value| match value.slot {
        Slot::Int(number) => number,
        _ => panic!("{value:?} is not an integer"),
    };
    let bits = |value: &Value| match value.slot {
        Slot::Bits(bits) => bits,
        _ => panic!("{value:?} is not a float"),
    };
    match kind {
        "int64" => {
            let raw: Vec<i64> = slots.iter().map(|v| int(v) as i64).collect();
            Arc::new(Int64Array::new(raw.into(), nulls))
        }
        "uint64" => {
            let raw: Vec<u64> = slots.iter().map(|v| int(v) as u64).collect();
            Arc::new(UInt64Array::new(raw.into(), nulls))
        }
        "date32" => {
            let raw: Vec<i32> = slots.iter().map(|v| int(v) as i32).collect();
            Arc::new(Date32Array::new(raw.into(), nulls))
        }
        "timestamp_ns" => {
            let raw: Vec<i64> = slots.iter().map(|v| int(v) as i64).collect();
            Arc::new(TimestampNanosecondArray::new(raw.into(), nulls))
        }
        "timestamp_us_ny" => {
            let raw: Vec<i64> = slots.iter().map(|v| int(v) as i64).collect();
            let zoned = TimestampMicrosecondArray::new(raw.into(), nulls);
            Arc::new(zoned.with_timezone("America/New_York"))
        }
        "decimal128" => {
            let raw: Vec<i128> = slots.iter().map(int).collect();
            let plain = Decimal128Array::new(raw.into(), nulls);
            Arc::new(plain.with_precision_and_scale(38, 0).unwrap())
        }
        "float64" => {
            let raw: Vec<f64> = slots.iter().map(|v| f64::from_bits(bits(v))).collect();
            Arc::new(Float64Array::new(raw.into(), nulls))
        }
        "float32" => {
            let raw = slots.iter().map(|v| f32::from_bits(bits(v) as u32));
            Arc::new(Float32Array::new(raw.collect::<Vec<_>>().into(), nulls))
        }
        "bool" => {
            let raw = slots.iter().map(|v| v.slot == Slot::Bool(true));
            Arc::new(BooleanArray::new(BooleanBuffer::from_iter(raw), nulls))
        }
        "utf8" => {
            // Built from its buffers, so that a NULL slot can cover bytes.
            let text = |v: &Value| match &v.slot {
                Slot::Text(text) => text.clone(),
                _ => panic!("{v:?} is not a string"),
            };
            let texts: Vec<String> = slots.iter().map(text).collect();
            let offsets = OffsetBuffer::from_lengths(texts.iter().map(String::len));
            let data = Buffer::from(texts.concat().into_bytes());
            Arc::new(StringArray::new(offsets, data, nulls))
        }
        "dict_utf8" | "dict_float64" => dictionary(kind, slots, nulls, rotation),
        _ => panic!("no array of {kind}"),
    }
}

/// Entries are distinct by what they hold, so NaNs of two payloads are two
/// entries of one value, and are turned by `rotation`.
fn dictionary(kind: &str, slots: &[Value], nulls: Option<NullBuffer>, rotation: usize) -> ArrayRef {
    let mut entries: Vec<Slot> = Vec::new();
    for value in slots {
        if !entries.contains(&value.slot) {
            entries.push(value.slot.clone());
        }
    }
    let turn = rotation % entries.len();
    entries.rotate_left(turn);
    let index = |v: &Value| entries.iter().position(|entry| *entry == v.slot).unwrap();
    let indices: Vec<usize> = slots.iter().map(index).collect();
    let zero = parse(kind, "~").slot;
    let as_values: Vec<Value> = entries
        .iter()
        .map(|entry| Value {
            logical: Logical::Null,
            valid: *entry != Slot::NullEntry,
            slot: match entry {
                Slot::NullEntry => zero.clone(),
                slot => slot.clone(),
            },
        })
        .collect();
    if kind == "dict_utf8" {
        let raw: Vec<i8> = indices.iter().map(|&i| i as i8).collect();
        let keys = Int8Array::new(raw.into(), nulls);
        Arc::new(DictionaryArray::<Int8Type>::new(
            keys,
            whole("utf8", &as_values, 0),
        ))
    } else {
        let raw: Vec<i32> = indices.iter().map(|&i| i as i32).collect();
        let keys = Int32Array::new(raw.into(), nulls);
        Arc::new(DictionaryArray::<Int32Type>::new(
            keys,
            whole("float64", &as_values, 0),
        ))
    }
}

// Test doubles.

/// One thing a wrong kernel gets wrong. Every one is killed by a named check
/// in [`every_fault_is_rejected`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// Every batch starts a run.
    BatchReset,
    /// An empty batch forgets the row before it.
    EmptyBatchDropsState,
    /// NULLs are compared by what their slots hold.
    NullPayloadCompared,
    /// Validity is ignored.
    NullIgnored,
    /// NULL differs from NULL.
    NullUnequal,
    /// Floats are compared by their bits.
    FloatBits,
    /// Floats are compared as IEEE 754 does.
    NanUnequal,
    /// Dictionary keys are compared by index.
    DictionaryIndices,
    /// Every key column but the first is ignored.
    FirstKeyOnly,
    /// A run starts only where every key column changes.
    CompositeAnd,
    /// The last lane of each step is never reported.
    LastLaneSkipped,
    /// The rows after the last whole step are not compared.
    TailSkipped,
    /// Lanes past the end of the batch are reported.
    PaddingLeak,
    /// A key that came up before does not start a run again.
    GlobalGroups,
    /// The kernel runs `scalar` and says it ran `wide`.
    EchoedPath,
    /// The kernel runs `scalar` when forced to `wide`, and says so.
    SilentFallback,
    /// The dispatcher chooses `wide`, whose scan hands every batch to `scalar`.
    ScanFallback,
    /// The same, only for a batch of exactly one whole step.
    OneStepFallback,
}

/// One comparable value read from an Arrow array.
#[derive(Clone, Debug, PartialEq)]
enum Word {
    Null,
    /// A NULL with its slot, for [`Fault::NullPayloadCompared`].
    NullOver(Box<Word>),
    Nan,
    Bits(u128),
    Text(String),
}

/// A correct kernel, or with a fault a wrong one. `scalar` compares a row at a
/// time and `wide` eight, into a mask, as a vector kernel would.
struct Double {
    fault: Option<Fault>,
}

const LANES: usize = 8;

impl Double {
    fn has(&self, fault: Fault) -> bool {
        self.fault == Some(fault)
    }

    fn differs(&self, left: &[Word], right: &[Word]) -> bool {
        let mut pairs = left.iter().zip(right);
        let differs = |(a, b): (&Word, &Word)| match (a, b) {
            (Word::Null, Word::Null) => self.has(Fault::NullUnequal),
            (Word::Nan, Word::Nan) => self.has(Fault::NanUnequal),
            _ => a != b,
        };
        if self.has(Fault::FirstKeyOnly) {
            pairs.next().is_some_and(differs)
        } else if self.has(Fault::CompositeAnd) {
            pairs.all(differs)
        } else {
            pairs.any(differs)
        }
    }

    fn word(&self, array: &dyn Array, row: usize) -> Word {
        if array.is_null(row) && !self.has(Fault::NullIgnored) {
            return if self.has(Fault::NullPayloadCompared) {
                Word::NullOver(Box::new(self.slot_word(array, row)))
            } else {
                Word::Null
            };
        }
        self.slot_word(array, row)
    }

    fn slot_word(&self, array: &dyn Array, row: usize) -> Word {
        let integer = |number: i128| Word::Bits(number as u128);
        match array.data_type() {
            DataType::Int64 => integer(array.as_primitive::<Int64Type>().value(row).into()),
            DataType::UInt64 => integer(array.as_primitive::<UInt64Type>().value(row).into()),
            DataType::Date32 => integer(array.as_primitive::<Date32Type>().value(row).into()),
            DataType::Decimal128(..) => integer(array.as_primitive::<Decimal128Type>().value(row)),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                let ticks = array.as_primitive::<TimestampNanosecondType>();
                integer(ticks.value(row).into())
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let ticks = array.as_primitive::<TimestampMicrosecondType>();
                integer(ticks.value(row).into())
            }
            DataType::Float64 => {
                self.float_word(array.as_primitive::<Float64Type>().value(row).to_bits())
            }
            DataType::Float32 => {
                let bits = array.as_primitive::<Float32Type>().value(row).to_bits();
                // Widened by hand: a conversion may quiet a signalling NaN.
                let (sign, rest) = (u64::from(bits >> 31), u64::from(bits & 0x7fff_ffff));
                if rest > 0x7f80_0000 {
                    self.float_word(sign << 63 | 0x7ff0 << 48 | (rest & 0x7f_ffff))
                } else {
                    self.float_word(sign << 63 | rest)
                }
            }
            DataType::Boolean => Word::Bits(array.as_boolean().value(row).into()),
            DataType::Utf8 => Word::Text(array.as_string::<i32>().value(row).to_string()),
            DataType::Dictionary(..) => {
                let dictionary = array.as_any_dictionary();
                let keys = dictionary.keys();
                let index = match keys.data_type() {
                    DataType::Int8 => keys.as_primitive::<Int8Type>().value(row) as usize,
                    _ => keys.as_primitive::<Int32Type>().value(row) as usize,
                };
                if self.has(Fault::DictionaryIndices) {
                    Word::Bits(index as u128)
                } else {
                    self.word(dictionary.values().as_ref(), index)
                }
            }
            other => panic!("the double has no word for {other}"),
        }
    }

    fn float_word(&self, bits: u64) -> Word {
        let magnitude = bits & !(1 << 63);
        if self.has(Fault::FloatBits) {
            Word::Bits(bits.into())
        } else if magnitude > 0x7ff0 << 48 {
            Word::Nan
        } else if magnitude == 0 {
            Word::Bits(0)
        } else {
            Word::Bits(bits.into())
        }
    }

    /// The rows after the first of a batch that start a run, a row at a time.
    fn scan_scalar(&self, rows: &[Vec<Word>], work: &mut Work) -> Vec<usize> {
        let mut found = Vec::new();
        let mut decided = 0;
        for row in 1..rows.len() {
            if self.differs(&rows[row - 1], &rows[row]) {
                found.push(row);
            }
            decided += 1;
        }
        *work.entry("scalar").or_insert(0) += decided;
        found
    }

    /// The same, [`LANES`] rows at a time.
    fn scan_wide(&self, rows: &[Vec<Word>], work: &mut Work) -> Vec<usize> {
        if self.has(Fault::ScanFallback)
            || self.has(Fault::OneStepFallback) && rows.len() - 1 == LANES
        {
            return self.scan_scalar(rows, work);
        }
        let mut found = Vec::new();
        let mut decided = 0;
        for at in (1..rows.len()).step_by(LANES) {
            let left = rows.len() - at;
            let mut mask = 0u8;
            for lane in 0..LANES {
                // A lane past the end holds whatever the padding does.
                let differs =
                    at + lane >= rows.len() || self.differs(&rows[at + lane - 1], &rows[at + lane]);
                mask |= u8::from(differs) << lane;
            }
            if left < LANES && !self.has(Fault::PaddingLeak) {
                mask &= (1 << left) - 1;
            }
            if left < LANES && self.has(Fault::TailSkipped) {
                mask = 0;
            }
            if self.has(Fault::LastLaneSkipped) {
                mask &= 0x7f;
            }
            found.extend(
                (0..LANES)
                    .filter(|lane| mask >> lane & 1 == 1)
                    .map(|lane| at + lane),
            );
            decided += left.min(LANES);
        }
        *work.entry("wide").or_insert(0) += decided;
        found
    }
}

impl BoundaryKernel for Double {
    fn paths(&self) -> Vec<Path> {
        let path = |name, lanes, remainder, unsupported| Path {
            name,
            lanes,
            remainder,
            unsupported,
        };
        vec![
            path("scalar", 1, None, None),
            path("wide", LANES, Some("scalar"), None),
            path("absent", 64, None, Some("no machine has this hardware")),
        ]
    }

    fn run(&self, batches: &[Batch], force: Option<&str>) -> Result<Observation, String> {
        let wide = match force {
            None | Some("wide") => !self.has(Fault::EchoedPath) && !self.has(Fault::SilentFallback),
            Some("scalar") => false,
            Some(other) => return Err(format!("{other}: no machine has this hardware")),
        };
        let mut starts = Vec::new();
        let mut work = Vec::with_capacity(batches.len());
        let mut last: Option<Vec<Word>> = None;
        let mut seen: Vec<Vec<Word>> = Vec::new();
        let mut base = 0;
        for batch in batches {
            let count = batch[0].len();
            let mut decided = Work::new();
            if count == 0 {
                work.push(decided);
                if self.has(Fault::EmptyBatchDropsState) {
                    last = None;
                }
                continue;
            }
            let key = |row| batch.iter().map(|column| self.word(column, row)).collect();
            let rows: Vec<Vec<Word>> = (0..count).map(key).collect();
            let head = match &last {
                Some(last) => self.has(Fault::BatchReset) || self.differs(last, &rows[0]),
                None => true,
            };
            let mut found: Vec<usize> = head.then_some(0).into_iter().collect();
            found.extend(if wide {
                self.scan_wide(&rows, &mut decided)
            } else {
                self.scan_scalar(&rows, &mut decided)
            });
            work.push(decided);
            if self.has(Fault::GlobalGroups) {
                found.retain(|&row| {
                    let new = !seen.contains(&rows[row]);
                    seen.push(rows[row].clone());
                    new
                });
            }
            starts.extend(found.into_iter().map(|row| base + row));
            base += count;
            last = rows.last().cloned();
        }
        let ends = starts.iter().skip(1).copied().chain([base]);
        Ok(Observation {
            mask: Some((0..base).map(|row| starts.contains(&row)).collect()),
            lengths: Some(
                starts
                    .iter()
                    .zip(ends)
                    .map(|(a, b)| b.saturating_sub(*a))
                    .collect(),
            ),
            count: Some(starts.len()),
            offsets: Some(starts),
            path: match force {
                Some("wide") if self.has(Fault::EchoedPath) => "wide",
                _ if wide => "wide",
                _ => "scalar",
            },
            work,
        })
    }
}

// The checks: each returns the number of cases it ran, or the first failure.

type Check = fn(&dyn BoundaryKernel, Option<&str>) -> Result<usize, String>;

/// One example of the fixture file: the columns to look at, and its starts.
struct Example<'a> {
    name: &'a str,
    /// Each key column's type and values.
    keys: Vec<(&'a str, Vec<Value>)>,
    starts: Vec<usize>,
}

fn examples() -> Vec<Example<'static>> {
    let lines: Vec<&str> = EXAMPLES
        .lines()
        .filter(|line| !line.starts_with('#'))
        .collect();
    lines
        .split(|line| line.trim().is_empty())
        .filter(|block| !block.is_empty())
        .map(example)
        .collect()
}

fn example<'a>(block: &[&'a str]) -> Example<'a> {
    let numbers =
        |words: &[&str]| -> Vec<usize> { words.iter().map(|word| word.parse().unwrap()).collect() };
    let (mut name, mut keys, mut starts, mut group_by) = ("", Vec::new(), None, None);
    for line in block {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words[0] {
            "case" => name = words[1],
            "key" => {
                let values = words[2..].iter().map(|token| parse(words[1], token));
                keys.push((words[1], values.collect()));
            }
            "starts" => starts = Some(numbers(&words[1..])),
            "groupby" => group_by = Some(numbers(&words[1..])),
            // For the Python suite, which owns groups, order and eligibility.
            "why" | "group" | "sort" | "violations" | "contiguous" => {}
            other => panic!("unexpected line {other} in {name}"),
        }
    }
    if let Some(columns) = group_by {
        keys = columns.iter().map(|&column| keys[column].clone()).collect();
    }
    Example {
        name,
        keys,
        starts: starts.expect("a case has its starts"),
    }
}

/// `sizes` rows per batch out of `keys`, with an array offset that changes
/// with `lead` and a dictionary that changes with every batch.
fn batches(keys: &[(&str, Vec<Value>)], sizes: &[usize], lead: usize) -> Vec<Batch> {
    let mut at = 0;
    let mut cut = |(number, &size): (usize, &usize)| {
        let rows = at..at + size;
        at += size;
        keys.iter()
            .map(|(kind, values)| {
                let offset = lead * (number + 1) % 67;
                array(kind, &values[rows.clone()], offset, number)
            })
            .collect()
    };
    sizes.iter().enumerate().map(&mut cut).collect()
}

/// The batch sizes of a cut: bit `row - 1` of `pattern` starts a batch at `row`.
fn cut(rows: usize, pattern: usize) -> Vec<usize> {
    let mut sizes = Vec::new();
    let mut start = 0;
    for row in 1..rows {
        if pattern >> (row - 1) & 1 == 1 {
            sizes.push(row - start);
            start = row;
        }
    }
    if rows > 0 {
        sizes.push(rows - start);
    }
    sizes
}

/// Every example in one batch, in every cut, and in every cut with an empty
/// batch before and after each batch.
fn check_examples(kernel: &dyn BoundaryKernel, force: Option<&str>) -> Result<usize, String> {
    let mut cases = 0;
    for example in examples() {
        let rows = example.keys[0].1.len();
        for pattern in 0..1usize << rows.saturating_sub(1) {
            let plain = cut(rows, pattern);
            let mut padded = vec![0];
            padded.extend(plain.iter().flat_map(|&size| [size, 0]));
            for (sizes, lead) in [(&plain, 0), (&plain, 7), (&padded, 65)] {
                let observed = observe(kernel, &batches(&example.keys, sizes, lead), force)?;
                verify(&example.starts, rows, &observed)
                    .map_err(|e| format!("{} in {sizes:?}, lead {lead}: {e}", example.name))?;
                cases += 1;
            }
        }
    }
    Ok(cases)
}

/// Every sequence of `lengths` over {NULL, 0, 1} in every cut, or only those
/// whose first value is number `first` of 0, 1, NULL. The batches are slices of
/// one array, and a NULL's slot holds 0, 1 or 2.
fn check_sequences(
    kernel: &dyn BoundaryKernel,
    force: Option<&str>,
    lengths: std::ops::RangeInclusive<usize>,
    first: Option<usize>,
) -> Result<usize, String> {
    let mut cases = 0;
    for length in lengths {
        let cuts: Vec<Vec<usize>> = (0..1usize << length.saturating_sub(1))
            .map(|pattern| cut(length, pattern))
            .collect();
        for code in 0..3usize.pow(length as u32) {
            if first.is_some_and(|first| code % 3 != first) {
                continue;
            }
            let digits = (0..length).map(|at| code / 3usize.pow(at as u32) % 3);
            let values: Vec<Value> = digits
                .enumerate()
                .map(|(at, digit)| match digit {
                    2 => parse("int64", &format!("~{}", at % 3)),
                    _ => parse("int64", &digit.to_string()),
                })
                .collect();
            let logical: Vec<_> = values.iter().map(|v| vec![v.logical.clone()]).collect();
            let expected = reference_starts(&logical);
            let whole = array("int64", &values, 0, 0);
            for sizes in &cuts {
                let mut at = 0;
                let mut stream = Vec::with_capacity(sizes.len());
                for &size in sizes {
                    stream.push(vec![whole.slice(at, size)]);
                    at += size;
                }
                let observed = observe(kernel, &stream, force)?;
                verify(&expected, length, &observed)
                    .map_err(|e| format!("{logical:?} in {sizes:?}: {e}"))?;
                cases += 1;
            }
        }
    }
    Ok(cases)
}

/// The same up to length 4, which every faulty kernel can be run on quickly.
fn check_short_sequences(
    kernel: &dyn BoundaryKernel,
    force: Option<&str>,
) -> Result<usize, String> {
    check_sequences(kernel, force, 0..=4, None)
}

/// A batch of every length around a vector or word width, with one change at
/// every row in turn, at a bit offset that changes too.
fn check_widths(kernel: &dyn BoundaryKernel, force: Option<&str>) -> Result<usize, String> {
    let mut cases = 0;
    for width in [2usize, 4, 8, 16, 32, 64, 128] {
        for rows in width - 1..=width + 1 {
            for change in 1..=rows {
                for (kind, before, after) in [("int64", "0", "1"), ("bool", "false", "~false")] {
                    let token = |row| if row < change { before } else { after };
                    let values = (0..rows).map(|row| parse(kind, token(row))).collect();
                    let stream = batches(&[(kind, values)], &[rows], change % 9);
                    let expected = if change < rows {
                        vec![0, change]
                    } else {
                        vec![0]
                    };
                    verify(&expected, rows, &observe(kernel, &stream, force)?)
                        .map_err(|e| format!("{kind}, {rows} rows, change at {change}: {e}"))?;
                    cases += 1;
                }
            }
        }
    }
    Ok(cases)
}

/// Generated streams of up to 300 rows of one to three key columns. Seed `n`
/// alone makes case `n`, and a failure names it.
fn check_generated(kernel: &dyn BoundaryKernel, force: Option<&str>) -> Result<usize, String> {
    const SEEDS: std::ops::Range<u64> = 0..400;
    // Tokens of values that are equal, or nearly.
    const COLUMNS: [(&str, [&str; 5]); 6] = [
        ("int64", ["0", "1", "~", "~1", "9007199254740993"]),
        (
            "float64",
            ["0.0", "-0.0", "x7ff8000000000001", "xfff8000000000000", "~"],
        ),
        ("float32", ["0.0", "-0.0", "x7fc00001", "xff800001", "~1.0"]),
        ("utf8", ["\"\"", "\"a\"", "~", "~\"a\"", "\"b\""]),
        ("dict_utf8", ["\"a\"", "\"b\"", "~\"a\"", "^", "\"c\""]),
        ("timestamp_ns", ["0", "1", "~", "1000", "999"]),
    ];
    for seed in SEEDS {
        let mut state = 597 + seed;
        let mut below = |bound: usize| -> usize {
            // SplitMix64
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut mixed = state;
            mixed = (mixed ^ mixed >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ mixed >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((mixed ^ mixed >> 31) % bound as u64) as usize
        };
        let rows = below(300);
        let keys: Vec<(&str, Vec<Value>)> = (0..1 + below(3))
            .map(|_| {
                let (kind, tokens) = COLUMNS[below(COLUMNS.len())];
                let mut token = tokens[below(5)];
                let values = (0..rows).map(|_| {
                    if below(4) == 0 {
                        token = tokens[below(5)];
                    }
                    parse(kind, token)
                });
                (kind, values.collect())
            })
            .collect();
        let mut sizes = Vec::new();
        let mut left = rows;
        while left > 0 {
            let size = below(20).min(left);
            sizes.push(size);
            left -= size;
        }
        let logical: Vec<Vec<Logical>> = (0..rows)
            .map(|row| keys.iter().map(|(_, v)| v[row].logical.clone()).collect())
            .collect();
        let stream = batches(&keys, &sizes, below(66));
        verify(
            &reference_starts(&logical),
            rows,
            &observe(kernel, &stream, force)?,
        )
        .map_err(|e| format!("generated seed {seed}: {e}"))?;
    }
    Ok(SEEDS.count())
}

const CHECKS: [(&str, Check); 4] = [
    ("examples", check_examples),
    ("short sequences", check_short_sequences),
    ("widths", check_widths),
    ("generated", check_generated),
];

// The tests.

/// Every kernel on its default path and on every path this machine can run,
/// each forced. A path it cannot run must say why and refuse to run.
fn on_every_path(mut check: impl FnMut(&dyn BoundaryKernel, Option<&str>)) {
    for kernel in kernels() {
        check(kernel.as_ref(), None);
        for path in kernel.paths() {
            match path.unsupported {
                None => check(kernel.as_ref(), Some(path.name)),
                Some(why) => {
                    println!("{} is not tested: {why}", path.name);
                    let refused = kernel.run(&[], Some(path.name));
                    assert!(refused.is_err(), "{} ran although unsupported", path.name);
                }
            }
        }
    }
}

#[test]
fn the_reference_gives_the_examples_starts() {
    for example in examples() {
        let rows: Vec<Vec<Logical>> = (0..example.keys[0].1.len())
            .map(|row| {
                let column = |(_, values): &(&str, Vec<Value>)| values[row].logical.clone();
                example.keys.iter().map(column).collect()
            })
            .collect();
        assert_eq!(reference_starts(&rows), example.starts, "{}", example.name);
    }
}

#[test]
fn every_kernel_passes_the_checks_on_every_path() {
    on_every_path(|kernel, force| {
        for (name, check) in CHECKS {
            let cases = check(kernel, force).unwrap_or_else(|e| panic!("{name}, {force:?}: {e}"));
            assert!(cases > 0, "{name} ran nothing");
        }
    });
}

/// 3^n sequences in 2^(n-1) cuts each, a third of them, by first value, in each
/// of three threads. The empty stream is among the short sequences.
#[test]
fn every_sequence_up_to_length_8_in_every_cut() {
    let cases = |n: u32| 3usize.pow(n) * 2usize.pow(n - 1);
    assert_eq!(cases(8), 839_808);
    let third = (1..=8).map(cases).sum::<usize>() / 3;
    let check = move |first| {
        on_every_path(|kernel, force| {
            let checked = check_sequences(kernel, force, 1..=8, Some(first));
            assert_eq!(checked, Ok(third), "{force:?}");
        });
    };
    let threads = [0, 1, 2].map(|first| std::thread::spawn(move || check(first)));
    for thread in threads {
        thread.join().unwrap();
    }
}

/// Each fault with the first check that must reject it, on the path it breaks.
#[test]
fn every_fault_is_rejected() {
    use Fault::*;
    let killed_by = [
        (BatchReset, "short sequences"),
        (EmptyBatchDropsState, "examples"),
        (NullPayloadCompared, "short sequences"),
        (NullIgnored, "short sequences"),
        (NullUnequal, "short sequences"),
        (FloatBits, "examples"),
        (NanUnequal, "examples"),
        (DictionaryIndices, "examples"),
        (FirstKeyOnly, "examples"),
        (CompositeAnd, "examples"),
        (LastLaneSkipped, "widths"),
        (TailSkipped, "short sequences"),
        (PaddingLeak, "short sequences"),
        (GlobalGroups, "short sequences"),
        (EchoedPath, "widths"),
        (SilentFallback, "widths"),
        (ScanFallback, "widths"),
        (OneStepFallback, "widths"),
    ];
    for (fault, killer) in killed_by {
        let (_, check) = CHECKS.iter().find(|(name, _)| *name == killer).unwrap();
        let mutant = Double { fault: Some(fault) };
        assert!(
            check(&mutant, Some("wide")).is_err(),
            "{killer} does not reject {fault:?}"
        );
    }
}

/// Every lie about the path gives the right starts, so only the evidence tells.
#[test]
fn a_fake_path_is_rejected_for_its_evidence() {
    let stream = [vec![array("int64", &vec![parse("int64", "1"); 20], 0, 0)]];
    for (fault, why) in [
        (Fault::EchoedPath, "scalar decided 19 rows in batch 0"),
        (Fault::SilentFallback, "the kernel chose scalar"),
        (Fault::ScanFallback, "scalar decided 19 rows in batch 0"),
    ] {
        let mutant = Double { fault: Some(fault) };
        assert!(verify(&[0], 20, &mutant.run(&stream, Some("wide")).unwrap()).is_ok());
        let refused = observe(&mutant, &stream, Some("wide")).unwrap_err();
        assert!(refused.contains(why), "{refused}");
    }
}

/// The one whole step of the stream runs on `scalar`, inside the `wide` scan.
/// The other batches leave 14 rows that `scalar` might have taken, so a sum
/// over the stream would hide it.
#[test]
fn the_tails_of_other_batches_do_not_pay_for_a_whole_step() {
    let ones = |rows| vec![array("int64", &vec![parse("int64", "1"); rows], 0, 0)];
    let stream = [ones(9), ones(8), ones(8)];
    let mutant = Double {
        fault: Some(Fault::OneStepFallback),
    };
    let ran = mutant.run(&stream, Some("wide")).unwrap();
    assert!(verify(&[0], 25, &ran).is_ok());
    assert_eq!(ran.path, "wide");
    assert_eq!(
        ran.work,
        [("scalar", 8), ("wide", 7), ("wide", 7)].map(|counted| Work::from([counted]))
    );
    let refused = observe(&mutant, &stream, Some("wide")).unwrap_err();
    assert!(
        refused.contains("scalar decided 8 rows in batch 0"),
        "{refused}"
    );
    assert!(observe(&Double { fault: None }, &stream, Some("wide")).is_ok());
}

/// `scalar` may take each batch's tail, and in no batch a row more.
#[test]
fn a_remainder_may_take_the_tail_and_no_more() {
    /// Runs `wide` and reports `scalar` for this many rows of each batch.
    struct Reported([usize; 3]);
    impl BoundaryKernel for Reported {
        fn paths(&self) -> Vec<Path> {
            Double { fault: None }.paths()
        }

        fn run(&self, batches: &[Batch], force: Option<&str>) -> Result<Observation, String> {
            let mut observed = Double { fault: None }.run(batches, force)?;
            for (work, scalar) in observed.work.iter_mut().zip(self.0) {
                *work.get_mut("wide").unwrap() -= scalar;
                work.insert("scalar", scalar);
            }
            Ok(observed)
        }
    }
    let ones = |rows| vec![array("int64", &vec![parse("int64", "1"); rows], 0, 0)];
    let stream = [ones(9), ones(16), ones(20)];
    let judge = |scalar| observe(&Reported(scalar), &stream, Some("wide")).map(|_| ());
    assert_eq!(judge([0, 7, 3]), Ok(()));
    for more in [[1, 0, 0], [0, 8, 0], [0, 0, 4]] {
        assert!(judge(more).is_err(), "{more:?}");
    }
}
