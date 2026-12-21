//! The values of an Arrow array, hashed and compared where they are.
//!
//! Arrow's row format gives any value as bytes to look up in a map, but it
//! writes the values out first, many at a time. The size of an array does
//! not bound what that takes: views, and list views, can share the bytes
//! they stand for, so a thousand strings of 128 KB in one buffer of 128 KB
//! took 137 MB to encode (#582, R6-F1). [`InPlace`] reads a value out of the
//! array's own buffers, and hashing or comparing one allocates nothing,
//! however long it is.

use std::hash::Hasher;
use std::ops::Range;

use datafusion::arrow::array::{Array, AsArray, BooleanArray, OffsetSizeTrait, UnionArray};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Int16Type, Int32Type, Int64Type, RunEndIndexType,
};
use datafusion::arrow::downcast_dictionary_array;

/// Reads the values of one array, of any type.
///
/// Two values are the same if the row format encodes them the same: NULL is
/// the same as NULL whatever lies under it, floats are compared by their
/// bits, and a value in a dictionary or a run by what it is, not by its key.
/// It takes space for each level of the array's type, not for its values.
pub(crate) struct InPlace<'a> {
    nulls: Option<&'a NullBuffer>,
    kind: Kind<'a>,
}

/// Where something of a row is: its bytes, its elements, or its value.
type At<'a, T> = Box<dyn Fn(usize) -> T + 'a>;

enum Kind<'a> {
    /// Every value is NULL.
    Null,
    Boolean(&'a BooleanArray),
    /// Values of `width` bytes each.
    Fixed {
        bytes: Buffer,
        width: usize,
    },
    Bytes(At<'a, &'a [u8]>),
    List(At<'a, Range<usize>>, Box<InPlace<'a>>),
    Struct(Vec<InPlace<'a>>),
    /// The children by their type ids.
    Union(&'a UnionArray, Vec<(i8, InPlace<'a>)>),
    /// A dictionary's or a run-end encoded array's values.
    Shared(At<'a, usize>, Box<InPlace<'a>>),
}

impl<'a> InPlace<'a> {
    pub(crate) fn new(array: &'a dyn Array) -> Self {
        let child = |array: &'a dyn Array| Box::new(InPlace::new(array));
        let kind = match array.data_type() {
            DataType::Null => Kind::Null,
            DataType::Boolean => Kind::Boolean(array.as_boolean()),
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                Kind::Bytes(Box::new(|i| array.value(i).as_bytes()))
            }
            DataType::LargeUtf8 => {
                let array = array.as_string::<i64>();
                Kind::Bytes(Box::new(|i| array.value(i).as_bytes()))
            }
            DataType::Utf8View => {
                let array = array.as_string_view();
                Kind::Bytes(Box::new(|i| array.value(i).as_bytes()))
            }
            DataType::Binary => {
                let array = array.as_binary::<i32>();
                Kind::Bytes(Box::new(|i| array.value(i)))
            }
            DataType::LargeBinary => {
                let array = array.as_binary::<i64>();
                Kind::Bytes(Box::new(|i| array.value(i)))
            }
            DataType::BinaryView => {
                let array = array.as_binary_view();
                Kind::Bytes(Box::new(|i| array.value(i)))
            }
            DataType::FixedSizeBinary(_) => {
                let array = array.as_fixed_size_binary();
                Kind::Bytes(Box::new(|i| array.value(i)))
            }
            DataType::List(_) => {
                let array = array.as_list::<i32>();
                Kind::List(between(array.value_offsets()), child(array.values()))
            }
            DataType::LargeList(_) => {
                let array = array.as_list::<i64>();
                Kind::List(between(array.value_offsets()), child(array.values()))
            }
            DataType::Map(_, _) => {
                let array = array.as_map();
                Kind::List(between(array.value_offsets()), child(array.entries()))
            }
            DataType::ListView(_) => {
                let array = array.as_list_view::<i32>();
                let at = from(array.value_offsets(), array.value_sizes());
                Kind::List(at, child(array.values()))
            }
            DataType::LargeListView(_) => {
                let array = array.as_list_view::<i64>();
                let at = from(array.value_offsets(), array.value_sizes());
                Kind::List(at, child(array.values()))
            }
            DataType::FixedSizeList(_, _) => {
                let array = array.as_fixed_size_list();
                let len = array.value_length().as_usize();
                let at = move |i| {
                    let start = array.value_offset_at(i);
                    start..start + len
                };
                Kind::List(Box::new(at), child(array.values()))
            }
            DataType::Struct(_) => {
                let columns = array.as_struct().columns().iter();
                Kind::Struct(columns.map(|c| InPlace::new(c.as_ref())).collect())
            }
            DataType::Union(fields, _) => {
                let array = array.as_union();
                let children = fields
                    .iter()
                    .map(|(id, _)| (id, InPlace::new(array.child(id).as_ref())))
                    .collect();
                Kind::Union(array, children)
            }
            DataType::Dictionary(_, _) => downcast_dictionary_array!(
                array => {
                    let keys = array.keys().values();
                    Kind::Shared(Box::new(|i| keys[i].as_usize()), child(array.values()))
                }
                _ => unreachable!("a dictionary"),
            ),
            DataType::RunEndEncoded(ends, _) => match ends.data_type() {
                DataType::Int16 => runs::<Int16Type>(array),
                DataType::Int32 => runs::<Int32Type>(array),
                DataType::Int64 => runs::<Int64Type>(array),
                other => unreachable!("run ends of type {other}"),
            },
            primitive => {
                let width = primitive
                    .primitive_width()
                    .expect("every other type has a fixed width");
                let data = array.to_data();
                Kind::Fixed {
                    bytes: data.buffers()[0]
                        .slice_with_length(data.offset() * width, data.len() * width),
                    width,
                }
            }
        };
        InPlace {
            nulls: array.nulls(),
            kind,
        }
    }

    /// Where value `i` is once dictionaries and runs are followed, or `None`
    /// if it is NULL.
    fn found(&self, mut i: usize) -> Option<(&Self, usize)> {
        let mut values = self;
        loop {
            if values.nulls.is_some_and(|nulls| nulls.is_null(i)) {
                return None;
            }
            match &values.kind {
                Kind::Null => return None,
                Kind::Shared(at, shared) => (values, i) = (shared, at(i)),
                _ => return Some((values, i)),
            }
        }
    }

    /// Feeds value `i` to `hasher`, the same way for values that are the
    /// [`InPlace::same`].
    pub(crate) fn hash(&self, i: usize, hasher: &mut impl Hasher) {
        let Some((values, i)) = self.found(i) else {
            return hasher.write_u8(0);
        };
        hasher.write_u8(1);
        match &values.kind {
            Kind::Null | Kind::Shared(..) => unreachable!("followed"),
            Kind::Boolean(array) => hasher.write_u8(array.value(i).into()),
            Kind::Fixed { bytes, width } => hasher.write(&bytes[i * width..][..*width]),
            Kind::Bytes(at) => {
                let bytes = at(i);
                hasher.write_usize(bytes.len());
                hasher.write(bytes);
            }
            Kind::List(at, elements) => {
                let range = at(i);
                hasher.write_usize(range.len());
                range.for_each(|i| elements.hash(i, hasher));
            }
            Kind::Struct(fields) => fields.iter().for_each(|field| field.hash(i, hasher)),
            Kind::Union(array, children) => {
                let id = array.type_id(i);
                hasher.write_i8(id);
                child(children, id).hash(array.value_offset(i), hasher);
            }
        }
    }

    /// Whether value `i` is the same as value `j` of `other`, whose array has
    /// the same type.
    pub(crate) fn same(&self, i: usize, other: &Self, j: usize) -> bool {
        let ((a, i), (b, j)) = match (self.found(i), other.found(j)) {
            (Some(a), Some(b)) => (a, b),
            (a, b) => return a.is_none() && b.is_none(),
        };
        match (&a.kind, &b.kind) {
            (Kind::Boolean(a), Kind::Boolean(b)) => a.value(i) == b.value(j),
            (Kind::Fixed { bytes: a, width }, Kind::Fixed { bytes: b, .. }) => {
                a[i * width..][..*width] == b[j * width..][..*width]
            }
            (Kind::Bytes(a), Kind::Bytes(b)) => a(i) == b(j),
            (Kind::List(at, a), Kind::List(bt, b)) => {
                let (at, bt) = (at(i), bt(j));
                at.len() == bt.len() && at.zip(bt).all(|(i, j)| a.same(i, b, j))
            }
            (Kind::Struct(a), Kind::Struct(b)) => a.iter().zip(b).all(|(a, b)| a.same(i, b, j)),
            (Kind::Union(at, a), Kind::Union(bt, b)) => {
                let id = at.type_id(i);
                id == bt.type_id(j)
                    && child(a, id).same(at.value_offset(i), child(b, id), bt.value_offset(j))
            }
            _ => unreachable!("arrays of one type"),
        }
    }

    /// About how many bytes value `i` takes in an array of its own: the same
    /// number for values that are the [`InPlace::same`]. It reads no string
    /// to tell, and no element of a list of numbers without NULLs.
    pub(crate) fn size(&self, i: usize) -> usize {
        let Some((values, i)) = self.found(i) else {
            return 1;
        };
        // The length, the offset or the view of a value of any length.
        const PLACE: usize = 16;
        match &values.kind {
            Kind::Null | Kind::Shared(..) => unreachable!("followed"),
            Kind::Boolean(_) => 1,
            Kind::Fixed { width, .. } => 1 + width,
            Kind::Bytes(at) => PLACE + at(i).len(),
            Kind::List(at, elements) => {
                PLACE
                    + match (&elements.kind, elements.nulls) {
                        (Kind::Fixed { width, .. }, None) => at(i).len() * (1 + width),
                        _ => at(i).map(|i| elements.size(i)).sum(),
                    }
            }
            Kind::Struct(fields) => 1 + fields.iter().map(|field| field.size(i)).sum::<usize>(),
            Kind::Union(array, children) => {
                1 + child(children, array.type_id(i)).size(array.value_offset(i))
            }
        }
    }
}

/// The elements of each list between two of `offsets`.
fn between<O: OffsetSizeTrait>(offsets: &[O]) -> At<'_, Range<usize>> {
    Box::new(|i| offsets[i].as_usize()..offsets[i + 1].as_usize())
}

/// The elements of each list view.
fn from<'a, O: OffsetSizeTrait>(offsets: &'a [O], sizes: &'a [O]) -> At<'a, Range<usize>> {
    Box::new(|i| {
        let start = offsets[i].as_usize();
        start..start + sizes[i].as_usize()
    })
}

fn runs<R: RunEndIndexType>(array: &dyn Array) -> Kind<'_> {
    let array = array.as_run::<R>();
    Kind::Shared(
        Box::new(|i| array.get_physical_index(i)),
        Box::new(InPlace::new(array.values().as_ref())),
    )
}

/// The child of a union with type id `id`.
fn child<'b, 'a>(children: &'b [(i8, InPlace<'a>)], id: i8) -> &'b InPlace<'a> {
    let mut children = children.iter();
    let found = children.find(|(child, _)| *child == id);
    &found.expect("a type id of the union").1
}

#[cfg(test)]
pub(crate) mod tests {
    use std::hash::DefaultHasher;
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, BinaryArray, BinaryViewArray, Decimal256Array, DictionaryArray,
        FixedSizeBinaryArray, FixedSizeListArray, Float64Array, Int32Array, Int8Array,
        LargeBinaryArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
        ListViewArray, MapArray, NullArray, RunArray, StringArray, StringViewArray, StructArray,
    };
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{i256, Field, Int8Type, UnionFields};
    use datafusion::arrow::row::{RowConverter, SortField};

    use super::*;

    const ROWS: usize = 24;

    /// `values` below lists, structs, a map, unions, a dictionary and runs.
    fn nested(values: &ArrayRef) -> Vec<ArrayRef> {
        let data_type = values.data_type().clone();
        let item = Arc::new(Field::new("item", data_type.clone(), true));
        let nulls = NullBuffer::from_iter((0..ROWS).map(|i| i % 7 != 3));
        // Lists of 0 to 2 elements; many are the same.
        let lengths = || (0..ROWS).map(|i| [2, 0, 1, 1][i % 4]);
        let total: usize = lengths().sum();
        let elements = values.slice(0, total);
        // Views that overlap, out of order.
        let starts = || (0..ROWS).map(|i| (i * 5) % 8);
        let sizes = || (0..ROWS).map(|i| i % 3);
        let pairs = Arc::new(Field::new("item", data_type.clone(), true));
        let fields = vec![
            (Arc::new(Field::new("a", data_type.clone(), true)), {
                Arc::clone(values)
            }),
            (
                Arc::new(Field::new("b", DataType::Int32, true)),
                Arc::new(Int32Array::from_iter(
                    (0..ROWS).map(|i| (i % 5 > 0).then_some(i as i32 % 2)),
                )) as ArrayRef,
            ),
        ];
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("keys", DataType::Int32, false)),
                Arc::new(Int32Array::from_iter_values(
                    (0..total).map(|i| i as i32 % 2),
                )) as ArrayRef,
            ),
            (
                Arc::new(Field::new("values", data_type.clone(), true)),
                Arc::clone(&elements),
            ),
        ]);
        let union = UnionFields::try_new(
            [2, 5],
            [
                Field::new("a", data_type.clone(), true),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .expect("fields");
        let ids = || ScalarBuffer::from_iter((0..ROWS).map(|i| [2_i8, 5, 2][i % 3]));
        let numbers = Arc::new(Int32Array::from_iter(
            (0..ROWS).map(|i| (i % 4 > 0).then_some(i as i32 % 2)),
        )) as ArrayRef;
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(ListArray::new(
                Arc::clone(&item),
                OffsetBuffer::from_lengths(lengths()),
                Arc::clone(&elements),
                Some(nulls.clone()),
            )),
            Arc::new(LargeListArray::new(
                Arc::clone(&item),
                OffsetBuffer::from_lengths(lengths()),
                elements,
                Some(nulls.clone()),
            )),
            Arc::new(ListViewArray::new(
                Arc::clone(&item),
                starts().map(|i| i as i32).collect(),
                sizes().map(|i| i as i32).collect(),
                Arc::clone(values),
                Some(nulls.clone()),
            )),
            Arc::new(LargeListViewArray::new(
                item,
                starts().map(|i| i as i64).collect(),
                sizes().map(|i| i as i64).collect(),
                Arc::clone(values),
                None,
            )),
            Arc::new(FixedSizeListArray::new(
                pairs,
                2,
                values.slice(1, 2 * (ROWS / 2 - 1)),
                Some(nulls.slice(0, ROWS / 2 - 1)),
            )),
            Arc::new(StructArray::from((
                fields,
                nulls.clone().into_inner().into_inner(),
            ))),
            Arc::new(MapArray::new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::from_lengths(lengths()),
                entries,
                Some(nulls),
                false,
            )),
            Arc::new(
                UnionArray::try_new(
                    union.clone(),
                    ids(),
                    None,
                    vec![Arc::clone(values), Arc::clone(&numbers)],
                )
                .expect("sparse union"),
            ),
            Arc::new(
                UnionArray::try_new(
                    union,
                    ids(),
                    Some((0..ROWS).map(|i| (i * 5 % ROWS) as i32).collect()),
                    vec![Arc::clone(values), numbers],
                )
                .expect("dense union"),
            ),
        ];
        arrays.push(Arc::new(
            RunArray::<Int16Type>::try_new(
                &(1..=ROWS as i16).map(|i| i * 2).collect::<Vec<_>>().into(),
                values.as_ref(),
            )
            .expect("runs"),
        ));
        arrays.push(dictionary(values));
        arrays
    }

    fn dictionary(values: &ArrayRef) -> ArrayRef {
        let keys = (0..ROWS).map(|i| (i % 6 > 0).then_some((i * 7 % ROWS) as i8));
        Arc::new(
            DictionaryArray::<Int8Type>::try_new(Int8Array::from_iter(keys), Arc::clone(values))
                .expect("dictionary"),
        )
    }

    /// Arrays with NULLs and values that repeat, short and long, and that
    /// differ in their last byte or in the sign of zero.
    fn flat() -> Vec<ArrayRef> {
        let long = ["x".repeat(40), "x".repeat(39) + "y", "x".repeat(39)];
        let words: Vec<Option<&str>> = (0..ROWS)
            .map(|i| {
                [
                    Some("a"),
                    Some(&long[0]),
                    None,
                    Some(""),
                    Some(&long[1]),
                    Some("ab"),
                    Some(&long[2]),
                    Some("a\0"),
                ][i * 3 % 8]
            })
            .collect();
        let bytes: Vec<Option<&[u8]>> = words.iter().map(|w| w.map(str::as_bytes)).collect();
        let floats = [Some(0.0), Some(-0.0), None, Some(f64::NAN), Some(-f64::NAN)];
        let fixed = words.iter().map(|w| w.map(|w| [w.len() as u8, 7, 7]));
        vec![
            Arc::new(NullArray::new(ROWS)),
            Arc::new(BooleanArray::from_iter(
                (0..ROWS).map(|i| [Some(true), None, Some(false)][i % 3]),
            )),
            Arc::new(Float64Array::from_iter((0..ROWS).map(|i| floats[i % 5]))),
            Arc::new(Decimal256Array::from_iter((0..ROWS).map(|i| {
                (i % 4 > 0).then_some(i256::from_parts(i as u128 % 2, i as i128 % 3))
            }))),
            Arc::new(StringArray::from(words.clone())),
            Arc::new(LargeStringArray::from(words.clone())),
            Arc::new(StringViewArray::from(words.clone())),
            Arc::new(BinaryArray::from(bytes.clone())),
            Arc::new(LargeBinaryArray::from(bytes.clone())),
            Arc::new(BinaryViewArray::from(bytes)),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(fixed, 3).expect("fixed size"),
            ),
        ]
    }

    /// Arrays of every type, at the top and at two levels of nesting.
    pub(crate) fn arrays_of_every_type() -> Vec<ArrayRef> {
        let mut arrays = flat();
        for array in flat() {
            let once = nested(&array);
            for array in &once {
                if array.len() >= ROWS {
                    arrays.extend(nested(&array.slice(array.len() - ROWS, ROWS)));
                }
            }
            arrays.extend(once);
        }
        arrays
    }

    /// Two values of an array, or of two slices of it, are the same exactly
    /// if Arrow's row format encodes them the same, and then they hash the
    /// same. For every type, at the top and at two levels of nesting.
    #[test]
    fn values_are_the_same_where_their_rows_are() {
        let hash = |values: &InPlace, i: usize| {
            let mut hasher = DefaultHasher::new();
            values.hash(i, &mut hasher);
            hasher.finish()
        };
        let mut checked = 0;
        for array in arrays_of_every_type() {
            let data_type = array.data_type().clone();
            let fields = vec![SortField::new(data_type.clone())];
            // Not a dictionary of lists or structs below another level.
            if !RowConverter::supports_fields(&fields) {
                continue;
            }
            let rows = RowConverter::new(fields)
                .and_then(|converter| converter.convert_columns(&[Arc::clone(&array)]))
                .expect("rows");
            let slice = array.slice(3, array.len() - 4);
            let (whole, part) = (InPlace::new(&array), InPlace::new(&slice));
            let (mut same, mut different) = (0, 0);
            for i in 0..array.len() {
                for j in 0..slice.len() {
                    let expected = rows.row(i) == rows.row(j + 3);
                    let what = format!("{data_type}: {i} and {}", j + 3);
                    assert_eq!(whole.same(i, &part, j), expected, "{what}");
                    assert_eq!(hash(&whole, i) == hash(&part, j), expected, "{what}");
                    // Values that are the same have one size.
                    assert!(!expected || whole.size(i) == part.size(j), "{what}");
                    same += usize::from(expected);
                    different += usize::from(!expected);
                }
            }
            assert!(same > slice.len(), "{data_type}");
            checked += usize::from(different > 0);
        }
        assert!(checked > 700, "{checked}");
    }
}
