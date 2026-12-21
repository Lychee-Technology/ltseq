//! Rows of an Arrow array copied into buffers of their own, without what no
//! reader of them can see.
//!
//! Arrow's kernels copy the range a value stands for, whether or not the
//! value can be read. A NULL list may stand for elements, and a list view
//! for any part of its child, so 64 NULL list views of a whole child of
//! 100,000 numbers copied as 51 MB out of 1.6 MB (#582, R7-F1). [`copied`]
//! walks the array from the top and takes the NULLs of each level to the
//! levels below: a value under a NULL, its own or that of a list, struct or
//! union above it, takes its slot where the layout needs one and nothing
//! else. That is decided before anything is allocated for it.
//!
//! Nor does a copy hold twice what several values of an array share: views,
//! list views and dense unions keep sharing it. So no level of a copy is
//! larger than the same level of its array.

use std::iter::repeat_n;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{
    make_array, Array, ArrayData, ArrayRef, AsArray, BooleanBufferBuilder, Capacities,
    MutableArrayData, OffsetSizeTrait, PrimitiveArray, RunArray, UnionArray,
};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Int16Type, Int32Type, Int64Type, RunEndIndexType,
};
use datafusion::arrow::error::ArrowError;

/// Which rows of an array to copy, in the order they are copied.
#[derive(Default)]
pub(crate) struct Rows {
    parts: Vec<Part>,
    len: usize,
}

#[derive(Clone, Copy)]
enum Part {
    /// Rows of the array.
    Kept { start: usize, len: usize },
    /// Rows that something above hides: slots that hold NULL.
    Hidden(usize),
}

impl Rows {
    /// The first `len` rows.
    pub(crate) fn first(len: usize) -> Self {
        let mut rows = Rows::default();
        rows.keep(0, len);
        rows
    }

    fn keep(&mut self, start: usize, len: usize) {
        if len == 0 {
            return;
        }
        self.len += len;
        match self.parts.last_mut() {
            Some(Part::Kept { start: s, len: l }) if *s + *l == start => *l += len,
            _ => self.parts.push(Part::Kept { start, len }),
        }
    }

    fn hide(&mut self, len: usize) {
        if len == 0 {
            return;
        }
        self.len += len;
        match self.parts.last_mut() {
            Some(Part::Hidden(l)) => *l += len,
            _ => self.parts.push(Part::Hidden(len)),
        }
    }

    /// These rows, those that are NULL in `nulls` hidden: what the levels
    /// below an array with those NULLs are copied by.
    fn below(&self, nulls: Option<&NullBuffer>) -> Rows {
        let mut rows = Rows::default();
        for part in &self.parts {
            match (*part, nulls) {
                (Part::Kept { start, len }, None) => rows.keep(start, len),
                (Part::Kept { start, len }, Some(nulls)) => {
                    let mut at = 0;
                    for (from, to) in nulls.slice(start, len).valid_slices() {
                        rows.hide(from - at);
                        rows.keep(start + from, to - from);
                        at = to;
                    }
                    rows.hide(len - at);
                }
                (Part::Hidden(len), _) => rows.hide(len),
            }
        }
        rows
    }

    /// The elements of these rows of lists of `size` elements each.
    fn times(&self, size: usize) -> Rows {
        let mut rows = Rows::default();
        for part in &self.parts {
            match *part {
                Part::Kept { start, len } => rows.keep(start * size, len * size),
                Part::Hidden(len) => rows.hide(len * size),
            }
        }
        rows
    }

    /// The NULLs of these rows of an array with `nulls`.
    fn nulls(&self, nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
        let mut valid = BooleanBufferBuilder::new(self.len);
        for part in &self.parts {
            match (*part, nulls) {
                (Part::Kept { len, .. }, None) => valid.append_n(len, true),
                (Part::Kept { start, len }, Some(nulls)) => {
                    valid.append_buffer(&nulls.inner().slice(start, len));
                }
                (Part::Hidden(len), _) => valid.append_n(len, false),
            }
        }
        Some(NullBuffer::new(valid.finish())).filter(|nulls| nulls.null_count() > 0)
    }

    /// Each row's index, or `None` for a hidden one.
    fn indices(&self) -> impl Iterator<Item = Option<usize>> + '_ {
        self.parts.iter().flat_map(|part| {
            let (start, len, kept) = match *part {
                Part::Kept { start, len } => (start, len, true),
                Part::Hidden(len) => (0, len, false),
            };
            (start..start + len).map(move |i| kept.then_some(i))
        })
    }
}

impl FromIterator<usize> for Rows {
    fn from_iter<I: IntoIterator<Item = usize>>(indices: I) -> Self {
        let mut rows = Rows::default();
        indices.into_iter().for_each(|index| rows.keep(index, 1));
        rows
    }
}

/// The `rows` of `array`, in buffers that hold them and nothing else, at
/// every level but one: a dictionary's values are the array's own.
pub(crate) fn copied(array: &ArrayRef, rows: &Rows) -> Result<ArrayRef, ArrowError> {
    let below = || rows.below(array.nulls());
    let (buffers, children) = match array.data_type() {
        DataType::Utf8 => return bytes(array, array.as_string::<i32>().value_offsets(), &below()),
        DataType::LargeUtf8 => {
            return bytes(array, array.as_string::<i64>().value_offsets(), &below())
        }
        DataType::Binary => {
            return bytes(array, array.as_binary::<i32>().value_offsets(), &below())
        }
        DataType::LargeBinary => {
            return bytes(array, array.as_binary::<i64>().value_offsets(), &below())
        }
        DataType::Utf8View => {
            let array = array.as_string_view();
            (
                views(array.views(), array.data_buffers(), &below()),
                Vec::new(),
            )
        }
        DataType::BinaryView => {
            let array = array.as_binary_view();
            (
                views(array.views(), array.data_buffers(), &below()),
                Vec::new(),
            )
        }
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            let (offsets, elements) = lists(array.value_offsets(), &below())?;
            (vec![offsets], vec![copied(array.values(), &elements)?])
        }
        DataType::LargeList(_) => {
            let array = array.as_list::<i64>();
            let (offsets, elements) = lists(array.value_offsets(), &below())?;
            (vec![offsets], vec![copied(array.values(), &elements)?])
        }
        DataType::Map(_, _) => {
            let array = array.as_map();
            let (offsets, entries) = lists(array.value_offsets(), &below())?;
            let from = Arc::new(array.entries().clone()) as ArrayRef;
            (vec![offsets], vec![copied(&from, &entries)?])
        }
        DataType::ListView(_) => {
            let array = array.as_list_view::<i32>();
            let (places, elements) =
                list_views(array.value_offsets(), array.value_sizes(), &below())?;
            (places, vec![copied(array.values(), &elements)?])
        }
        DataType::LargeListView(_) => {
            let array = array.as_list_view::<i64>();
            let (places, elements) =
                list_views(array.value_offsets(), array.value_sizes(), &below())?;
            (places, vec![copied(array.values(), &elements)?])
        }
        DataType::FixedSizeList(_, size) => {
            let elements = below().times(size.as_usize());
            let values = array.as_fixed_size_list().values();
            (Vec::new(), vec![copied(values, &elements)?])
        }
        DataType::Struct(_) => {
            let below = below();
            let columns = array.as_struct().columns().iter();
            let columns = columns.map(|column| copied(column, &below));
            (Vec::new(), columns.collect::<Result<_, _>>()?)
        }
        DataType::Union(_, _) => union(array.as_union(), rows)?,
        DataType::RunEndEncoded(ends, _) => {
            let children = match ends.data_type() {
                DataType::Int16 => runs::<Int16Type>(array.as_run(), rows)?,
                DataType::Int32 => runs::<Int32Type>(array.as_run(), rows)?,
                DataType::Int64 => runs::<Int64Type>(array.as_run(), rows)?,
                other => unreachable!("run ends of type {other}"),
            };
            (Vec::new(), children)
        }
        // Values of a fixed width, which a NULL takes too, and the keys of a
        // dictionary.
        _ => return flat(array, rows, Capacities::Array(rows.len)),
    };
    let nulls = match array.data_type() {
        // These have no NULLs of their own.
        DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => None,
        _ => rows.nulls(array.nulls()),
    };
    let data = ArrayData::builder(array.data_type().clone())
        .len(rows.len)
        .nulls(nulls)
        .buffers(buffers)
        .child_data(children.iter().map(|child| child.to_data()).collect());
    // SAFETY: every offset, size, view and type id is one of `array`, which
    // is valid, moved with what it stands for, or stands for nothing; the
    // children have the length and the type of what was asked of them. Not
    // checked, as `MutableArrayData` does not: that would read every byte
    // again, and refuse an input whose fields hold NULLs they do not declare.
    Ok(make_array(unsafe { data.build_unchecked() }))
}

/// The `rows` of an array that has no level below, or only a dictionary's
/// values, which are shared.
fn flat(array: &ArrayRef, rows: &Rows, capacities: Capacities) -> Result<ArrayRef, ArrowError> {
    let data = array.to_data();
    let hides = rows
        .parts
        .iter()
        .any(|part| matches!(part, Part::Hidden(_)));
    let mut copy = MutableArrayData::with_capacities(vec![&data], hides, capacities);
    for part in &rows.parts {
        match *part {
            Part::Kept { start, len } => copy.try_extend(0, start, start + len)?,
            Part::Hidden(len) => copy.try_extend_nulls(len)?,
        }
    }
    Ok(make_array(copy.freeze()))
}

/// The `rows` of an array of strings or binary values; NULLs are hidden.
fn bytes<O: OffsetSizeTrait>(
    array: &ArrayRef,
    offsets: &[O],
    rows: &Rows,
) -> Result<ArrayRef, ArrowError> {
    let kept = rows.parts.iter().map(|part| match *part {
        Part::Kept { start, len } => offsets[start + len].as_usize() - offsets[start].as_usize(),
        Part::Hidden(_) => 0,
    });
    let size = kept.sum();
    flat(array, rows, Capacities::Binary(rows.len, Some(size)))
}

fn offset<O: OffsetSizeTrait>(at: usize) -> Result<O, ArrowError> {
    O::from_usize(at).ok_or(ArrowError::OffsetOverflowError(at))
}

/// The offsets of `rows` of an array of lists, and the elements they hold.
fn lists<O: OffsetSizeTrait>(offsets: &[O], rows: &Rows) -> Result<(Buffer, Rows), ArrowError> {
    let mut new = Vec::with_capacity(rows.len + 1);
    new.push(O::zero());
    let mut elements = Rows::default();
    for part in &rows.parts {
        match *part {
            Part::Kept { start, len } => {
                let first = offsets[start].as_usize();
                for end in &offsets[start + 1..=start + len] {
                    new.push(offset(elements.len + end.as_usize() - first)?);
                }
                elements.keep(first, offsets[start + len].as_usize() - first);
            }
            Part::Hidden(len) => new.extend(repeat_n(offset::<O>(elements.len)?, len)),
        }
    }
    Ok((Buffer::from_vec(new), elements))
}

/// The offsets and sizes of `rows` of an array of list views, and the
/// elements they hold, each once however many views hold it.
fn list_views<O: OffsetSizeTrait>(
    offsets: &[O],
    sizes: &[O],
    rows: &Rows,
) -> Result<(Vec<Buffer>, Rows), ArrowError> {
    let span = |row: usize| {
        let start = offsets[row].as_usize();
        Some(start..start + sizes[row].as_usize()).filter(|span| !span.is_empty())
    };
    let spans: Vec<Range<usize>> = rows.indices().flatten().filter_map(span).collect();
    let (elements, places) = shared(&spans);
    let mut places = places.into_iter();
    let mut new_offsets = Vec::with_capacity(rows.len);
    let mut new_sizes = Vec::with_capacity(rows.len);
    for row in rows.indices() {
        let place = row.and_then(span).and_then(|span| {
            let place = places.next()?;
            Some((place, span.len()))
        });
        let (place, size) = place.unwrap_or_default();
        new_offsets.push(offset::<O>(place)?);
        new_sizes.push(offset::<O>(size)?);
    }
    let places = vec![Buffer::from_vec(new_offsets), Buffer::from_vec(new_sizes)];
    Ok((places, elements))
}

/// What `spans` cover, each index once and in increasing order, and where
/// each span starts in that. No span is empty.
fn shared(spans: &[Range<usize>]) -> (Rows, Vec<usize>) {
    let mut by_start: Vec<usize> = (0..spans.len()).collect();
    by_start.sort_by_key(|&i| spans[i].start);
    let mut covered = Rows::default();
    let mut places = vec![0; spans.len()];
    // The end of what is covered, and how far left it moves.
    let (mut end, mut moved) = (0, 0);
    for i in by_start {
        let span = &spans[i];
        if span.start > end {
            moved += span.start - end;
            end = span.start;
        }
        places[i] = span.start - moved;
        if span.end > end {
            covered.keep(end, span.end - end);
            end = span.end;
        }
    }
    (covered, places)
}

/// The buffers of `rows` of an array of views: the views, then the bytes of
/// those too long to hold their own, each once however many views show it.
/// NULLs are hidden.
fn views(views: &[u128], buffers: &[Buffer], rows: &Rows) -> Vec<Buffer> {
    /// The longest value a view holds itself.
    const INLINE: u32 = 12;
    /// The most bytes put in one buffer, unless one part of a buffer that
    /// the views cover has more.
    const MOST: usize = i32::MAX as usize;
    // A view is its length, its first four bytes, its buffer and its offset
    // there, 32 bits each from the lowest.
    let long = |view: u128| view as u32 > INLINE;
    let buffer_of = |view: u128| (view >> 64) as u32 as usize;
    let offset_of = |view: u128| (view >> 96) as usize;

    // Where each buffer starts if they are laid out one after another, with
    // a gap between two so that no span covers bytes of both.
    let mut starts = Vec::with_capacity(buffers.len());
    let mut next = 0;
    for buffer in buffers {
        starts.push(next);
        next += buffer.len() + 1;
    }
    let kept = rows.indices().flatten().map(|row| views[row]);
    let spans: Vec<Range<usize>> = kept
        .filter(|&view| long(view))
        .map(|view| {
            let start = starts[buffer_of(view)] + offset_of(view);
            start..start + view as u32 as usize
        })
        .collect();
    let (covered, places) = shared(&spans);

    // The parts of each new buffer, and where the buffer starts among the
    // bytes covered. A part is never split, so a view's bytes are together.
    let mut blocks: Vec<(usize, usize, Vec<Range<usize>>)> = Vec::new();
    let mut at = 0;
    for part in &covered.parts {
        let Part::Kept { start, len } = *part else {
            unreachable!("nothing hidden is covered");
        };
        if blocks.last().is_none_or(|(_, size, _)| size + len > MOST) {
            blocks.push((at, 0, Vec::new()));
        }
        let (_, size, parts) = blocks.last_mut().expect("a buffer to add to");
        *size += len;
        parts.push(start..start + len);
        at += len;
    }

    let mut places = places.into_iter();
    let new_views: Vec<u128> = rows
        .indices()
        .map(|row| match row.map(|row| views[row]) {
            None => 0,
            Some(view) if !long(view) => view,
            Some(view) => {
                let place = places.next().expect("a place for each long view");
                let block = blocks.partition_point(|(start, ..)| *start <= place) - 1;
                let offset = (place - blocks[block].0) as u128;
                (view & u128::from(u64::MAX)) | ((block as u128) << 64) | (offset << 96)
            }
        })
        .collect();
    let mut new = vec![Buffer::from_vec(new_views)];
    new.extend(blocks.into_iter().map(|(_, size, parts)| {
        let mut bytes = Vec::with_capacity(size);
        for part in parts {
            let buffer = starts.partition_point(|&start| start <= part.start) - 1;
            let from = part.start - starts[buffer];
            bytes.extend_from_slice(&buffers[buffer][from..from + part.len()]);
        }
        Buffer::from_vec(bytes)
    }));
    new
}

/// The buffers and children of `rows` of a union. Only the child a row's
/// type id names holds its value: in a sparse union, the row's slot in the
/// others is hidden.
fn union(array: &UnionArray, rows: &Rows) -> Result<(Vec<Buffer>, Vec<ArrayRef>), ArrowError> {
    let ids = array.type_ids();
    let fields: Vec<i8> = array.fields().iter().map(|(id, _)| id).collect();
    let child = |id: i8| {
        let child = fields.iter().position(|&field| field == id);
        child.expect("a type id of the union")
    };
    let mut below: Vec<Rows> = fields.iter().map(|_| Rows::default()).collect();
    let mut new_ids: Vec<i8> = Vec::with_capacity(rows.len);
    let mut buffers = Vec::with_capacity(2);
    if let Some(offsets) = array.offsets() {
        // The value each kept row names, and its place among those its child
        // keeps.
        let mut spans: Vec<Vec<Range<usize>>> = vec![Vec::new(); fields.len()];
        for row in rows.indices().flatten() {
            let from = offsets[row].as_usize();
            spans[child(ids[row])].push(from..from + 1);
        }
        let mut places = Vec::with_capacity(fields.len());
        for (below, spans) in below.iter_mut().zip(spans) {
            let (values, at) = shared(&spans);
            *below = values;
            places.push(at.into_iter());
        }
        let names: Vec<Option<(i8, usize)>> = rows
            .indices()
            .map(|row| {
                let id = ids[row?];
                Some((id, places[child(id)].next()?))
            })
            .collect();
        // A hidden row names a value too, and the offsets into a child may
        // not go back: it names that of the row before it, or of the first
        // row kept if none is.
        let first = names.iter().flatten().next().copied();
        if first.is_none() && rows.len > 0 {
            below[0].hide(1);
        }
        let mut name = first.or(fields.first().map(|&id| (id, 0)));
        let mut new_offsets: Vec<i32> = Vec::with_capacity(rows.len);
        for row in names {
            name = row.or(name);
            let (id, at) = name.expect("a union of some type");
            new_ids.push(id);
            new_offsets.push(offset(at)?);
        }
        buffers.push(Buffer::from_vec(new_ids));
        buffers.push(Buffer::from_vec(new_offsets));
    } else {
        for part in &rows.parts {
            match *part {
                Part::Kept { start, len } => {
                    let mut at = start;
                    for run in ids[start..start + len].chunk_by(|a, b| a == b) {
                        let named = child(run[0]);
                        for (c, below) in below.iter_mut().enumerate() {
                            if c == named {
                                below.keep(at, run.len());
                            } else {
                                below.hide(run.len());
                            }
                        }
                        new_ids.extend_from_slice(run);
                        at += run.len();
                    }
                }
                Part::Hidden(len) => {
                    below.iter_mut().for_each(|below| below.hide(len));
                    new_ids.extend(repeat_n(fields[0], len));
                }
            }
        }
        buffers.push(Buffer::from_vec(new_ids));
    }
    let children = fields.iter().zip(&below);
    let children = children.map(|(&id, below)| copied(array.child(id), below));
    Ok((buffers, children.collect::<Result<_, _>>()?))
}

/// The run ends and values of `rows` of a run-end encoded array. Rows of one
/// run stay in one, whatever was left out between them, and hidden rows are
/// in the run of a row beside them.
fn runs<R: RunEndIndexType>(array: &RunArray<R>, rows: &Rows) -> Result<Vec<ArrayRef>, ArrowError> {
    let run_ends = array.run_ends();
    let mut values = Rows::default();
    let mut ends: Vec<R::Native> = Vec::new();
    // The run of the last row kept.
    let mut last = None;
    let mut total = 0;
    let end =
        |total: usize| R::Native::from_usize(total).ok_or(ArrowError::RunEndIndexOverflowError);
    for part in &rows.parts {
        match *part {
            Part::Kept { start, len } => {
                let mut run = run_ends.get_physical_index(start);
                let mut at = start;
                while at < start + len {
                    let stop = run_ends.values()[run].as_usize() - run_ends.offset();
                    let stop = stop.min(start + len);
                    total += stop - at;
                    if last != Some(run) {
                        values.keep(run, 1);
                        ends.push(end(total)?);
                        last = Some(run);
                    }
                    *ends.last_mut().expect("a run") = end(total)?;
                    at = stop;
                    run += 1;
                }
            }
            Part::Hidden(len) => {
                total += len;
                if let Some(last) = ends.last_mut() {
                    *last = end(total)?;
                }
            }
        }
    }
    if ends.is_empty() && total > 0 {
        values.hide(1);
        ends.push(end(total)?);
    }
    let ends = PrimitiveArray::<R>::new(ends.into(), None);
    Ok(vec![
        Arc::new(ends) as ArrayRef,
        copied(array.values(), &values)?,
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::in_place::{tests::arrays_of_every_type, InPlace};

    /// The address and length of each buffer of `data` but those of the
    /// values of its dictionaries.
    fn buffers(data: &ArrayData, out: &mut Vec<Range<usize>>) {
        let nulls = data.nulls().map(|nulls| nulls.buffer());
        for buffer in data.buffers().iter().chain(nulls) {
            let start = buffer.as_ptr() as usize;
            out.push(start..start + buffer.len());
        }
        if !matches!(data.data_type(), DataType::Dictionary(_, _)) {
            data.child_data().iter().for_each(|d| buffers(d, out));
        }
    }

    /// Rows of arrays of every type, at the top and two levels deep, copied
    /// whole, in pieces and with hidden rows among them, from the array and
    /// from a slice of it: each kept row has its value, in a valid array of
    /// the same type that shares no buffer.
    #[test]
    fn the_rows_copied_have_their_values_in_buffers_of_their_own() {
        let mut hidden_rows = 0;
        for whole in arrays_of_every_type() {
            let slice = whole.slice(3, whole.len() - 4);
            for array in [whole, slice] {
                let len = array.len();
                let mut pieces = Rows::default();
                pieces.hide(2);
                for start in (0..len).step_by(5) {
                    pieces.keep(start, 2.min(len - start));
                    pieces.hide(start % 3);
                }
                let mut hidden = Rows::default();
                hidden.hide(3);
                let every_third: Rows = (0..len).step_by(3).collect();
                let none = Rows::default();
                let mut input = Vec::new();
                buffers(&array.to_data(), &mut input);
                for rows in [Rows::first(len), pieces, hidden, every_third, none] {
                    let what = array.data_type();
                    let copy = copied(&array, &rows).expect("copy");
                    assert_eq!(copy.data_type(), what);
                    assert_eq!(copy.len(), rows.len, "{what}");
                    let data = copy.to_data();
                    data.validate_full()
                        .unwrap_or_else(|e| panic!("{what}: {e}"));
                    let (new, old) = (InPlace::new(&copy), InPlace::new(&array));
                    let nulls = copy.logical_nulls();
                    for (i, row) in rows.indices().enumerate() {
                        match row {
                            Some(row) => assert!(new.same(i, &old, row), "{what}: row {row}"),
                            // A run or a union names a value for every row.
                            None if copy.nulls().is_some() => {
                                assert!(nulls.as_ref().is_some_and(|n| n.is_null(i)), "{what}");
                                hidden_rows += 1;
                            }
                            None => {}
                        }
                    }
                    let mut own = Vec::new();
                    buffers(&data, &mut own);
                    for buffer in own.iter().filter(|buffer| !buffer.is_empty()) {
                        assert!(
                            !input.iter().any(|b| b.contains(&buffer.start)),
                            "{what}: a buffer of the input is kept"
                        );
                    }
                }
            }
        }
        assert!(hidden_rows > 1000, "{hidden_rows}");
    }
}
