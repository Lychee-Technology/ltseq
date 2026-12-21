//! `tail(n)`: the last `n` rows in table order, read in one pass (#582).
//!
//! `tail` used to count the rows (`len()`, an execution of the input at the
//! call) and then slice from `count - n`. On a sorted table the slice asked
//! the sort for `count` rows, so `sort("a").tail(5)` planned a top-k heap
//! as large as the table. Now `tail` is a plan like any other transform:
//! building it executes nothing, and executing it reads the input once.
//!
//! The rows are read in table order, as `sort` reads its input
//! (`sort::in_table_order`): the declared order, or, for a table without
//! one, the order of its plan on one partition. [`TailExec`] keeps the
//! batches that can still hold one of the last `n` rows and drops each
//! batch as soon as later rows cover the suffix, so it holds at most `n`
//! rows plus one batch. The rows it returns are copied out of their
//! batches ([`compact`]): a slice of an Arrow array keeps the whole array's
//! buffers, and the input's batches can be slices of something much larger
//! (a sort's output, an in-memory table), which a small tail would
//! otherwise keep alive for as long as its result lives. The copy holds the
//! rows' own values at every level: a list's elements, a dictionary's
//! values the rows use, a view array's bytes.
//!
//! The input is planned as a table of its own ([`TailSource`]), and its
//! physical plan sits inside [`TailExec`] rather than under it, so no
//! optimizer rule of the query around the tail reaches it. Rows a tail
//! keeps depend on every row before them, so nothing may move beneath it:
//! a filter above it would remove rows before the suffix is taken, and an
//! order required above it, such as a window's, would sort the input in
//! another order first. DataFusion 56 pushes such an order through any
//! operator that says it keeps its input's order, which a tail does. The
//! same separation keeps `sort`'s input (`sort::TableOrder`).
//!
//! Ties: the scan also returns each row's position in the tail, and the
//! tail's plan is a stable sort by the declared keys and that position over
//! the scan, as `sort`'s is by its keys and the input position. The scan
//! states that it returns its rows in that order, so the sort costs
//! nothing, but the position goes where the order goes: a filter or a
//! derive after the tail is read under the sort, which `ordered_df` hoists
//! above them with its position (`sort::hoist_stable_sort`), so rows equal
//! on every declared key keep their order in the tail (R1-F1). Without the
//! position, the order above a repartitioned filter was by the declared
//! keys alone, and the next tail took tied rows in any order.
//!
//! Depth: a tail of a tail is one tail of the shorter length. A tail whose
//! input holds another tail with something between them nests a
//! [`TailExec`] in a [`TailExec`]. Planning, printing and dropping one
//! recurse into the other, so each runs on a stack with room for it
//! (`stack::guarded`), as deep expressions do (#335); reading one reads the
//! other in a task of its own ([`TailExec::execute`]).

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use datafusion::arrow::array::{
    make_array, Array, ArrayRef, AsArray, MutableArrayData, RecordBatch, RecordBatchOptions,
    UInt64Array,
};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::TableType;
use datafusion::execution::session_state::SessionState;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, LogicalPlan, SortExpr, TableProviderFilterPushDown};
use datafusion::physical_expr::{
    create_physical_sort_expr, EquivalenceProperties, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    displayable, execute_stream_partitioned, DisplayAs, DisplayFormatType, ExecutionPlan,
    Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use futures_util::{stream, FutureExt, StreamExt, TryStreamExt};

use crate::error::LtseqError;
use crate::metadata::sort_specs_to_df_sort_exprs;
use crate::LTSeqTable;

/// The last `n` rows of `table` in table order, as a plan; nothing executes.
///
/// The result keeps the table's columns and declared order. It clones a
/// plan that may hold deep expressions, so `lib.rs` runs it through
/// `stack::planned` (#335).
pub fn tail_impl(table: &LTSeqTable, n: usize) -> Result<LTSeqTable, LtseqError> {
    if table.dataframe.is_none() {
        return Ok(LTSeqTable::unloaded(Arc::clone(&table.session)));
    }
    let order = sort_specs_to_df_sort_exprs(&table.sort_specs);
    let source = match shorter_tail(table.require_df()?.logical_plan(), n, &order) {
        // A tail of a tail is the shorter tail of the first one's input: its
        // rows are the first tail's in the first tail's order (R1-F3).
        Some(source) => source,
        None => {
            let (state, plan) = crate::ops::sort::in_table_order(table)?.into_parts();
            let input = plan.schema().inner();
            let position = (0..)
                .map(|i| format!("{}{i}", crate::ops::sort::POSITION_PREFIX))
                .find(|name| input.field_with_name(name).is_err())
                .expect("an unbounded range has a free name");
            let mut fields: Vec<Field> = input.fields().iter().map(|f| (**f).clone()).collect();
            fields.push(Field::new(position, DataType::UInt64, false));
            TailSource {
                schema: Arc::new(Schema::new_with_metadata(fields, input.metadata().clone())),
                state,
                plan: Deep::new(plan),
                n,
                order,
            }
        }
    };
    let position = source.position().name().clone();
    let columns: Vec<Expr> = source.schema.fields()[..source.width()]
        .iter()
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect();
    let mut keys = source.order.clone();
    keys.push(SortExpr {
        expr: Expr::Column(Column::new_unqualified(position)),
        asc: true,
        nulls_first: false,
    });
    // The scan returns its rows in this order, so the sort is free; it is
    // there to carry the position to whatever reads the tail's rows.
    let df = table
        .session
        .read_table(Arc::new(source))
        .and_then(|df| df.sort(keys))
        .and_then(|df| df.select(columns))
        .map_err(|e| LtseqError::with_context("Failed to plan tail()", e))?;
    Ok(LTSeqTable::from_df_with_schema(
        Arc::clone(&table.session),
        df,
        Arc::clone(table.require_schema()?),
        table.sort_specs.clone(),
        None,
    ))
}

/// When `plan` is a tail as [`tail_impl`] builds it (the stable sort of a
/// [`TailSource`]'s scan, under the projection that drops the position),
/// the tail of its last `n` rows: the tail of the same input with the
/// shorter length, its rows in `order`.
fn shorter_tail(plan: &LogicalPlan, n: usize, order: &[SortExpr]) -> Option<TailSource> {
    let LogicalPlan::Projection(projection) = plan else {
        return None;
    };
    let LogicalPlan::Sort(sort) = projection.input.as_ref() else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = sort.input.as_ref() else {
        return None;
    };
    if sort.fetch.is_some()
        || scan.projection.is_some()
        || !scan.filters.is_empty()
        || scan.fetch.is_some()
    {
        return None;
    }
    let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
    let tail = provider.downcast_ref::<TailSource>()?;
    let last_is_position = sort.expr.last().is_some_and(
        |key| matches!(&key.expr, Expr::Column(c) if c.name == *tail.position().name()),
    );
    let every_column = projection.expr.len() == tail.width()
        && projection
            .expr
            .iter()
            .zip(tail.schema.fields().iter())
            .all(|(expr, field)| matches!(expr, Expr::Column(c) if c.name == *field.name()));
    (last_is_position && every_column).then(|| TailSource {
        schema: Arc::clone(&tail.schema),
        state: tail.state.clone(),
        plan: Deep::new((*tail.plan).clone()),
        n: tail.n.min(n),
        order: order.to_vec(),
    })
}

/// `T`, dropped on a stack with room for it (`stack::guarded`): a plan that
/// holds a tail's plan, which can hold another tail's.
struct Deep<T>(Option<T>);

impl<T> Deep<T> {
    fn new(value: T) -> Self {
        Deep(Some(value))
    }
}

impl<T> std::ops::Deref for Deep<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0
            .as_ref()
            .expect("a Deep value is taken only when dropped")
    }
}

impl<T> Drop for Deep<T> {
    fn drop(&mut self) {
        if let Some(value) = self.0.take() {
            crate::stack::guarded(move || drop(value));
        }
    }
}

/// `F` polled on a stack with room for it (`stack::guarded`): the planning
/// of a tail's input, which can plan another tail.
struct Roomy<F>(Pin<Box<F>>);

impl<F: Future> Future for Roomy<F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let inner = self.0.as_mut();
        crate::stack::guarded(|| inner.poll(cx))
    }
}

/// The last `n` rows of `plan`, a table's plan set to return its rows in
/// table order, which is `order` when the table declares one, and each
/// row's position among them: `schema` is `plan`'s columns and then the
/// position.
struct TailSource {
    schema: SchemaRef,
    state: SessionState,
    plan: Deep<LogicalPlan>,
    n: usize,
    order: Vec<SortExpr>,
}

impl TailSource {
    /// How many of the columns are the input's: all but the position.
    fn width(&self) -> usize {
        self.schema.fields().len() - 1
    }

    fn position(&self) -> &Field {
        self.schema.field(self.width())
    }
}

impl fmt::Debug for TailSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TailSource")
            .field("schema", &self.schema)
            .field("n", &self.n)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for TailSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    // A filter applied before the tail would change which rows are last.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    /// Plans the input, narrowed to the columns asked for, inside a
    /// [`TailExec`]. A limit is a hint DataFusion applies above the scan
    /// too, and the tail needs every row before it, so it is ignored.
    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let width = self.width();
        let indices: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..=width).collect(),
        };
        // The input columns the output needs; a projection of none still
        // reads one, so that the batches carry their row count through the
        // plan beneath.
        let mut read: Vec<usize> = indices.iter().copied().filter(|&i| i < width).collect();
        if read.is_empty() && width > 0 {
            read.push(0);
        }
        let layout: Vec<Option<usize>> = indices
            .iter()
            .map(|&i| read.iter().position(|&r| r == i))
            .collect();
        let df = DataFrame::new(self.state.clone(), (*self.plan).clone());
        let df = if read.iter().copied().eq(0..width) {
            df
        } else {
            let columns = read
                .iter()
                .map(|&i| Expr::Column(Column::new_unqualified(self.schema.field(i).name())))
                .collect::<Vec<_>>();
            df.select(columns)?
        };
        // Planning the input plans any tail it holds, and so on down.
        let input = Roomy(Box::pin(df.create_physical_plan())).await?;
        let schema = Arc::new(self.schema.project(&indices)?);
        let ordering = self.ordering(&schema, session)?;
        Ok(Arc::new(TailExec::new(
            input, schema, layout, self.n, ordering,
        )))
    }
}

impl TailSource {
    /// The order the rows come in, in `schema`'s columns: the declared
    /// keys while `schema` has their columns, then the position, when it
    /// has it. The position alone orders them; a key that precedes it
    /// holds because the input is in the declared order.
    fn ordering(&self, schema: &SchemaRef, session: &dyn Session) -> Result<Vec<PhysicalSortExpr>> {
        let columns = DFSchema::try_from(schema.as_ref().clone())?;
        let position = self.position().name();
        let mut ordering = Vec::new();
        for key in &self.order {
            let has_columns = key
                .expr
                .column_refs()
                .iter()
                .all(|c| schema.field_with_name(&c.name).is_ok());
            if !has_columns {
                break;
            }
            ordering.push(create_physical_sort_expr(
                key,
                &columns,
                session.execution_props(),
                &PhysicalPlanningContext::default(),
            )?);
        }
        if schema.field_with_name(position).is_ok() {
            let key = SortExpr {
                expr: Expr::Column(Column::new_unqualified(position)),
                asc: true,
                nulls_first: false,
            };
            ordering.push(create_physical_sort_expr(
                &key,
                &columns,
                session.execution_props(),
                &PhysicalPlanningContext::default(),
            )?);
        } else {
            // Without the position, rows tied on the keys have no order
            // DataFusion can state.
            ordering.clear();
        }
        Ok(ordering)
    }
}

/// The last `n` rows of `input`'s partitions read one after another, as one
/// partition, in `schema`: column `k` is `input`'s column `layout[k]`, or
/// the row's position among the `n` where `layout[k]` is `None`.
///
/// `input` is planned and optimized on its own ([`TailSource`]) and is not
/// a child: the optimizer sees a leaf.
pub(crate) struct TailExec {
    input: Deep<Arc<dyn ExecutionPlan>>,
    /// Whether `input` holds another tail.
    nests: bool,
    schema: SchemaRef,
    layout: Vec<Option<usize>>,
    n: usize,
    properties: Arc<PlanProperties>,
}

impl TailExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        layout: Vec<Option<usize>>,
        n: usize,
        ordering: Vec<PhysicalSortExpr>,
    ) -> Self {
        let equivalences = if ordering.is_empty() {
            EquivalenceProperties::new(Arc::clone(&schema))
        } else {
            EquivalenceProperties::new_with_orderings(Arc::clone(&schema), [ordering])
        };
        let properties = Arc::new(PlanProperties::new(
            equivalences,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        // A tail's input is not its child, so this finds the tails nearest
        // under this one, not theirs.
        let nests = input
            .exists(|node| Ok(node.downcast_ref::<TailExec>().is_some()))
            .unwrap_or(true);
        TailExec {
            input: Deep::new(input),
            nests,
            schema,
            layout,
            n,
            properties,
        }
    }

    /// The input plan, for the pipeline diagnostics' walk of the plan.
    pub(crate) fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl fmt::Debug for TailExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TailExec")
            .field("schema", &self.schema)
            .field("n", &self.n)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for TailExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TailExec: n={}", self.n)?;
        // The input is not a child, so the plan's own display would not
        // show it: show it on one line. It can hold another tail.
        if matches!(t, DisplayFormatType::Default | DisplayFormatType::Verbose) {
            let input = crate::stack::guarded(|| {
                let input = displayable(self.input().as_ref()).indent(false).to_string();
                let nodes: Vec<&str> = input.lines().map(str::trim).collect();
                nodes.join(" <- ")
            });
            write!(f, ", input=[{input}]")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for TailExec {
    fn name(&self) -> &str {
        "TailExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return datafusion::common::internal_err!(
                "TailExec has one partition, asked for partition {partition}"
            );
        }
        let input = Arc::clone(self.input());
        let schema = Arc::clone(&self.schema);
        let layout = self.layout.clone();
        let n = self.n;
        let batch_size = context.session_config().batch_size();
        let nests = self.nests;
        let rows = async move {
            let read = async move {
                // An operator with several inputs can return one partition
                // per input, in their order (`in_table_order`): read them in
                // turn.
                let mut batches =
                    stream::iter(execute_stream_partitioned(input, context)?).flatten();
                let mut suffix = Suffix::new(n);
                while let Some(batch) = batches.next().await {
                    suffix.push(batch?)?;
                }
                suffix.finish(&schema, &layout, batch_size)
            };
            // An input that holds another tail is read in a task of its
            // own, as that tail reads its input in another, so however deep
            // the tails nest, each task polls the operators between two of
            // them: on a worker's own stack, and with a cooperative budget
            // of its own. Polled in one task, every nested plan's
            // `CooperativeExec` spent the task's budget on the way down,
            // and below about 128 of them each poll ran out before it
            // reached a row, returned `Pending`, and the next began again
            // at the top (R1-F3). Any other input is read where the tail
            // is: a task of its own takes a worker from the input's own
            // tasks, and in #580's harness took `sort("a").tail(5)` on 8
            // partitions from 0.88 to 1.19 times the full sort.
            let batches = if nests {
                SpawnedTask::spawn(read)
                    .join_unwind()
                    .await
                    .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??
            } else {
                read.await?
            };
            Ok::<_, DataFusionError>(stream::iter(batches.into_iter().map(Ok)))
        }
        .into_stream()
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            rows,
        )))
    }
}

/// The batches that can still hold one of the last `n` rows of a stream.
///
/// It holds batches as they come while it reads, so it keeps at most `n`
/// rows plus the rows of its first batch that precede them, and a batch of
/// `n` rows or more replaces every batch before it. The rows are copied
/// once, when the stream ends ([`Suffix::finish`]): copying each batch as it
/// came would copy the whole input when `n` is near the batch size.
struct Suffix {
    n: usize,
    batches: VecDeque<RecordBatch>,
    rows: usize,
}

impl Suffix {
    fn new(n: usize) -> Self {
        Suffix {
            n,
            batches: VecDeque::new(),
            rows: 0,
        }
    }

    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if self.n == 0 || rows == 0 {
            return Ok(());
        }
        if rows >= self.n {
            self.batches.clear();
            self.batches.push_back(batch.slice(rows - self.n, self.n));
            self.rows = self.n;
            return Ok(());
        }
        self.batches.push_back(batch);
        self.rows += rows;
        while let Some(front) = self.batches.front() {
            if self.rows - front.num_rows() < self.n {
                break;
            }
            self.rows -= front.num_rows();
            self.batches.pop_front();
        }
        Ok(())
    }

    /// The last `n` rows in batches of at most `batch_size` rows, copied
    /// into buffers of their own ([`compact`]), in `schema`: column `k` is
    /// the batches' column `layout[k]`, or the row's position among the
    /// last `n` where it is `None`.
    ///
    /// Each held batch is copied and split on its own, and no two are
    /// joined: a batch's rows fit its types, but the rows of two may not
    /// fit one array. Two dictionaries of 100 values with `Int8` keys each
    /// hold a valid batch, and their 200 values do not fit one dictionary
    /// (R2-F1). The batches the tail returns are those the input
    /// returned, cut to `batch_size`.
    fn finish(
        mut self,
        schema: &SchemaRef,
        layout: &[Option<usize>],
        batch_size: usize,
    ) -> Result<Vec<RecordBatch>> {
        if let Some(front) = self.batches.front_mut() {
            let extra = self.rows.saturating_sub(self.n);
            *front = front.slice(extra, front.num_rows() - extra);
            self.rows -= extra;
        }
        let mut out = Vec::new();
        let step = batch_size.max(1);
        // The position of the next row among the last `n`.
        let mut position = 0;
        while let Some(held) = self.batches.pop_front() {
            let rows = compact_batch(&held)?;
            drop(held);
            let mut start = 0;
            while start < rows.num_rows() {
                let len = step.min(rows.num_rows() - start);
                let batch = rows.slice(start, len);
                let columns = layout
                    .iter()
                    .map(|column| match column {
                        Some(j) => Arc::clone(batch.column(*j)),
                        None => Arc::new(UInt64Array::from_iter_values(
                            position as u64..(position + len) as u64,
                        )) as ArrayRef,
                    })
                    .collect();
                out.push(RecordBatch::try_new_with_options(
                    Arc::clone(schema),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(len)),
                )?);
                start += len;
                position += len;
            }
        }
        Ok(out)
    }
}

/// `batch` with every column [`compact`]ed.
fn compact_batch(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .map(compact)
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

/// A copy of `array` in buffers that hold its rows and no others, at every
/// level (R1-F2).
///
/// A slice of an array shares its buffers, and so do the copies most
/// kernels make of one at some level: a dictionary's values stay whole
/// under a copy of its keys, and a view array's bytes under a copy of its
/// views. `MutableArrayData` copies the rows' own range at every level of
/// the other types (a list's elements, a struct's fields), and the
/// dictionaries and views it would share are copied here.
fn compact(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Dictionary(key_type, _) => compact_dictionary(array, key_type),
        // `gc` copies the bytes the views use, but keeps the null buffer it
        // is given: it is given a copy.
        DataType::Utf8View => Ok(Arc::new(copied(array)?.as_string_view().gc())),
        DataType::BinaryView => Ok(Arc::new(copied(array)?.as_binary_view().gc())),
        data_type if !shares_below(data_type) => copied(array),
        _ => {
            let copied = copied(array)?.to_data();
            let children = copied
                .child_data()
                .iter()
                .map(|child| compact(&make_array(child.clone())).map(|c| c.to_data()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(make_array(
                copied.into_builder().child_data(children).build()?,
            ))
        }
    }
}

/// `array` copied by `MutableArrayData`: its rows' own range at every level
/// but a dictionary's values and a view array's bytes, which it shares.
fn copied(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let data = array.to_data();
    let mut copy = MutableArrayData::new(vec![&data], false, data.len());
    copy.try_extend(0, 0, data.len())?;
    Ok(make_array(copy.freeze()))
}

/// Whether a value nested in `data_type` is a dictionary or a view, whose
/// buffers `MutableArrayData` shares.
fn shares_below(data_type: &DataType) -> bool {
    fn shares(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Dictionary(_, _) | DataType::Utf8View | DataType::BinaryView
        ) || shares_below(data_type)
    }
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => shares(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| shares(f.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| shares(f.data_type())),
        DataType::RunEndEncoded(_, values) => shares(values.data_type()),
        _ => false,
    }
}

/// A dictionary array whose keys are new and whose values are the ones its
/// rows use, [`compact`]ed, in the order of their first use.
///
/// The new numbers are kept in a map of the keys the rows use, not in a
/// table as long as the dictionary: the rows of a tail are few, and the
/// dictionary they come from can hold millions of values (R2-F2).
fn compact_dictionary(array: &ArrayRef, key_type: &DataType) -> Result<ArrayRef, ArrowError> {
    let dictionary = array.as_any_dictionary();
    let keys = dictionary.keys();
    let mut renumbered: HashMap<usize, u64> = HashMap::new();
    let mut used: Vec<u64> = Vec::new();
    // `normalized_keys` panics on a dictionary of no values, whose keys
    // are all NULL.
    let normalized = if dictionary.values().is_empty() {
        vec![0; array.len()]
    } else {
        dictionary.normalized_keys()
    };
    let new_keys: UInt64Array = normalized
        .into_iter()
        .enumerate()
        .map(|(row, key)| {
            keys.is_valid(row).then(|| {
                *renumbered.entry(key).or_insert_with(|| {
                    used.push(key as u64);
                    used.len() as u64 - 1
                })
            })
        })
        .collect();
    let values = compact(&take(
        dictionary.values().as_ref(),
        &UInt64Array::from(used),
        None,
    )?)?;
    let keys = cast(&new_keys, key_type)?.to_data();
    Ok(make_array(
        keys.into_builder()
            .data_type(array.data_type().clone())
            .child_data(vec![values.to_data()])
            .build()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{session_context_with, LayoutOverrides, RUNTIME};
    use crate::metadata::SortSpec;
    use datafusion::arrow::array::{Array, ArrayData, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion::prelude::{col, lit, SessionContext};
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("id", DataType::Int64, false),
        ]))
    }

    /// What the instrumented source has done: how many times a partition
    /// started, and how many rows it returned.
    #[derive(Default)]
    struct Reads {
        executions: AtomicUsize,
        rows: AtomicUsize,
    }

    impl Reads {
        fn now(&self) -> (usize, usize) {
            (
                self.executions.load(Ordering::SeqCst),
                self.rows.load(Ordering::SeqCst),
            )
        }
    }

    /// One partition of the instrumented source: `batches`, counted in
    /// `reads` as they are read.
    struct Counted {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        reads: Arc<Reads>,
    }

    impl fmt::Debug for Counted {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Counted")
        }
    }

    impl PartitionStream for Counted {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.reads.executions.fetch_add(1, Ordering::SeqCst);
            let reads = Arc::clone(&self.reads);
            let batches = self.batches.clone().into_iter().map(move |batch| {
                reads.rows.fetch_add(batch.num_rows(), Ordering::SeqCst);
                Ok(batch)
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream::iter(batches),
            ))
        }
    }

    /// `rows` rows, `k = (i * 7) % 10` with every eleventh NULL and `id = i`,
    /// in `partitions` partitions of batches of `batch` rows, on a session
    /// of `partitions` partitions.
    fn counted(rows: i64, partitions: usize, batch: usize) -> (LTSeqTable, Arc<Reads>) {
        let session: Arc<SessionContext> = session_context_with(LayoutOverrides {
            target_partitions: NonZeroUsize::new(partitions),
            batch_size: NonZeroUsize::new(batch),
        });
        let reads = Arc::new(Reads::default());
        let per = (rows as usize).div_ceil(partitions).max(1);
        let ids: Vec<i64> = (0..rows).collect();
        let parts = (0..partitions)
            .map(|p| {
                let chunk = ids
                    .iter()
                    .skip(p * per)
                    .take(per)
                    .copied()
                    .collect::<Vec<_>>();
                let batches = chunk
                    .chunks(batch)
                    .map(|ids| {
                        let k: Int64Array = ids
                            .iter()
                            .map(|i| (i % 11 != 5).then_some((i * 7) % 10))
                            .collect();
                        RecordBatch::try_new(
                            schema(),
                            vec![Arc::new(k), Arc::new(Int64Array::from(ids.to_vec()))],
                        )
                        .expect("batch")
                    })
                    .collect();
                Arc::new(Counted {
                    schema: schema(),
                    batches,
                    reads: Arc::clone(&reads),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let source = StreamingTable::try_new(schema(), parts).expect("source");
        let df = session.read_table(Arc::new(source)).expect("read");
        let table = LTSeqTable::from_df(Arc::clone(&session), df, Vec::new(), None);
        (table, reads)
    }

    /// `table` sorted by `k`, NULLs last, as `sort` declares it: the plan
    /// sorts by `k` and then by `id`, which numbers the input rows here.
    fn sorted_by_k(table: &LTSeqTable, desc: bool) -> LTSeqTable {
        let df = (**table.require_df().expect("plan")).clone();
        let sorted = df
            .sort(vec![
                col("k").sort(!desc, false),
                col("id").sort(true, false),
            ])
            .expect("sort");
        let spec = SortSpec::new("k".to_string(), desc, true, &DataType::Int64);
        LTSeqTable::from_df(Arc::clone(&table.session), sorted, vec![spec], None)
    }

    fn same(table: &LTSeqTable) -> LTSeqTable {
        let df = (**table.require_df().expect("plan")).clone();
        LTSeqTable::from_df(Arc::clone(&table.session), df, Vec::new(), None)
    }

    fn filtered(table: &LTSeqTable) -> LTSeqTable {
        let df = (**table.require_df().expect("plan")).clone();
        let kept = df.filter(col("id").gt(lit(0i64))).expect("filter");
        LTSeqTable::from_df(
            Arc::clone(&table.session),
            kept,
            table.sort_specs.clone(),
            None,
        )
    }

    fn ids(table: &LTSeqTable) -> Vec<i64> {
        let batches = RUNTIME
            .block_on(table.ordered_df().expect("ordered").collect())
            .expect("collect");
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column_by_name("id")
                    .expect("id")
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64")
                    .clone();
                ids.values().to_vec()
            })
            .collect()
    }

    /// `table`'s ids in the order `sort_by_k` declares: by `k`, NULLs
    /// last, then by `id`.
    fn by_k(mut rows: Vec<(Option<i64>, i64)>, desc: bool) -> Vec<i64> {
        rows.sort_by(|(a, i), (b, j)| {
            let keys = match (a, b) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) if desc => b.cmp(a),
                (Some(a), Some(b)) => a.cmp(b),
            };
            keys.then(i.cmp(j))
        });
        rows.into_iter().map(|(_, id)| id).collect()
    }

    #[test]
    fn building_a_tail_executes_nothing_and_reading_it_reads_the_input_once() {
        let all: Vec<(Option<i64>, i64)> = (0..200i64)
            .map(|i| ((i % 11 != 5).then_some((i * 7) % 10), i))
            .collect();
        let kept: Vec<(Option<i64>, i64)> = all.iter().copied().filter(|(_, i)| *i > 0).collect();
        for partitions in [1, 3] {
            for batch in [1, 7, 1000] {
                let (table, reads) = counted(200, partitions, batch);
                // A table without a declared order is read in partition
                // order, and each partition holds a run of ids.
                let shapes: [(&str, LTSeqTable, Vec<i64>); 4] = [
                    ("unsorted", same(&table), all.iter().map(|r| r.1).collect()),
                    (
                        "filtered",
                        filtered(&table),
                        kept.iter().map(|r| r.1).collect(),
                    ),
                    (
                        "sorted",
                        sorted_by_k(&table, false),
                        by_k(all.clone(), false),
                    ),
                    (
                        "filtered sort",
                        filtered(&sorted_by_k(&table, true)),
                        by_k(kept.clone(), true),
                    ),
                ];
                for (what, input, order) in shapes {
                    let before = reads.now();
                    let tail = tail_impl(&input, 5).expect("tail");
                    let chained =
                        tail_impl(&tail_impl(&input, 50).expect("tail"), 5).expect("tail");
                    let none = tail_impl(&input, 0).expect("tail");
                    let every = tail_impl(&input, 1000).expect("tail");
                    assert_eq!(reads.now(), before, "{what}: building executed the input");
                    let cases = [(&tail, 5), (&chained, 5), (&none, 0), (&every, order.len())];
                    for (result, n) in cases {
                        let (executions, rows) = reads.now();
                        assert_eq!(ids(result), order[order.len() - n..], "{what} n={n}");
                        // Each partition started once and returned each of
                        // its rows once, whatever the filter keeps.
                        let (executions_after, rows_after) = reads.now();
                        assert_eq!(executions_after - executions, partitions, "{what} n={n}");
                        assert_eq!(rows_after - rows, 200, "{what} n={n}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_tail_holds_at_most_n_rows_and_one_batch() {
        let schema = schema();
        let batch = |rows: i64| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![1; rows as usize])),
                    Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())),
                ],
            )
            .expect("batch")
        };
        for n in [0, 1, 5, 9, 64] {
            let mut suffix = Suffix::new(n);
            let mut largest = 0;
            for rows in [3, 9, 1, 0, 17, 2, 2, 40, 5, 1, 1] {
                suffix.push(batch(rows)).expect("push");
                largest = largest.max(rows as usize);
                assert!(suffix.rows <= n + largest, "n={n}: {} rows", suffix.rows);
                let held: usize = suffix.batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(held, suffix.rows);
                // Without its first batch it would hold fewer than n rows.
                if let Some(front) = suffix.batches.front() {
                    assert!(suffix.rows - front.num_rows() < n, "n={n}");
                }
            }
            let out = suffix
                .finish(&schema, &[Some(0), Some(1)], 4)
                .expect("finish");
            let total = 3 + 9 + 1 + 17 + 2 + 2 + 40 + 5 + 1 + 1;
            assert_eq!(
                out.iter().map(RecordBatch::num_rows).sum::<usize>(),
                n.min(total)
            );
            assert!(out.iter().all(|b| b.num_rows() <= 4 && b.num_rows() > 0));
        }
    }

    #[test]
    fn the_rows_a_tail_returns_do_not_keep_their_batch() {
        let rows = 1_000_000i64;
        let big = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())),
                Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())),
            ],
        )
        .expect("batch");
        let mut suffix = Suffix::new(3);
        suffix.push(big.slice(0, rows as usize)).expect("push");
        let out = suffix
            .finish(&schema(), &[Some(0), Some(1)], 8192)
            .expect("finish");
        assert_eq!(out.len(), 1);
        let ids = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64");
        assert_eq!(ids.values().to_vec(), vec![rows - 3, rows - 2, rows - 1]);
        // Three rows of two int64 columns, not the batch's 16 MB.
        assert!(
            out[0].get_array_memory_size() < 4096,
            "{}",
            out[0].get_array_memory_size()
        );
    }

    #[test]
    fn a_tail_without_columns_counts_its_rows() {
        let (table, _) = counted(30, 2, 7);
        let tail = tail_impl(&table, 4).expect("tail");
        let counted = RUNTIME
            .block_on((**tail.require_df().expect("plan")).clone().count())
            .expect("count");
        assert_eq!(counted, 4);
        let all = tail_impl(&table, 100).expect("tail");
        let counted = RUNTIME
            .block_on((**all.require_df().expect("plan")).clone().count())
            .expect("count");
        assert_eq!(counted, 30);
    }

    /// The address ranges of every buffer of `data`, its null buffers and
    /// its children's, dictionaries included.
    fn allocations(data: &ArrayData, out: &mut Vec<(usize, usize)>) {
        for buffer in data.buffers() {
            out.push((buffer.as_ptr() as usize, buffer.len()));
        }
        if let Some(nulls) = data.nulls() {
            let buffer = nulls.buffer();
            out.push((buffer.as_ptr() as usize, buffer.len()));
        }
        for child in data.child_data() {
            allocations(child, out);
        }
    }

    /// Columns of `ROWS` rows whose values live below the top level: in a
    /// list's elements, a dictionary's values, a view array's bytes, a
    /// struct's fields, with NULLs at each level.
    const ROWS: usize = 20_000;

    fn nested_columns() -> Vec<(&'static str, ArrayRef)> {
        use datafusion::arrow::array::{
            DictionaryArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StringArray,
            StringViewArray, StructArray,
        };
        use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int64Type, Int8Type};
        let lists = || {
            (0..ROWS).map(|i| {
                (i % 13 != 4).then(|| vec![Some(i as i64), (i % 3 != 0).then_some(-(i as i64))])
            })
        };
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists()));
        let large: ArrayRef = Arc::new(LargeListArray::from_iter_primitive::<Int64Type, _, _>(
            lists(),
        ));
        let fixed: ArrayRef = Arc::new(FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
            lists(),
            2,
        ));
        // Every row its own value, so the dictionary is as long as the
        // column, and one NULL key and one NULL value now and then.
        let words: Vec<Option<String>> = (0..ROWS)
            .map(|i| (i % 17 != 3).then(|| format!("value number {i}, long enough")))
            .collect();
        let values: ArrayRef = Arc::new(StringArray::from(words.clone()));
        let keys: datafusion::arrow::array::Int32Array = (0..ROWS as i32)
            .map(|i| (i % 11 != 2).then_some(ROWS as i32 - 1 - i))
            .collect();
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys, Arc::clone(&values)).expect("dictionary"),
        );
        let small_keys: datafusion::arrow::array::Int8Array = (0..ROWS)
            .map(|i| (i % 7 != 1).then_some((i % 100) as i8))
            .collect();
        let small: ArrayRef = Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                small_keys,
                Arc::new(StringArray::from_iter_values(
                    (0..100).map(|i| format!("small dictionary value {i}")),
                )),
            )
            .expect("dictionary"),
        );
        let views: ArrayRef = Arc::new(StringViewArray::from(words.clone()));
        // A list of a dictionary: the dictionary sits below the list.
        let inner_keys: datafusion::arrow::array::Int16Array =
            (0..ROWS as i16).map(|i| Some(i % 1000)).collect();
        let inner: ArrayRef = Arc::new(
            DictionaryArray::<Int16Type>::try_new(
                inner_keys,
                Arc::new(StringArray::from_iter_values(
                    (0..1000).map(|i| format!("inner dictionary value {i}")),
                )),
            )
            .expect("dictionary"),
        );
        let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths(vec![1; ROWS]);
        let list_of_dictionary: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            offsets.clone(),
            inner,
            None,
        ));
        let structs: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("list", list.data_type().clone(), true)),
                Arc::clone(&list),
            ),
            (
                Arc::new(Field::new(
                    "dictionary",
                    dictionary.data_type().clone(),
                    true,
                )),
                Arc::clone(&dictionary),
            ),
            (
                Arc::new(Field::new("view", views.data_type().clone(), true)),
                Arc::clone(&views),
            ),
        ]));
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("keys", DataType::Utf8, false)),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| format!("key {i}")),
                )) as ArrayRef,
            ),
            (
                Arc::new(Field::new("values", DataType::Int64, true)),
                Arc::new(Int64Array::from_iter((0..ROWS as i64).map(Some))) as ArrayRef,
            ),
        ]);
        let map: ArrayRef = Arc::new(
            MapArray::try_new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                offsets,
                entries,
                None,
                false,
            )
            .expect("map"),
        );
        vec![
            ("list", list),
            ("large list", large),
            ("fixed-size list", fixed),
            ("dictionary", dictionary),
            ("small dictionary", small),
            ("string view", views),
            ("list of dictionary", list_of_dictionary),
            ("struct", structs),
            ("map", map),
        ]
    }

    #[test]
    fn the_rows_a_tail_returns_keep_no_buffer_of_their_input_at_any_level() {
        for (what, column) in nested_columns() {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "c",
                column.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&column)])
                .expect("batch");
            let mut input = Vec::new();
            allocations(&column.to_data(), &mut input);
            // In one batch, and in batches of 7 rows, of which the tail
            // keeps parts of several.
            for batch_rows in [ROWS, 7] {
                for n in [1, 3, 10] {
                    let mut suffix = Suffix::new(n);
                    let mut start = 0;
                    while start < ROWS {
                        let len = batch_rows.min(ROWS - start);
                        suffix.push(batch.slice(start, len)).expect("push");
                        start += len;
                    }
                    let out = suffix.finish(&schema, &[Some(0)], 4).expect("finish");
                    let expected = column.slice(ROWS - n, n);
                    let mut row = 0;
                    for part in &out {
                        let got = part.column(0);
                        assert_eq!(got.data_type(), column.data_type(), "{what}");
                        // Values and NULLs, at every level.
                        assert_eq!(
                            got.to_data(),
                            expected.slice(row, got.len()).to_data(),
                            "{what} n={n}"
                        );
                        assert_eq!(
                            got.logical_null_count(),
                            expected.slice(row, got.len()).logical_null_count(),
                            "{what} n={n}"
                        );
                        let mut kept = Vec::new();
                        allocations(&got.to_data(), &mut kept);
                        for (address, _) in kept {
                            assert!(
                                !input
                                    .iter()
                                    .any(|&(start, len)| address >= start && address < start + len),
                                "{what} n={n}: a buffer of the input is kept"
                            );
                        }
                        // A few rows hold a few hundred bytes, not the
                        // input's megabyte.
                        assert!(
                            got.get_array_memory_size() < 16 << 10,
                            "{what} n={n}: {} bytes",
                            got.get_array_memory_size()
                        );
                        row += got.len();
                    }
                    assert_eq!(row, n, "{what}");
                }
            }
        }
    }

    #[test]
    fn a_dictionary_keeps_only_the_values_its_rows_use() {
        use datafusion::arrow::array::{DictionaryArray, StringArray};
        use datafusion::arrow::datatypes::Int32Type;
        let values = Arc::new(StringArray::from(vec![
            Some("a"),
            None,
            Some("c"),
            Some("d"),
        ]));
        let keys = datafusion::arrow::array::Int32Array::from(vec![
            Some(3),
            Some(0),
            None,
            Some(3),
            Some(1),
            Some(0),
        ]);
        let column: ArrayRef =
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).expect("dictionary"));
        let compacted = compact(&column.slice(1, 5)).expect("compact");
        let dictionary = compacted.as_any_dictionary();
        // "a", "d" and the NULL value, in their first use; "c" is unused.
        let values = dictionary.values().as_string::<i32>();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some("a"), Some("d"), None]
        );
        assert_eq!(compacted.to_data(), column.slice(1, 5).to_data());
        assert_eq!(compacted.null_count(), 1);
        assert_eq!(compacted.logical_null_count(), 2);
        // A dictionary of no values, whose keys are all NULL.
        let empty: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                datafusion::arrow::array::Int32Array::from(vec![None, None]),
                Arc::new(StringArray::from(Vec::<&str>::new())),
            )
            .expect("dictionary"),
        );
        let compacted = compact(&empty).expect("compact");
        assert_eq!(compacted.to_data(), empty.to_data());
    }

    /// Two dictionaries of 100 values with `Int8` keys, no value shared,
    /// in two batches: the 200 values do not fit one `Int8` dictionary,
    /// and the tail combined its batches into one array (R2-F1).
    #[test]
    fn batches_whose_dictionaries_do_not_fit_one_are_returned_apart() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array, StringArray};
        use datafusion::arrow::datatypes::Int8Type;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let chunk = |c: usize| {
            let keys = Int8Array::from_iter_values(0..100);
            let values = StringArray::from_iter_values((0..100).map(|i| format!("{c}-{i}")));
            let column =
                DictionaryArray::<Int8Type>::try_new(keys, Arc::new(values)).expect("dictionary");
            let ids = Int64Array::from_iter_values((0..100).map(|i| (c * 100 + i) as i64));
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(column), Arc::new(ids)])
                .expect("batch")
        };
        let out_schema = Arc::new(Schema::new(vec![
            schema.field(0).clone(),
            schema.field(1).clone(),
            Field::new("position", DataType::UInt64, false),
        ]));
        // 129 values are the fewest that do not fit; 150 is the review's.
        for n in [129, 150, 200, 500] {
            // As the input returns them, and cut in batches of 7.
            for input_rows in [100, 7] {
                let mut suffix = Suffix::new(n);
                for c in 0..2 {
                    let batch = chunk(c);
                    let mut start = 0;
                    while start < 100 {
                        let len = input_rows.min(100 - start);
                        suffix.push(batch.slice(start, len)).expect("push");
                        start += len;
                    }
                }
                let out = suffix
                    .finish(&out_schema, &[Some(0), Some(1), None], 7)
                    .expect("finish");
                let kept = n.min(200);
                let mut rows = Vec::new();
                for batch in &out {
                    assert_eq!(batch.schema(), out_schema, "n={n}");
                    assert!(batch.num_rows() <= 7 && batch.num_rows() > 0, "n={n}");
                    let d = batch.column(0).as_dictionary::<Int8Type>();
                    let words = d.values().as_string::<i32>();
                    let ids = batch
                        .column(1)
                        .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                    let positions = batch
                        .column(2)
                        .as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
                    for row in 0..batch.num_rows() {
                        let word = words.value(d.keys().value(row) as usize).to_string();
                        rows.push((word, ids.value(row), positions.value(row)));
                    }
                }
                let expected: Vec<(String, i64, u64)> = (200 - kept..200)
                    .enumerate()
                    .map(|(p, i)| (format!("{}-{}", i / 100, i % 100), i as i64, p as u64))
                    .collect();
                assert_eq!(rows, expected, "n={n} input_rows={input_rows}");
            }
        }
    }

    /// The bytes allocated on this thread and not yet freed, and the most
    /// there were since [`peak_since`] last started counting: the
    /// allocator of this test binary counts them.
    mod counting {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        pub struct Counting;

        thread_local! {
            static LIVE: Cell<isize> = const { Cell::new(0) };
            static PEAK: Cell<isize> = const { Cell::new(0) };
        }

        fn grew(by: isize) {
            let _ = LIVE.try_with(|live| {
                let now = live.get() + by;
                live.set(now);
                let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
            });
        }

        unsafe impl GlobalAlloc for Counting {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let p = unsafe { System.alloc(layout) };
                if !p.is_null() {
                    grew(layout.size() as isize);
                }
                p
            }

            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                let p = unsafe { System.alloc_zeroed(layout) };
                if !p.is_null() {
                    grew(layout.size() as isize);
                }
                p
            }

            unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
                unsafe { System.dealloc(p, layout) };
                grew(-(layout.size() as isize));
            }

            unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
                let q = unsafe { System.realloc(p, layout, size) };
                if !q.is_null() {
                    grew(size as isize - layout.size() as isize);
                }
                q
            }
        }

        /// The most bytes `f` held at once on this thread beyond what the
        /// thread held when it began, and what it returned.
        pub fn peak_since<T>(f: impl FnOnce() -> T) -> (usize, T) {
            let start = LIVE.with(Cell::get);
            PEAK.with(|peak| peak.set(start));
            let value = f();
            let peak = PEAK.with(Cell::get);
            ((peak - start).max(0) as usize, value)
        }
    }

    #[global_allocator]
    static COUNTING: counting::Counting = counting::Counting;

    /// Renumbering a dictionary's keys took a table as long as the
    /// dictionary, 16 bytes a value, however few rows used it (R2-F2).
    /// The scratch space now grows with the rows: three rows of a
    /// dictionary of four million values, at the top and below a list
    /// and a struct, take a few kilobytes at most besides the result.
    #[test]
    fn renumbering_a_dictionary_takes_space_for_its_rows_not_its_values() {
        use datafusion::arrow::array::{DictionaryArray, Int32Array, ListArray, StructArray};
        use datafusion::arrow::datatypes::Int32Type;
        const VALUES: usize = 4_000_000;
        let keys = Int32Array::from(vec![
            Some(0),
            None,
            Some(VALUES as i32 - 1),
            Some(VALUES as i32 / 2),
        ]);
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                keys,
                Arc::new(Int64Array::from_iter_values(0..VALUES as i64)),
            )
            .expect("dictionary"),
        );
        let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths(vec![1; 4]);
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(dictionary.data_type().clone(), true)),
            offsets,
            Arc::clone(&dictionary),
            None,
        ));
        let structs: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("d", dictionary.data_type().clone(), true)),
            Arc::clone(&dictionary),
        )]));
        for (what, column) in [
            ("dictionary", dictionary),
            ("list", list),
            ("struct", structs),
        ] {
            let rows = column.slice(1, 3);
            let (peak, compacted) = counting::peak_since(|| compact(&rows).expect("compact"));
            assert_eq!(compacted.to_data(), rows.to_data(), "{what}");
            let result = compacted.get_array_memory_size();
            // The old table alone was 64 MB.
            assert!(
                peak.saturating_sub(result) < 16 << 10,
                "{what}: {peak} bytes at the peak, {result} in the result"
            );
        }
    }

    #[test]
    fn a_tail_of_a_tail_is_one_tail() {
        let (table, reads) = counted(200, 3, 7);
        let sorted = sorted_by_k(&table, false);
        let order = by_k(
            (0..200i64)
                .map(|i| ((i % 11 != 5).then_some((i * 7) % 10), i))
                .collect(),
            false,
        );
        let mut tail = tail_impl(&sorted, 150).expect("tail");
        for n in [120, 160, 30, 90, 7] {
            tail = tail_impl(&tail, n).expect("tail");
        }
        let plan = (**tail.require_df().expect("plan")).clone();
        let physical = RUNTIME
            .block_on(plan.create_physical_plan())
            .expect("physical plan");
        let shown = displayable(physical.as_ref()).indent(false).to_string();
        assert_eq!(shown.matches("TailExec").count(), 1, "{shown}");
        assert!(shown.contains("TailExec: n=7"), "{shown}");
        let before = reads.now();
        assert_eq!(ids(&tail), order[order.len() - 7..]);
        assert_eq!(reads.now().1 - before.1, 200);
    }

    /// Tails nested deeper than a thread's stack allows for their plans
    /// recursed into one another, and more than 128 of them, read in one
    /// task, spent its cooperative budget before reaching a row (R1-F3).
    #[test]
    fn tails_nested_through_filters_plan_print_and_read_on_a_small_stack() {
        let (table, _) = counted(30, 2, 7);
        let mut tail = table;
        for _ in 0..300 {
            tail = filtered(&tail_impl(&tail, 20).expect("tail"));
        }
        let tail = tail_impl(&tail, 3).expect("tail");
        let plan = (**tail.require_df().expect("plan")).clone();
        crate::stack::tests::on_a_small_stack(move || {
            let physical = RUNTIME
                .block_on(plan.clone().create_physical_plan())
                .expect("physical plan");
            let shown = displayable(physical.as_ref()).indent(false).to_string();
            assert_eq!(shown.matches("TailExec").count(), 301);
            let operators = crate::ops::explain::physical_operators(&physical);
            assert_eq!(
                operators.iter().filter(|o| o.name == "TailExec").count(),
                301
            );
            let batches = RUNTIME.block_on(plan.collect()).expect("collect");
            let ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("id")
                        .expect("id")
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("int64")
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, vec![27, 28, 29]);
            drop(physical);
        });
        drop(tail);
    }
}
