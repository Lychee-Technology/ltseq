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
//! batches ([`owned`]): a slice of an Arrow array keeps the whole array's
//! buffers, and the input's batches can be slices of something much larger
//! (a sort's output, an in-memory table), which a small tail would
//! otherwise keep alive for as long as its result lives.
//!
//! The input is planned as a table of its own ([`TailSource`]), and its
//! physical plan sits inside [`TailExec`] rather than under it, so no
//! optimizer rule of the query around the tail reaches it. Rows a tail
//! keeps depend on every row before them, so nothing may move beneath it:
//! a filter above it would remove rows before the suffix is taken, and an
//! order required above it, such as a window's, would sort the input in
//! another order first. DataFusion 56 pushes such an order through any
//! operator that says it keeps its input's order, which a tail does. The
//! same separation keeps `sort`'s input (`sort::TableOrder`). A rule can
//! still drop the tail whole, and with it an error its input would raise,
//! so the guards that keep such errors look inside (`rewrite_guard`,
//! through [`held_demand`] and [`TailExec::input_can_fail`]).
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

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use datafusion::arrow::array::{
    downcast_dictionary_array, downcast_run_array, make_view, Array, ArrayData, ArrayRef, AsArray,
    DictionaryArray, GenericByteViewArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
    RunArray, StructArray, UInt64Array, UnionArray, MAX_INLINE_VIEW_LEN,
};
use datafusion::arrow::buffer::{Buffer, NullBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, BinaryViewType, ByteViewType, DataType, Field,
    RunEndIndexType, Schema, SchemaRef, StringViewType, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::{source_as_provider, TableType};
use datafusion::execution::session_state::SessionState;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, SortExpr, TableProviderFilterPushDown, TableScan,
};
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

use crate::error::SeqFrameError;
use crate::metadata::sort_specs_to_df_sort_exprs;
use crate::rewrite_guard::{physical_plan_can_fail, HeldDemand};
use crate::SeqFrameTable;

/// The last `n` rows of `table` in table order, as a plan; nothing executes.
///
/// The result keeps the table's columns and declared order. It clones a
/// plan that may hold deep expressions, so `lib.rs` runs it through
/// `stack::planned` (#335).
pub fn tail_impl(table: &SeqFrameTable, n: usize) -> Result<SeqFrameTable, SeqFrameError> {
    if table.dataframe.is_none() {
        return Ok(SeqFrameTable::unloaded(Arc::clone(&table.session)));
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
                demand: Arc::new(HeldDemand::of(&plan)),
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
    // The scan returns its rows in this order, so the sort is free; it is
    // there to carry the position to whatever reads the tail's rows. A table
    // without a declared order promises none to what follows, so its tail
    // needs no sort, and the scan drops the position nothing reads.
    let mut keys = source.order.clone();
    if !keys.is_empty() {
        keys.push(SortExpr {
            expr: Expr::Column(Column::new_unqualified(position)),
            asc: true,
            nulls_first: false,
        });
    }
    let df = table
        .session
        .read_table(Arc::new(source))
        .and_then(|df| {
            if keys.is_empty() {
                Ok(df)
            } else {
                df.sort(keys)
            }
        })
        .and_then(|df| df.select(columns))
        .map_err(|e| SeqFrameError::with_context("Failed to plan tail()", e))?;
    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        df,
        Arc::clone(table.require_schema()?),
        table.sort_specs.clone(),
        None,
    ))
}

/// When `plan` is a tail as [`tail_impl`] builds it (the stable sort of a
/// [`TailSource`]'s scan, or the scan alone where no order is declared,
/// under the projection that drops the position),
/// the tail of its last `n` rows: the tail of the same input with the
/// shorter length, its rows in `order`.
fn shorter_tail(plan: &LogicalPlan, n: usize, order: &[SortExpr]) -> Option<TailSource> {
    let LogicalPlan::Projection(projection) = plan else {
        return None;
    };
    let (sort, scan) = match projection.input.as_ref() {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => (Some(sort), sort.input.as_ref()),
        input => (None, input),
    };
    let LogicalPlan::TableScan(scan) = scan else {
        return None;
    };
    if scan.projection.is_some() || !scan.filters.is_empty() || scan.fetch.is_some() {
        return None;
    }
    let provider = source_as_provider(&scan.source).ok()?;
    let tail = provider.downcast_ref::<TailSource>()?;
    let by_position = match sort {
        Some(sort) => sort.expr.last().is_some_and(
            |key| matches!(&key.expr, Expr::Column(c) if c.name == *tail.position().name()),
        ),
        None => tail.order.is_empty(),
    };
    let every_column = projection.expr.len() == tail.width()
        && projection
            .expr
            .iter()
            .zip(tail.schema.fields().iter())
            .all(|(expr, field)| matches!(expr, Expr::Column(c) if c.name == *field.name()));
    (by_position && every_column).then(|| TailSource {
        schema: Arc::clone(&tail.schema),
        state: tail.state.clone(),
        demand: Arc::clone(&tail.demand),
        plan: Deep::new((*tail.plan).clone()),
        n: tail.n.min(n),
        order: order.to_vec(),
    })
}

/// What can fail in the plan `scan` returns the last rows of, if it scans a
/// tail, for the rewrite guards.
pub(crate) fn held_demand(scan: &TableScan) -> Option<Arc<HeldDemand>> {
    let provider = source_as_provider(&scan.source).ok()?;
    let tail = provider.downcast_ref::<TailSource>()?;
    Some(Arc::clone(&tail.demand))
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
    /// What can fail in `plan`.
    demand: Arc<HeldDemand>,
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
        // The tail's dictionaries are ordered where the input's are as it
        // returns them; the logical schema keeps the flag through a sort,
        // whose rows do not have it.
        let fields: Vec<Field> = indices
            .iter()
            .zip(&layout)
            .map(|(&i, column)| {
                let ordered = column
                    .and_then(|j| input.schema().field(j).dict_is_ordered())
                    .unwrap_or(false);
                self.schema.field(i).clone().with_dict_is_ordered(ordered)
            })
            .collect();
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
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
    /// Whether an expression of `input`, or of a tail it holds, can fail.
    input_can_fail: bool,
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
        let input_can_fail = physical_plan_can_fail(&input);
        TailExec {
            input: Deep::new(input),
            nests,
            input_can_fail,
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

    /// Whether reading the input can raise what an expression of it raises,
    /// for the rewrite guards. A tail this one holds has answered already.
    pub(crate) fn input_can_fail(&self) -> bool {
        self.input_can_fail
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
    /// out of the input's buffers ([`owned`]), in `schema`: column `k` is
    /// the batches' column `layout[k]`, or the row's position among the
    /// last `n` where it is `None`.
    ///
    /// Each held batch is split on its own, and no two are joined: a batch's
    /// rows fit its types, but the rows of two may not fit one array. Two
    /// dictionaries of 100 values with `Int8` keys each hold a valid batch,
    /// and their 200 values do not fit one dictionary (R2-F1). The batches
    /// the tail returns are those the input returned, cut to `batch_size`.
    /// They are copied a column at a time, because the batches of one can
    /// share what they hold.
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
        let total = self.rows;
        let step = batch_size.max(1);
        // The columns of the result, each cut into the same pieces.
        let mut columns: Vec<Vec<ArrayRef>> = vec![Vec::new(); layout.len()];
        let mut lengths = Vec::new();
        let mut ordered = vec![false; layout.len()];
        // The position of the next row among the last `n`.
        let mut position = 0;
        for batch in self.batches {
            let rows = batch.num_rows();
            let input = batch.schema();
            for (k, column) in layout.iter().enumerate() {
                // Arrow keeps a dictionary's ordered flag on the field.
                ordered[k] |=
                    column.is_some_and(|j| input.field(j).dict_is_ordered() == Some(true));
            }
            let mut start = 0;
            while start < rows {
                let len = step.min(rows - start);
                for (pieces, column) in columns.iter_mut().zip(layout) {
                    pieces.push(match column {
                        Some(j) => batch.column(*j).slice(start, len),
                        None => Arc::new(UInt64Array::from_iter_values(
                            position as u64..(position + len) as u64,
                        )),
                    });
                }
                lengths.push(len);
                start += len;
                position += len;
            }
        }
        let mut columns: Vec<_> = columns
            .into_iter()
            .zip(ordered)
            .map(|(pieces, ordered)| owned(pieces, total, ordered).into_iter())
            .collect();
        lengths
            .into_iter()
            .map(|len| {
                let cut = columns.iter_mut().filter_map(Iterator::next).collect();
                let options = RecordBatchOptions::new().with_row_count(Some(len));
                Ok(RecordBatch::try_new_with_options(
                    Arc::clone(schema),
                    cut,
                    &options,
                )?)
            })
            .collect()
    }
}

/// The `pieces` of a column, slices of the input's batches with `rows` rows
/// in all, copied out of the batches' buffers, so that a short tail does not
/// keep its input alive.
///
/// `take` copies fixed-width values, strings, lists and structs. A view,
/// dictionary or run-end encoded column still shares its bytes or values,
/// which [`drop_unused`] deals with. Below the top level the copy shares
/// what a slice shares: the values of an ordered or nested dictionary, the
/// child of a list view and the bytes of a nested view. #582 counts these as
/// batch overhead. Dropping the unused values of every dictionary would mean
/// renumbering ordered ones without changing how their chunks rank together,
/// and the contract decodes dictionary columns anyway (§6.2, M18).
///
/// Copying only saves memory, so a piece that a copy could make larger
/// ([`can_multiply`]) or that a kernel refuses stays the slice it is, and so
/// does the whole column when its copies take more memory than the slices
/// keep alive. Pieces are copied apart, while the input can hold once what
/// several of them have: a table that repeats a chunk, or dictionaries whose
/// values are overlapping slices of one array.
fn owned(pieces: Vec<ArrayRef>, rows: usize, ordered: bool) -> Vec<ArrayRef> {
    let input = Held::by(&pieces).bytes;
    let mut held = Held::default();
    let mut copies = Vec::with_capacity(pieces.len());
    for piece in &pieces {
        let all = (0..piece.len() as u64).collect();
        let copy = copied(piece, &all).unwrap_or_else(|_| Arc::clone(piece));
        held.add(&copy.to_data());
        // The copies can share up to `input` bytes with the slices, some of
        // which `drop_unused` drops; past twice that, what is new in them is
        // more than the slices hold, and no more of it is made.
        if held.bytes > 2 * input {
            return pieces;
        }
        copies.push(copy);
    }
    drop_unused(&mut copies, rows, ordered, input);
    if Held::by(&copies).bytes > input {
        return pieces;
    }
    copies
}

/// The memory some arrays keep alive: whole allocations, as disjoint ranges
/// of addresses from start to end, so what they share counts once.
#[derive(Default)]
struct Held {
    ranges: BTreeMap<usize, usize>,
    bytes: usize,
}

impl Held {
    fn by(arrays: &[ArrayRef]) -> Self {
        let mut held = Held::default();
        for array in arrays {
            held.add(&array.to_data());
        }
        held
    }

    fn add(&mut self, data: &ArrayData) {
        let nulls = data.nulls().map(|nulls| nulls.buffer());
        for buffer in data.buffers().iter().chain(nulls) {
            let mut start = buffer.data_ptr().as_ptr() as usize;
            let mut end = start + buffer.capacity();
            // Pieces of one batch have its buffers in common, and a view
            // column can have a thousand.
            let before = self.ranges.range(..=start).next_back();
            if before.is_some_and(|(_, &to)| to >= end) {
                continue;
            }
            // Join it with every range it touches, the last of them first.
            while let Some((&from, &to)) = self.ranges.range(..=end).next_back() {
                if to < start {
                    break;
                }
                self.ranges.remove(&from);
                self.bytes -= to - from;
                start = start.min(from);
                end = end.max(to);
            }
            self.ranges.insert(start, end);
            self.bytes += end - start;
        }
        for child in data.child_data() {
            self.add(child);
        }
    }
}

/// `rows` of `array`, in ascending order and none of them twice, in new
/// buffers but for what [`owned`] lists as shared. An error where that could
/// take more memory than `array` does.
///
/// `take` reserves room for lists of the average length in `array`, so one
/// short list beside a long one that is not taken got half the long one's
/// memory, for as long as the result lived. It sees only the range that
/// `rows` span, and what it reserved and did not use is given back.
fn copied(array: &ArrayRef, rows: &ScalarBuffer<u64>) -> Result<ArrayRef, ArrowError> {
    if can_multiply(array.data_type(), false) {
        return Err(ArrowError::NotYetImplemented(format!(
            "copying rows of {} without repeating what they share",
            array.data_type()
        )));
    }
    let (Some(&first), Some(&last)) = (rows.first(), rows.last()) else {
        return taken(array, rows, None);
    };
    let spanned = array.slice(first as usize, (last - first + 1) as usize);
    let rows = rows.iter().map(|row| row - first).collect();
    let mut copy = taken(&spanned, &rows, None)?;
    copy.shrink_to_fit();
    Ok(copy)
}

/// Whether Arrow's kernels can write a value of this type several times
/// where the input holds it once; `in_list` below any kind of list.
///
/// - A run's value is copied for each list that has a part of the run. (A
///   run-end encoded column is one run or more per batch, so
///   [`drop_unused`] copies its values for all batches at once.)
/// - Rows of a dense union may share an offset, and each gets a copy.
/// - A union has no NULLs, so a NULL fixed-size list over a sparse one
///   copies the first value of the children it does not select, per NULL.
/// - The elements of a list are copied range by range, so list views in a
///   list copy their ranges, which can overlap, once each (#586).
fn can_multiply(data_type: &DataType, in_list: bool) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, _) | DataType::Union(_, UnionMode::Dense) => true,
        DataType::Union(fields, UnionMode::Sparse) => {
            in_list
                || fields
                    .iter()
                    .any(|(_, f)| can_multiply(f.data_type(), false))
        }
        DataType::ListView(_) | DataType::LargeListView(_) => in_list,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => can_multiply(field.data_type(), true),
        DataType::Struct(fields) => fields.iter().any(|f| can_multiply(f.data_type(), in_list)),
        // A dictionary's values are shared, not copied.
        _ => false,
    }
}

/// `rows` of `array`, NULL where `hidden` is: the NULLs of the structs
/// around it, which a union cannot show and passes to its children.
///
/// `take` on a struct copies its children's rows before it looks at the
/// struct's NULLs, so one NULL struct over a long list copied the list,
/// which nobody can read. Here a struct's NULLs reach its children first.
/// Only structs and the sparse unions in them do this: what a NULL hides
/// inside a list is copied with the list's elements, once.
fn taken(
    array: &ArrayRef,
    rows: &ScalarBuffer<u64>,
    hidden: Option<&NullBuffer>,
) -> Result<ArrayRef, ArrowError> {
    let own: Option<NullBuffer> = array
        .nulls()
        .map(|nulls| rows.iter().map(|&i| nulls.is_valid(i as usize)).collect());
    let nulls = NullBuffer::union(own.as_ref(), hidden).filter(|nulls| nulls.null_count() > 0);
    match array.data_type() {
        DataType::Struct(fields) if !fields.is_empty() => {
            let children = array
                .as_struct()
                .columns()
                .iter()
                .map(|child| taken(child, rows, nulls.as_ref()))
                .collect::<Result<_, _>>()?;
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                children,
                nulls,
            )?))
        }
        // A union has no NULLs of its own. For a NULL index `take` looks
        // for a child that can hold one, fails without one, and copies the
        // first row of the other children, once per NULL. A child that may
        // not hold NULLs keeps the values nobody can read.
        DataType::Union(fields, UnionMode::Sparse) => {
            let union = array.as_union();
            let children = fields
                .iter()
                .map(|(id, field)| {
                    let nulls = nulls.as_ref().filter(|_| field.is_nullable());
                    taken(union.child(id), rows, nulls)
                })
                .collect::<Result<_, _>>()?;
            let ids = rows.iter().map(|&i| union.type_id(i as usize)).collect();
            Ok(Arc::new(UnionArray::try_new(
                fields.clone(),
                ids,
                None,
                children,
            )?))
        }
        _ => take(array, &UInt64Array::new(rows.clone(), nulls), None),
    }
}

/// Drops what no row of a column uses from the storage its `pieces` share:
/// the bytes of a view column, the values of a run-end encoded one, and
/// those of a dictionary column that has more of them than the tail has
/// `rows`. A shorter dictionary stays as it is, and so does an `ordered`
/// one ([`owned`]).
///
/// It looks at the whole column, because pieces share: 128 one-row pieces
/// of one long string would each get a copy of it. Values arrays that are
/// different slices of one array are still copied apart, and it stops when
/// the copies take more than `most` bytes; [`owned`] then drops them all.
fn drop_unused(pieces: &mut [ArrayRef], rows: usize, ordered: bool, most: usize) {
    /// The most bytes in one buffer of views, whose offsets are `i32`.
    const LARGEST: usize = i32::MAX as usize;

    let longest_kept = match pieces.first().map(|piece| piece.data_type()) {
        Some(DataType::Utf8View) => return drop_unused_bytes::<StringViewType>(pieces, LARGEST),
        Some(DataType::BinaryView) => return drop_unused_bytes::<BinaryViewType>(pieces, LARGEST),
        Some(DataType::Dictionary(_, _)) if !ordered => rows,
        Some(DataType::RunEndEncoded(_, _)) => 0,
        _ => return,
    };
    let mut sharing: HashMap<Vec<usize>, Vec<usize>> = HashMap::new();
    for (i, piece) in pieces.iter().enumerate() {
        let values = encoded_values(piece);
        if values.len() > longest_kept {
            let mut storage = Vec::new();
            addresses(&values.to_data(), &mut storage);
            sharing.entry(storage).or_default().push(i);
        }
    }
    let mut held = Held::default();
    for members in sharing.into_values() {
        let encoded: Vec<ArrayRef> = members.iter().map(|&i| Arc::clone(&pieces[i])).collect();
        // Dropping values only saves memory, so those a kernel refuses to
        // copy stay whole.
        if let Ok(short) = with_used_values(&encoded) {
            for (i, piece) in members.into_iter().zip(short) {
                held.add(&encoded_values(&piece).to_data());
                pieces[i] = piece;
            }
        }
        if held.bytes > most {
            return;
        }
    }
}

/// Where `data` is stored: equal for two live arrays of one type only when
/// they are the same values in the same buffers.
fn addresses(data: &ArrayData, out: &mut Vec<usize>) {
    out.extend([data.offset(), data.len(), data.buffers().len()]);
    out.extend(data.buffers().iter().map(|b| b.as_ptr() as usize));
    match data.nulls() {
        Some(nulls) => out.extend([1, nulls.offset(), nulls.buffer().as_ptr() as usize]),
        None => out.push(0),
    }
    for child in data.child_data() {
        addresses(child, out);
    }
}

/// The values a dictionary or run-end encoded `array`'s rows refer to.
fn encoded_values(array: &ArrayRef) -> &ArrayRef {
    downcast_run_array! {
        array => { array.values() }
        _ => array.as_any_dictionary().values()
    }
}

/// `arrays`, dictionaries or run-end encoded arrays which share their
/// values, over one array of the values that any of them uses, in the order
/// they had.
///
/// The values used are gathered from the keys or runs. Arrow's
/// `garbage_collect_dictionary` allocates a key for every value there is,
/// used or not: 800 MB for one row of a dictionary of 100 million. The keys
/// fit their type again, as no key grows.
fn with_used_values(arrays: &[ArrayRef]) -> Result<Vec<ArrayRef>, ArrowError> {
    fn renumbered<K: ArrowDictionaryKeyType>(
        dictionary: &DictionaryArray<K>,
        used: &[u64],
        values: &ArrayRef,
    ) -> Result<ArrayRef, ArrowError> {
        // A NULL's key can be any number, and becomes 0.
        let keys = dictionary.keys().unary(|key| {
            K::Native::usize_as(used.binary_search(&(key.as_usize() as u64)).unwrap_or(0))
        });
        Ok(Arc::new(DictionaryArray::<K>::try_new(
            keys,
            Arc::clone(values),
        )?))
    }

    /// `runs`, whose first value is `values`' value `first`. Built from its
    /// type, whose fields can have other names than `RunArray::try_new`'s.
    fn rebased<R: RunEndIndexType>(
        runs: &RunArray<R>,
        first: usize,
        values: &ArrayRef,
    ) -> Result<ArrayRef, ArrowError> {
        let ends = PrimitiveArray::<R>::from_iter_values(runs.run_ends().sliced_values());
        let values = values.slice(first, ends.len());
        let data = ArrayData::builder(runs.data_type().clone())
            .len(runs.len())
            .add_child_data(ends.into_data())
            .add_child_data(values.into_data())
            .build()?;
        Ok(Arc::new(RunArray::<R>::from(data)))
    }

    let mut used: Vec<u64> = Vec::new();
    for array in arrays {
        downcast_run_array! {
            array => {
                used.extend(
                    array.get_start_physical_index() as u64
                        ..=array.get_end_physical_index() as u64,
                )
            }
            _ => downcast_dictionary_array! {
                array => {
                    used.extend(array.keys().iter().flatten().map(|key| key.as_usize() as u64))
                }
                _ => unreachable!("called for encoded arrays")
            }
        }
    }
    used.sort_unstable();
    used.dedup();
    let used = ScalarBuffer::from(used);
    let Some(first) = arrays.first() else {
        return Ok(Vec::new());
    };
    let values = copied(encoded_values(first), &used)?;
    arrays
        .iter()
        .map(|array| {
            downcast_run_array! {
                array => {
                    let first = array.get_start_physical_index() as u64;
                    rebased(array, used.partition_point(|&value| value < first), &values)
                }
                _ => downcast_dictionary_array! {
                    array => { renumbered(array, &used, &values) }
                    _ => unreachable!("called for encoded arrays")
                }
            }
        })
        .collect()
}

/// Copies the bytes the rows of a view column can read, each byte once
/// however many views have it, into buffers of at most `largest` bytes, and
/// points the views at the copies. (A longer value has a buffer of its own.)
///
/// Two views can have the same bytes or overlap, in one batch or in two, so
/// the ranges they cover are copied in the order of their addresses, each
/// from where the last one ended. (Arrow's `gc` copies a range once per
/// view, and a NULL's as well.)
fn drop_unused_bytes<T: ByteViewType>(pieces: &mut [ArrayRef], largest: usize) {
    /// Bytes copied together: where they were and where they are now.
    struct Copied {
        address: usize,
        buffer: usize,
        offset: usize,
    }

    /// Whether a value is in a buffer; a short one is in its view.
    fn buffered(value: &[u8]) -> bool {
        value.len() > MAX_INLINE_VIEW_LEN as usize
    }

    let mut ranges: Vec<&[u8]> = pieces
        .iter()
        .flat_map(|piece| piece.as_byte_view::<T>().iter().flatten())
        .map(|value| value.as_ref())
        .filter(|value: &&[u8]| buffered(value))
        .collect();
    ranges.sort_unstable_by_key(|range| (range.as_ptr() as usize, range.len()));

    let mut buffers: Vec<Vec<u8>> = Vec::new();
    let mut copies: Vec<Copied> = Vec::new();
    // The address after the last byte copied.
    let mut end = 0;
    for range in ranges {
        let address = range.as_ptr() as usize;
        if address <= end {
            let fresh = &range[(end - address).min(range.len())..];
            if let Some(buffer) = buffers.last_mut() {
                if fresh.is_empty() || buffer.len() + fresh.len() <= largest {
                    buffer.extend_from_slice(fresh);
                    end += fresh.len();
                    continue;
                }
            }
        }
        if buffers
            .last()
            .is_none_or(|buffer| buffer.len() + range.len() > largest)
        {
            buffers.push(Vec::new());
        }
        let last = buffers.len() - 1;
        copies.push(Copied {
            address,
            buffer: last,
            offset: buffers[last].len(),
        });
        buffers[last].extend_from_slice(range);
        end = address + range.len();
    }

    let buffers: Arc<[Buffer]> = buffers
        .into_iter()
        .map(|mut buffer| {
            buffer.shrink_to_fit();
            Buffer::from_vec(buffer)
        })
        .collect();
    let moved = |value: &[u8]| {
        if !buffered(value) {
            return make_view(value, 0, 0);
        }
        let address = value.as_ptr() as usize;
        let copy = &copies[copies.partition_point(|copy| copy.address <= address) - 1];
        let offset = copy.offset + (address - copy.address);
        make_view(value, copy.buffer as u32, offset as u32)
    };
    for piece in pieces {
        let array = piece.as_byte_view::<T>();
        let views: ScalarBuffer<u128> = array
            .iter()
            .map(|value| value.map_or(0, |value| moved(value.as_ref())))
            .collect();
        let nulls = array.nulls().cloned();
        // SAFETY: each view is made from a valid value of `T` and is that
        // value inline or the place its bytes were copied to, and there is
        // one per row. Checking it (`try_new`) reads each value in full, so
        // bytes that many views share would be read once per view.
        *piece = Arc::new(unsafe {
            GenericByteViewArray::<T>::new_unchecked(views, Arc::clone(&buffers), nulls)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{session_context_with, LayoutOverrides, RUNTIME};
    use crate::metadata::SortSpec;
    use datafusion::arrow::array::{Array, Int64Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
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
    fn counted(rows: i64, partitions: usize, batch: usize) -> (SeqFrameTable, Arc<Reads>) {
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
        let table = SeqFrameTable::from_df(Arc::clone(&session), df, Vec::new(), None);
        (table, reads)
    }

    /// `table` sorted by `k`, NULLs last, as `sort` declares it: the plan
    /// sorts by `k` and then by `id`, which numbers the input rows here.
    fn sorted_by_k(table: &SeqFrameTable, desc: bool) -> SeqFrameTable {
        let df = (**table.require_df().expect("plan")).clone();
        let sorted = df
            .sort(vec![
                col("k").sort(!desc, false),
                col("id").sort(true, false),
            ])
            .expect("sort");
        let spec = SortSpec::new("k".to_string(), desc, true, &DataType::Int64);
        SeqFrameTable::from_df(Arc::clone(&table.session), sorted, vec![spec], None)
    }

    fn same(table: &SeqFrameTable) -> SeqFrameTable {
        let df = (**table.require_df().expect("plan")).clone();
        SeqFrameTable::from_df(Arc::clone(&table.session), df, Vec::new(), None)
    }

    fn filtered(table: &SeqFrameTable) -> SeqFrameTable {
        let df = (**table.require_df().expect("plan")).clone();
        let kept = df.filter(col("id").gt(lit(0i64))).expect("filter");
        SeqFrameTable::from_df(
            Arc::clone(&table.session),
            kept,
            table.sort_specs.clone(),
            None,
        )
    }

    fn ids(table: &SeqFrameTable) -> Vec<i64> {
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
                let shapes: [(&str, SeqFrameTable, Vec<i64>); 4] = [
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

    /// `take` reserves memory for lists of the average length, and the
    /// length of a buffer does not show what it has reserved: one short list
    /// beside one of a million numbers got 4 MB for as long as it lived.
    #[test]
    fn a_short_list_holds_no_memory_for_a_long_one_beside_it() {
        const LONG: i32 = 1_000_000;
        // Lists of 1, LONG and 1 numbers.
        let numbers = Int64Array::from(vec![7; LONG as usize + 2]);
        let offsets = OffsetBuffer::new(vec![0, 1, LONG + 1, LONG + 2].into());
        let field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let lists: ArrayRef = Arc::new(ListArray::new(field, offsets, Arc::new(numbers), None));
        let dictionary = |keys: Vec<i32>| -> ArrayRef {
            let keys = PrimitiveArray::<Int32Type>::from(keys);
            Arc::new(DictionaryArray::new(keys, Arc::clone(&lists)))
        };
        let ends = PrimitiveArray::<Int32Type>::from(vec![10, 20, 21]);
        let runs: ArrayRef = Arc::new(RunArray::try_new(&ends, &lists).unwrap());
        let field = Field::new("l", lists.data_type().clone(), true);
        let structs: ArrayRef = Arc::new(StructArray::new(
            vec![field].into(),
            vec![Arc::clone(&lists)],
            Some(vec![true, false, true].into()),
        ));
        for (name, column) in [
            ("runs", runs.slice(20, 1)),
            ("dictionary", dictionary(vec![2])),
            // The values used are not next to each other.
            ("dictionary, both ends", dictionary(vec![0, 2])),
            ("list", lists.slice(2, 1)),
            ("struct, NULL over the long list", structs.slice(1, 2)),
        ] {
            let rows = column.len();
            let out = owned(vec![Arc::clone(&column)], rows, false);
            assert_eq!(&out[0], &column, "{name}");
            let held = Held::by(&out).bytes;
            assert!(held < 1024, "{name}: {held} bytes for {rows} rows");
        }
    }

    /// Views that overlap, repeat, touch and nest, over buffers too small
    /// for all they cover, so that some ranges start a buffer in the middle
    /// of what they share.
    #[test]
    fn views_keep_their_values_when_their_bytes_fill_several_buffers() {
        let text: String = (0..400)
            .map(|i| char::from(b'a' + (i % 23) as u8))
            .collect();
        let other = "a value in a buffer of its own".to_string();
        let ranges = [
            (0, 40),
            (0, 40),
            (0, 90),
            (10, 20),
            (30, 100),
            (130, 13),
            (135, 5),
            (200, 200),
            (210, 150),
            (399, 1),
        ];
        let buffers: Arc<[Buffer]> = [&text, &other]
            .map(|s| Buffer::from_vec(s.clone().into_bytes()))
            .into();
        let mut views: Vec<u128> = ranges
            .iter()
            .map(|&(start, len)| make_view(&text.as_bytes()[start..start + len], 0, start as u32))
            .collect();
        views.push(make_view(other.as_bytes(), 1, 0));
        let nulls = NullBuffer::from_iter((0..views.len()).map(|i| i != 3));
        let array: ArrayRef = Arc::new(
            GenericByteViewArray::<StringViewType>::try_new(views.into(), buffers, Some(nulls))
                .expect("views"),
        );
        for largest in [1, 50, 128, 200, 230, 300, i32::MAX as usize] {
            for cut in [1, 4, array.len()] {
                let mut pieces: Vec<ArrayRef> = (0..array.len())
                    .step_by(cut)
                    .map(|at| array.slice(at, cut.min(array.len() - at)))
                    .collect();
                drop_unused_bytes::<StringViewType>(&mut pieces, largest);
                let mut row = 0;
                for piece in &pieces {
                    piece.to_data().validate_full().expect("valid");
                    let piece = piece.as_string_view();
                    let whole = array.as_string_view();
                    for value in piece {
                        assert_eq!(value, whole.is_valid(row).then(|| whole.value(row)));
                        row += 1;
                    }
                    for buffer in piece.data_buffers().iter() {
                        assert!(buffer.len() <= largest.max(200), "{largest}");
                    }
                }
                assert_eq!(row, array.len());
                // With room for all, each byte is there once: 0..143,
                // 200..400 and the other buffer's. Without, a range that
                // starts a buffer is whole, but one that is there already
                // is not copied again.
                let held = pieces[0].as_string_view().data_buffers();
                let bytes: usize = held.iter().map(|buffer| buffer.len()).sum();
                if largest == i32::MAX as usize {
                    assert_eq!(bytes, 143 + 200 + other.len());
                }
                assert!(bytes <= 40 + 90 + 100 + 13 + 200 + other.len(), "{largest}");
            }
        }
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

    /// The physical guards see a tail as a leaf, so it says whether its
    /// input can fail, which includes the input of a tail it holds.
    #[test]
    fn a_tail_says_whether_its_input_can_fail() {
        let (t, _) = counted(20, 2, 5);
        // An integer division by a column can fail, by zero.
        let divided = |t: &SeqFrameTable| {
            let df = (**t.require_df().expect("plan")).clone();
            let kept = df
                .filter((lit(10_i64) / col("k")).gt(lit(0_i64)))
                .expect("filter");
            SeqFrameTable::from_df(Arc::clone(&t.session), kept, Vec::new(), None)
        };
        let can_fail = |t: &SeqFrameTable| {
            let df = t.ordered_df().expect("ordered");
            let plan = RUNTIME.block_on(df.create_physical_plan()).expect("plan");
            physical_plan_can_fail(&plan)
        };
        let tail = |t: &SeqFrameTable| tail_impl(t, 3).expect("tail");
        assert!(!can_fail(&tail(&filtered(&t))));
        assert!(can_fail(&tail(&divided(&t))));
        assert!(can_fail(&tail(&filtered(&tail(&divided(&t))))));
        assert!(!can_fail(&tail(&filtered(&tail(&filtered(&t))))));
    }
}
